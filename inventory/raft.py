import asyncio
import logging
import random
from dataclasses import dataclass
from time import perf_counter
from typing import Any, Callable, Coroutine, Dict, List, Optional

import httpx
from prometheus_client import Gauge, Histogram

logger = logging.getLogger("inventory-raft")

raft_is_leader = Gauge(
    "raft_is_leader",
    "Role of the Raft node (1=Leader, 0=Follower)",
)
raft_current_term = Gauge(
    "raft_current_term",
    "Current Raft term number",
)
raft_commit_index = Gauge(
    "raft_commit_index",
    "Last log index committed by Raft",
)
raft_replication_latency_seconds = Histogram(
    "raft_replication_latency_seconds",
    "Replication latency from Raft leader to followers in seconds",
)


@dataclass
class LogEntry:
    term: int
    index: int
    command: Dict[str, Any]

    def to_dict(self) -> Dict[str, Any]:
        return {
            "term": self.term,
            "index": self.index,
            "command": self.command,
        }

    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> "LogEntry":
        return cls(
            term=int(data["term"]),
            index=int(data["index"]),
            command=dict(data["command"]),
        )


class RaftNode:
    """Asyncio HTTP-based Raft consensus node for the Inventory service."""

    def __init__(
        self,
        node_id: str,
        self_url: str,
        peers: Dict[str, str],
        apply_callback: Callable[[Dict[str, Any]], Any],
        election_timeout_min: float = 0.6,
        election_timeout_max: float = 1.2,
        heartbeat_interval: float = 0.15,
    ) -> None:
        self.node_id = node_id
        self.self_url = self_url.rstrip("/")
        # peers maps peer_id -> base_url (excluding self)
        self.peers: Dict[str, str] = {
            pid: url.rstrip("/") for pid, url in peers.items() if pid != node_id
        }
        self.apply_callback = apply_callback
        self.election_timeout_min = election_timeout_min
        self.election_timeout_max = election_timeout_max
        self.heartbeat_interval = heartbeat_interval

        # Persistent/volatile Raft state (1-based log indexing; index 0 is dummy)
        self.current_term: int = 0
        self.voted_for: Optional[str] = None
        self.log: List[LogEntry] = []
        self.commit_index: int = 0
        self.last_applied: int = 0

        self.role: str = "follower"  # "follower", "candidate", "leader"
        self.leader_id: Optional[str] = None
        self.leader_url: Optional[str] = None

        # Leader state
        self.next_index: Dict[str, int] = {}
        self.match_index: Dict[str, int] = {}

        # Concurrency & timers
        self._state_lock = asyncio.Lock()
        self._apply_lock = asyncio.Lock()
        self._client: Optional[httpx.AsyncClient] = None
        self._loop_task: Optional[asyncio.Task] = None
        self._stop_event = asyncio.Event()
        self._last_heartbeat_at = perf_counter()
        self._election_timeout = self._random_election_timeout()
        self._commit_waiters: Dict[int, asyncio.Future] = {}

        self._update_metrics()

    def _random_election_timeout(self) -> float:
        return random.uniform(self.election_timeout_min, self.election_timeout_max)

    def _last_log_index(self) -> int:
        return self.log[-1].index if self.log else 0

    def _last_log_term(self) -> int:
        return self.log[-1].term if self.log else 0

    def _entry_at(self, index: int) -> Optional[LogEntry]:
        if index <= 0 or index > len(self.log):
            return None
        return self.log[index - 1]

    def _term_at(self, index: int) -> int:
        if index == 0:
            return 0
        entry = self._entry_at(index)
        return entry.term if entry else -1

    def _quorum_size(self) -> int:
        total_nodes = len(self.peers) + 1
        return (total_nodes // 2) + 1

    def _update_metrics(self) -> None:
        raft_is_leader.set(1 if self.role == "leader" else 0)
        raft_current_term.set(self.current_term)
        raft_commit_index.set(self.commit_index)

    async def start(self) -> None:
        self._client = httpx.AsyncClient(timeout=0.5)
        self._stop_event.clear()
        self._last_heartbeat_at = perf_counter()
        self._election_timeout = self._random_election_timeout()

        # Single-node mode: immediately become leader if there are no peers.
        if not self.peers:
            async with self._state_lock:
                self.current_term = 1
                self.role = "leader"
                self.leader_id = self.node_id
                self.leader_url = self.self_url
                self._update_metrics()
            logger.info("Raft node %s started in single-node leader mode", self.node_id)
            return

        self._loop_task = asyncio.create_task(self._run_loop())
        logger.info(
            "Raft node %s started (%s) with peers: %s",
            self.node_id,
            self.self_url,
            list(self.peers.keys()),
        )

    async def stop(self) -> None:
        self._stop_event.set()
        if self._loop_task is not None:
            self._loop_task.cancel()
            try:
                await self._loop_task
            except asyncio.CancelledError:
                pass
        if self._client is not None:
            await self._client.aclose()

    def _become_follower(self, term: int, leader_id: Optional[str] = None, leader_url: Optional[str] = None) -> None:
        was_leader = self.role == "leader"
        if term > self.current_term:
            self.current_term = term
            self.voted_for = None
        self.role = "follower"
        if leader_id is not None:
            self.leader_id = leader_id
            self.leader_url = leader_url
        elif term > self.current_term:
            self.leader_id = None
            self.leader_url = None
        self._last_heartbeat_at = perf_counter()
        self._election_timeout = self._random_election_timeout()
        if was_leader:
            self._fail_pending_waiters("Stepped down from leader")
        self._update_metrics()

    def _fail_pending_waiters(self, reason: str) -> None:
        for idx, fut in list(self._commit_waiters.items()):
            if not fut.done():
                fut.set_exception(RuntimeError(reason))
            self._commit_waiters.pop(idx, None)

    async def _run_loop(self) -> None:
        while not self._stop_event.is_set():
            try:
                if self.role == "leader":
                    await self._broadcast_append_entries()
                    await asyncio.sleep(self.heartbeat_interval)
                else:
                    elapsed = perf_counter() - self._last_heartbeat_at
                    if elapsed >= self._election_timeout:
                        await self._start_election()
                    await asyncio.sleep(0.05)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                logger.warning("Raft loop error on %s: %s", self.node_id, exc)
                await asyncio.sleep(0.1)

    async def _start_election(self) -> None:
        async with self._state_lock:
            self.role = "candidate"
            self.current_term += 1
            self.voted_for = self.node_id
            self.leader_id = None
            self.leader_url = None
            self._last_heartbeat_at = perf_counter()
            self._election_timeout = self._random_election_timeout()
            term_started = self.current_term
            last_idx = self._last_log_index()
            last_term = self._last_log_term()
            self._update_metrics()

        logger.info("Node %s starting election for term %d", self.node_id, term_started)

        votes = 1  # Vote for self
        quorum = self._quorum_size()

        async def request_vote_from(peer_id: str, peer_url: str) -> bool:
            assert self._client is not None
            try:
                resp = await self._client.post(
                    f"{peer_url}/raft/request_vote",
                    json={
                        "term": term_started,
                        "candidate_id": self.node_id,
                        "last_log_index": last_idx,
                        "last_log_term": last_term,
                    },
                )
                if resp.status_code != 200:
                    return False
                data = resp.json()
                peer_term = int(data.get("term", 0))
                if peer_term > term_started:
                    async with self._state_lock:
                        if peer_term > self.current_term:
                            self._become_follower(peer_term)
                    return False
                return bool(data.get("vote_granted", False))
            except Exception:
                return False

        results = await asyncio.gather(
            *(request_vote_from(pid, url) for pid, url in self.peers.items())
        )
        votes += sum(1 for granted in results if granted)

        async with self._state_lock:
            if self.role != "candidate" or self.current_term != term_started:
                return
            if votes >= quorum:
                self.role = "leader"
                self.leader_id = self.node_id
                self.leader_url = self.self_url
                next_idx = self._last_log_index() + 1
                self.next_index = {pid: next_idx for pid in self.peers}
                self.match_index = {pid: 0 for pid in self.peers}
                self._update_metrics()
                logger.info(
                    "Node %s elected LEADER for term %d (%d/%d votes)",
                    self.node_id,
                    self.current_term,
                    votes,
                    len(self.peers) + 1,
                )
            else:
                self._update_metrics()

        if self.role == "leader":
            await self._broadcast_append_entries()

    async def handle_request_vote(self, payload: Dict[str, Any]) -> Dict[str, Any]:
        term = int(payload["term"])
        candidate_id = str(payload["candidate_id"])
        last_log_index = int(payload["last_log_index"])
        last_log_term = int(payload["last_log_term"])

        async with self._state_lock:
            if term < self.current_term:
                return {"term": self.current_term, "vote_granted": False}

            if term > self.current_term:
                self._become_follower(term)

            local_last_term = self._last_log_term()
            local_last_index = self._last_log_index()
            up_to_date = (last_log_term > local_last_term) or (
                last_log_term == local_last_term and last_log_index >= local_last_index
            )

            if (self.voted_for is None or self.voted_for == candidate_id) and up_to_date:
                self.voted_for = candidate_id
                self._last_heartbeat_at = perf_counter()
                self._update_metrics()
                return {"term": self.current_term, "vote_granted": True}

            return {"term": self.current_term, "vote_granted": False}

    async def handle_append_entries(self, payload: Dict[str, Any]) -> Dict[str, Any]:
        term = int(payload["term"])
        leader_id = str(payload["leader_id"])
        leader_url = str(payload.get("leader_url", ""))
        prev_log_index = int(payload["prev_log_index"])
        prev_log_term = int(payload["prev_log_term"])
        entries = [LogEntry.from_dict(e) for e in payload.get("entries", [])]
        leader_commit = int(payload.get("leader_commit", 0))

        async with self._state_lock:
            if term < self.current_term:
                return {"term": self.current_term, "success": False, "match_index": 0}

            self._become_follower(term, leader_id=leader_id, leader_url=leader_url)

            if prev_log_index > 0:
                if prev_log_index > len(self.log):
                    return {
                        "term": self.current_term,
                        "success": False,
                        "match_index": len(self.log),
                    }
                if self._term_at(prev_log_index) != prev_log_term:
                    # Delete conflicting entry and all that follow it
                    self.log = self.log[: prev_log_index - 1]
                    return {
                        "term": self.current_term,
                        "success": False,
                        "match_index": len(self.log),
                    }

            for entry in entries:
                existing = self._entry_at(entry.index)
                if existing is not None:
                    if existing.term != entry.term:
                        self.log = self.log[: entry.index - 1]
                        self.log.append(entry)
                else:
                    if entry.index == len(self.log) + 1:
                        self.log.append(entry)

            if leader_commit > self.commit_index:
                self.commit_index = min(leader_commit, self._last_log_index())

            self._update_metrics()
            last_idx = self._last_log_index()

        await self._apply_committed_entries()
        return {"term": self.current_term, "success": True, "match_index": last_idx}

    async def _broadcast_append_entries(self) -> None:
        if self.role != "leader" or not self.peers:
            return

        async def replicate_to_peer(peer_id: str, peer_url: str) -> None:
            assert self._client is not None
            async with self._state_lock:
                if self.role != "leader":
                    return
                term = self.current_term
                next_idx = self.next_index.get(peer_id, 1)
                prev_log_index = next_idx - 1
                prev_log_term = self._term_at(prev_log_index)
                entries_to_send = [e.to_dict() for e in self.log[prev_log_index:]]
                commit_idx = self.commit_index

            started_at = perf_counter()
            try:
                resp = await self._client.post(
                    f"{peer_url}/raft/append_entries",
                    json={
                        "term": term,
                        "leader_id": self.node_id,
                        "leader_url": self.self_url,
                        "prev_log_index": prev_log_index,
                        "prev_log_term": prev_log_term,
                        "entries": entries_to_send,
                        "leader_commit": commit_idx,
                    },
                )
                if resp.status_code != 200:
                    return
                data = resp.json()
            except Exception:
                return

            if entries_to_send:
                raft_replication_latency_seconds.observe(perf_counter() - started_at)

            peer_term = int(data.get("term", 0))
            async with self._state_lock:
                if peer_term > self.current_term:
                    self._become_follower(peer_term)
                    return
                if self.role != "leader" or self.current_term != term:
                    return

                if data.get("success", False):
                    new_match = prev_log_index + len(entries_to_send)
                    if new_match > self.match_index.get(peer_id, 0):
                        self.match_index[peer_id] = new_match
                    self.next_index[peer_id] = new_match + 1
                else:
                    hint_match = int(data.get("match_index", 0))
                    self.next_index[peer_id] = max(1, min(next_idx - 1, hint_match + 1))

        await asyncio.gather(
            *(replicate_to_peer(pid, url) for pid, url in self.peers.items())
        )
        await self._advance_commit_index()

    async def _advance_commit_index(self) -> None:
        async with self._state_lock:
            if self.role != "leader":
                return
            quorum = self._quorum_size()
            last_idx = self._last_log_index()
            for n in range(last_idx, self.commit_index, -1):
                entry = self._entry_at(n)
                if entry is None or entry.term != self.current_term:
                    continue
                replicated_count = 1 + sum(
                    1 for m in self.match_index.values() if m >= n
                )
                if replicated_count >= quorum:
                    self.commit_index = n
                    self._update_metrics()
                    break

        await self._apply_committed_entries()

    async def _apply_committed_entries(self) -> None:
        async with self._apply_lock:
            while True:
                async with self._state_lock:
                    if self.last_applied >= self.commit_index:
                        return
                    next_idx = self.last_applied + 1
                    entry = self._entry_at(next_idx)
                    if entry is None:
                        return

                result = self.apply_callback(entry.command)
                if asyncio.iscoroutine(result):
                    result = await result

                async with self._state_lock:
                    self.last_applied = next_idx
                    waiter = self._commit_waiters.pop(next_idx, None)
                    if waiter is not None and not waiter.done():
                        waiter.set_result(result)

    async def propose(self, command: Dict[str, Any], timeout: float = 5.0) -> Any:
        """Propose a state-machine command on the Raft leader and wait for commit."""
        loop = asyncio.get_running_loop()
        async with self._state_lock:
            if self.role != "leader":
                raise RuntimeError("Not the Raft leader")

            index = self._last_log_index() + 1
            entry = LogEntry(term=self.current_term, index=index, command=command)
            self.log.append(entry)

            fut = loop.create_future()
            self._commit_waiters[index] = fut

            if not self.peers:
                self.commit_index = index
                self._update_metrics()

        if not self.peers:
            await self._apply_committed_entries()
            return await fut

        await self._broadcast_append_entries()
        assert fut is not None
        try:
            return await asyncio.wait_for(fut, timeout=timeout)
        except asyncio.TimeoutError as exc:
            async with self._state_lock:
                self._commit_waiters.pop(index, None)
            raise TimeoutError("Raft log replication timed out") from exc
