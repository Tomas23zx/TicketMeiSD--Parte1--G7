import json
import logging
import os
import socket
from contextlib import asynccontextmanager
from pathlib import Path
from time import perf_counter
from typing import Any, Dict, Optional

import httpx
from fastapi import FastAPI, HTTPException, Request, Response
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field
from prometheus_client import CONTENT_TYPE_LATEST, Counter, Gauge, Histogram, generate_latest

from raft import RaftNode

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(name)s: %(message)s")
logger = logging.getLogger("inventory-service")

EVENTS_FILE = Path(os.getenv("EVENTS_FILE", "/app/data/events.json"))
RAFT_PORT = int(os.getenv("RAFT_PORT", "8005"))
RAFT_NODE_ID = os.getenv("RAFT_NODE_ID") or os.getenv("POD_NAME") or socket.gethostname()
RAFT_HEADLESS_SERVICE = os.getenv("RAFT_HEADLESS_SERVICE", "")
RAFT_REPLICAS = int(os.getenv("RAFT_REPLICAS", "3"))
RAFT_PEERS_ENV = os.getenv("RAFT_PEERS", "")
RAFT_SELF_URL_ENV = os.getenv("RAFT_SELF_URL", "")

inventory_requests_total = Counter(
    "inventory_requests_total",
    "Total requests processed by the Inventory service",
    ["endpoint", "http_status"],
)
inventory_request_duration_seconds = Histogram(
    "inventory_request_duration_seconds",
    "Duration of Inventory service requests in seconds",
    ["endpoint"],
)
inventory_available_tickets = Gauge(
    "inventory_available_tickets",
    "Currently available tickets for an event",
    ["event_id"],
)

# In-memory replicated state machine: event_id -> {"total_tickets": int, "available_tickets": int}
inventory_state: Dict[str, Dict[str, int]] = {}


class StockRequest(BaseModel):
    event_id: str
    total_tickets: int = Field(..., ge=0)


class QuantityRequest(BaseModel):
    event_id: str
    quantity: int = Field(1, ge=1)


def seed_initial_events() -> None:
    if EVENTS_FILE.exists():
        events = json.loads(EVENTS_FILE.read_text(encoding="utf-8"))
        for event in events:
            event_id = event["id"]
            total = int(event["total_tickets"])
            if event_id not in inventory_state:
                inventory_state[event_id] = {
                    "total_tickets": total,
                    "available_tickets": total,
                }
                inventory_available_tickets.labels(event_id=event_id).set(total)
    logger.info("Seeded %d initial events in memory from %s", len(inventory_state), EVENTS_FILE)


def apply_raft_command(command: Dict[str, Any]) -> Dict[str, Any]:
    """Deterministic state-machine applicator for committed Raft log entries."""
    op = command.get("op")
    event_id = str(command["event_id"])

    if op == "set_stock":
        total = int(command["total_tickets"])
        inventory_state[event_id] = {
            "total_tickets": total,
            "available_tickets": total,
        }
        inventory_available_tickets.labels(event_id=event_id).set(total)
        return {
            "ok": True,
            "status_code": 200,
            "body": {
                "event_id": event_id,
                "total_tickets": total,
                "available_tickets": total,
            },
        }

    if op == "reserve":
        quantity = int(command["quantity"])
        record = inventory_state.get(event_id)
        if record is None:
            return {
                "ok": False,
                "status_code": 404,
                "detail": "Event not found in inventory",
            }
        if record["available_tickets"] < quantity:
            return {
                "ok": False,
                "status_code": 409,
                "detail": {
                    "error": "Insufficient tickets",
                    "event_id": event_id,
                    "available_tickets": record["available_tickets"],
                },
            }
        record["available_tickets"] -= quantity
        inventory_available_tickets.labels(event_id=event_id).set(record["available_tickets"])
        return {
            "ok": True,
            "status_code": 200,
            "body": {
                "event_id": event_id,
                "total_tickets": record["total_tickets"],
                "available_tickets": record["available_tickets"],
                "reserved": quantity,
            },
        }

    if op == "release":
        quantity = int(command["quantity"])
        record = inventory_state.get(event_id)
        if record is None:
            return {
                "ok": False,
                "status_code": 404,
                "detail": "Event not found in inventory",
            }
        record["available_tickets"] = min(
            record["total_tickets"], record["available_tickets"] + quantity
        )
        inventory_available_tickets.labels(event_id=event_id).set(record["available_tickets"])
        return {
            "ok": True,
            "status_code": 200,
            "body": {
                "event_id": event_id,
                "total_tickets": record["total_tickets"],
                "available_tickets": record["available_tickets"],
                "released": quantity,
            },
        }

    return {"ok": False, "status_code": 400, "detail": f"Unknown operation: {op}"}


def build_raft_peers() -> tuple[str, Dict[str, str]]:
    peers: Dict[str, str] = {}
    if RAFT_PEERS_ENV.strip():
        for item in RAFT_PEERS_ENV.split(","):
            item = item.strip()
            if "=" in item:
                pid, url = item.split("=", 1)
                peers[pid.strip()] = url.strip().rstrip("/")
    elif RAFT_HEADLESS_SERVICE.strip():
        for i in range(RAFT_REPLICAS):
            pid = f"inventory-{i}"
            peers[pid] = f"http://{pid}.{RAFT_HEADLESS_SERVICE}:{RAFT_PORT}"

    self_url = RAFT_SELF_URL_ENV.strip().rstrip("/")
    if not self_url:
        self_url = peers.get(RAFT_NODE_ID, f"http://{RAFT_NODE_ID}:{RAFT_PORT}")
    return self_url, peers


@asynccontextmanager
async def lifespan(app: FastAPI):
    seed_initial_events()
    self_url, peers = build_raft_peers()
    raft_node = RaftNode(
        node_id=RAFT_NODE_ID,
        self_url=self_url,
        peers=peers,
        apply_callback=apply_raft_command,
    )
    app.state.raft = raft_node
    app.state.proxy_client = httpx.AsyncClient(timeout=10.0)
    await raft_node.start()
    try:
        yield
    finally:
        await raft_node.stop()
        await app.state.proxy_client.aclose()


app = FastAPI(title="TicketMEI - Inventory Service (Raft)", lifespan=lifespan)


@app.middleware("http")
async def observe_requests(request: Request, call_next):
    if request.url.path == "/metrics" or request.url.path.startswith("/raft/"):
        return await call_next(request)

    started_at = perf_counter()
    status_code = 500
    try:
        response = await call_next(request)
        status_code = response.status_code
        return response
    finally:
        route = request.scope.get("route")
        endpoint = route.path if route else request.url.path
        inventory_requests_total.labels(endpoint, str(status_code)).inc()
        inventory_request_duration_seconds.labels(endpoint).observe(perf_counter() - started_at)


async def execute_or_forward_write(
    request: Request, command: Dict[str, Any], payload: Dict[str, Any]
):
    raft_node: RaftNode = request.app.state.raft
    if raft_node.role != "leader":
        leader_url = raft_node.leader_url
        if not leader_url:
            raise HTTPException(
                status_code=503,
                detail="No Raft leader elected, election in progress",
            )
        try:
            upstream = await request.app.state.proxy_client.post(
                f"{leader_url}{request.url.path}",
                json=payload,
            )
            return Response(
                content=upstream.content,
                status_code=upstream.status_code,
                headers={
                    "content-type": upstream.headers.get(
                        "content-type", "application/json"
                    )
                },
            )
        except httpx.HTTPError as exc:
            raise HTTPException(
                status_code=503,
                detail="Failed to forward write to Raft leader",
            ) from exc

    try:
        result = await raft_node.propose(command)
    except (RuntimeError, TimeoutError) as exc:
        raise HTTPException(status_code=503, detail=str(exc)) from exc

    if not result.get("ok"):
        raise HTTPException(
            status_code=int(result["status_code"]),
            detail=result.get("detail", "Inventory operation failed"),
        )
    return JSONResponse(status_code=int(result["status_code"]), content=result["body"])


# --- Raft internal RPC endpoints ---

@app.post("/raft/request_vote")
async def raft_request_vote(request: Request):
    payload = await request.json()
    return await request.app.state.raft.handle_request_vote(payload)


@app.post("/raft/append_entries")
async def raft_append_entries(request: Request):
    payload = await request.json()
    return await request.app.state.raft.handle_append_entries(payload)


@app.get("/raft/status")
async def raft_status(request: Request):
    raft_node: RaftNode = request.app.state.raft
    return {
        "node_id": raft_node.node_id,
        "role": raft_node.role,
        "term": raft_node.current_term,
        "leader_id": raft_node.leader_id,
        "leader_url": raft_node.leader_url,
        "commit_index": raft_node.commit_index,
        "last_applied": raft_node.last_applied,
        "log_length": len(raft_node.log),
        "peers": list(raft_node.peers.keys()),
    }


# --- Public Inventory API ---

@app.post("/inventory/stock")
async def set_stock(stock: StockRequest, request: Request):
    return await execute_or_forward_write(
        request,
        {"op": "set_stock", "event_id": stock.event_id, "total_tickets": stock.total_tickets},
        stock.model_dump(),
    )


@app.post("/inventory/reserve")
async def reserve(body: QuantityRequest, request: Request):
    return await execute_or_forward_write(
        request,
        {"op": "reserve", "event_id": body.event_id, "quantity": body.quantity},
        body.model_dump(),
    )


@app.post("/inventory/release")
async def release(body: QuantityRequest, request: Request):
    return await execute_or_forward_write(
        request,
        {"op": "release", "event_id": body.event_id, "quantity": body.quantity},
        body.model_dump(),
    )


@app.get("/inventory/{event_id}")
def get_inventory(event_id: str):
    record = inventory_state.get(event_id)
    if record is None:
        raise HTTPException(status_code=404, detail="Event not found in inventory")
    return {
        "event_id": event_id,
        "total_tickets": record["total_tickets"],
        "available_tickets": record["available_tickets"],
    }


@app.get("/metrics")
async def metrics():
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)
