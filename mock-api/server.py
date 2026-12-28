import asyncio
import copy
import json
import os
from pathlib import Path
from typing import Any

import uvicorn
from fastapi import FastAPI, HTTPException, Request
from pydantic import BaseModel, Field


app = FastAPI()

# The app a caller belongs to unless a case placed it in another.
DEFAULT_APP = "myapp-postgres"
INITIAL_INSTANCES = int(os.environ.get("INITIAL_INSTANCE_COUNT", "3"))

_state: dict[str, Any] = {
    "nodes": [],
    "instances": INITIAL_INSTANCES,
    "client_nodes": {},
    "app_nodes": {},
    "delay_ms": 0,
    "error": False,
    "error_status": 500,
    "public_spec": False,
    "spec_hash": "registration",
}
_initial_nodes: list[dict[str, Any]] = []


class NodesPayload(BaseModel):
    nodes: list[dict[str, Any]] = Field(default_factory=list)


class DelayPayload(BaseModel):
    ms: int = 0


class ErrorPayload(BaseModel):
    enabled: bool = False
    status: int = 500


@app.on_event("startup")
async def load_initial_nodes() -> None:
    global _initial_nodes

    initial_nodes_file = os.environ.get("INITIAL_NODES_FILE")
    if not initial_nodes_file:
        _initial_nodes = []
        _state["nodes"] = []
        return

    # The node list is written for 172.20.0.0/16; a cluster on another network
    # (PGC_NET) gets the same list on its own.
    text = Path(initial_nodes_file).read_text().replace("172.20.", os.environ.get("PGC_NET", "172.20") + ".")
    data = json.loads(text)
    nodes = data.get("data", data)
    if not isinstance(nodes, list):
        raise RuntimeError("INITIAL_NODES_FILE must contain a node list or a JSON object with a data field")

    _initial_nodes = copy.deepcopy(nodes)
    _state["nodes"] = copy.deepcopy(_initial_nodes)


@app.get("/apps/location/{app_name}")
async def app_location(app_name: str, request: Request) -> dict[str, Any]:
    await asyncio.sleep(_state["delay_ms"] / 1000)
    if _state["error"]:
        raise HTTPException(status_code=_state["error_status"], detail="mock API error")
    # A client's own list first (placement tests), then the app's (a second app,
    # such as a move's source), then the cluster's.
    nodes = _state["client_nodes"].get(request.client.host, _state["app_nodes"].get(app_name, _state["nodes"]))
    return {"status": "success", "data": copy.deepcopy(nodes)}


@app.get("/hostinfo")
async def hostinfo(request: Request) -> dict[str, Any]:
    """What FluxOS tells an app's container about itself: the app, and the address its node is listed at."""
    ip = request.client.host
    app_name = next((name for name, nodes in _state["app_nodes"].items() if any(n["ip"] == ip for n in nodes)), DEFAULT_APP)
    return {"status": "success", "data": {"appName": app_name, "ip": ip}}


@app.get("/apps/appspecifications/{app_name}")
async def app_specifications(app_name: str) -> dict[str, Any]:
    await asyncio.sleep(_state["delay_ms"] / 1000)
    if _state["error"]:
        raise HTTPException(status_code=_state["error_status"], detail="mock API error")
    spec = {"name": app_name, "version": 8, "instances": _state["instances"], "hash": _state["spec_hash"]}
    if _state.get("public_spec"):
        spec["compose"] = [{"name": "postgres"}]
    else:
        spec.update(enterprise="mock-encrypted-specification", compose=[])
    return {"status": "success", "data": spec}


@app.post("/admin/spec-public/{public}")
async def set_spec_public(public: bool) -> dict[str, Any]:
    _state["public_spec"] = public
    return {"status": "ok", "public_spec": public}


@app.post("/admin/spec-hash/{spec_hash}")
async def set_spec_hash(spec_hash: str) -> dict[str, Any]:
    _state["spec_hash"] = spec_hash
    return {"status": "ok", "spec_hash": spec_hash}


@app.post("/admin/instances/{count}")
async def set_instances(count: int) -> dict[str, Any]:
    _state["instances"] = count
    return {"status": "ok", "instances": count}


@app.post("/admin/set-nodes")
async def set_nodes(payload: NodesPayload) -> dict[str, Any]:
    _state["nodes"] = copy.deepcopy(payload.nodes)
    return {"status": "ok", "nodes": copy.deepcopy(_state["nodes"])}


@app.put("/admin/client-nodes/{ip}")
async def set_client_nodes(ip: str, payload: NodesPayload) -> dict[str, str]:
    _state["client_nodes"][ip] = copy.deepcopy(payload.nodes)
    return {"status": "ok"}


@app.put("/admin/app-nodes/{app_name}")
async def set_app_nodes(app_name: str, payload: NodesPayload) -> dict[str, str]:
    _state["app_nodes"][app_name] = copy.deepcopy(payload.nodes)
    return {"status": "ok"}


@app.delete("/admin/app-nodes/{app_name}")
async def reset_app_nodes(app_name: str) -> dict[str, str]:
    _state["app_nodes"].pop(app_name, None)
    return {"status": "ok"}


@app.delete("/admin/client-nodes/{ip}")
async def reset_client_nodes(ip: str) -> dict[str, str]:
    _state["client_nodes"].pop(ip, None)
    return {"status": "ok"}


@app.post("/admin/set-delay")
async def set_delay(payload: DelayPayload) -> dict[str, Any]:
    _state["delay_ms"] = payload.ms
    return {"status": "ok", "delay_ms": _state["delay_ms"]}


@app.post("/admin/set-error")
async def set_error(payload: ErrorPayload) -> dict[str, Any]:
    _state["error"] = payload.enabled
    _state["error_status"] = payload.status
    return {
        "status": "ok",
        "error": _state["error"],
        "error_status": _state["error_status"],
    }


@app.post("/admin/reset")
async def reset_state() -> dict[str, Any]:
    _state["nodes"] = copy.deepcopy(_initial_nodes)
    _state["instances"] = INITIAL_INSTANCES
    _state["client_nodes"].clear()
    _state["app_nodes"].clear()
    _state["delay_ms"] = 0
    _state["error"] = False
    _state["error_status"] = 500
    _state["public_spec"] = False
    _state["spec_hash"] = "registration"
    return {"status": "ok", "state": copy.deepcopy(_state)}


@app.get("/admin/state")
async def admin_state() -> dict[str, Any]:
    return copy.deepcopy(_state)


@app.get("/health")
async def health() -> dict[str, str]:
    return {"status": "ok"}


async def serve() -> None:
    """The Flux API on port 80, and on 16101 what a node serves its containers as fluxnode.service."""
    await asyncio.gather(*(uvicorn.Server(uvicorn.Config(app, host="0.0.0.0", port=port, lifespan=lifespan)).serve()
                           for port, lifespan in ((80, "on"), (16101, "off"))))


if __name__ == "__main__":
    asyncio.run(serve())
