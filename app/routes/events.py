import json
import logging

from fastapi import APIRouter, WebSocket, WebSocketDisconnect

from app.mesh_manager import MeshManager
from app.ws_hub import WebSocketHub

logger = logging.getLogger("routes.events")

router = APIRouter(tags=["events"])

hub: WebSocketHub | None = None
mesh: MeshManager | None = None


def set_deps(h: WebSocketHub, m: MeshManager) -> None:
    global hub, mesh
    hub = h
    mesh = m


@router.websocket("/ws/events")
async def events_websocket(ws: WebSocket):
    if not hub:
        await ws.close(code=1011, reason="Server not ready")
        return
    await hub.connect(ws)
    try:
        while True:
            try:
                raw = await ws.receive_text()
                if not raw:
                    continue
                try:
                    msg = json.loads(raw)
                except json.JSONDecodeError:
                    continue
                await _handle_client_message(ws, msg)
            except WebSocketDisconnect:
                break
    finally:
        hub.disconnect(ws)


async def _handle_client_message(ws: WebSocket, msg: dict) -> None:
    msg_type = msg.get("type", "")
    if msg_type == "ping":
        await ws.send_text(json.dumps({"type": "pong"}))
    elif msg_type == "get_recent_events":
        limit = msg.get("limit", 50)
        events = hub.get_recent_events(limit)
        await ws.send_text(json.dumps({"type": "recent_events", "data": events}))
    elif msg_type == "get_node_info":
        if mesh:
            await ws.send_text(
                json.dumps({"type": "node_info", "data": mesh.get_node_info()})
            )
    elif msg_type == "get_contacts":
        if mesh:
            since = msg.get("since", 0)
            await ws.send_text(
                json.dumps({"type": "contacts", "data": mesh.get_contacts(since)})
            )
    elif msg_type == "send_message":
        if mesh:
            pk = msg.get("public_key", "")
            text = msg.get("text", "")
            txt_type = msg.get("txt_type", 0)
            result = await mesh.send_text_message(pk, text, txt_type)
            await ws.send_text(json.dumps({"type": "send_result", "data": result}))
    elif msg_type == "send_channel_message":
        if mesh:
            idx = msg.get("channel_idx", 0)
            text = msg.get("text", "")
            result = await mesh.send_channel_message(idx, text)
            await ws.send_text(json.dumps({"type": "send_result", "data": result}))
