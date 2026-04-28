import asyncio
import json
import logging
import time
from typing import Any

from fastapi import WebSocket

logger = logging.getLogger("ws_hub")


class WebSocketHub:
    def __init__(self):
        self._clients: list[WebSocket] = []
        self._event_history: list[dict] = []
        self._max_history = 200

    @property
    def client_count(self) -> int:
        return len(self._clients)

    async def connect(self, ws: WebSocket) -> None:
        await ws.accept()
        self._clients.append(ws)
        logger.info("WebSocket client connected (total: %d)", len(self._clients))

    def disconnect(self, ws: WebSocket) -> None:
        if ws in self._clients:
            self._clients.remove(ws)
        logger.info("WebSocket client disconnected (total: %d)", len(self._clients))

    async def broadcast(self, event_type: str, data: Any) -> None:
        message = json.dumps(
            {
                "type": event_type,
                "timestamp": int(time.time()),
                "data": data,
            }
        )
        self._store_event(event_type, data)
        disconnected = []
        for ws in self._clients:
            try:
                await ws.send_text(message)
            except Exception:
                disconnected.append(ws)
        for ws in disconnected:
            self.disconnect(ws)

    def _store_event(self, event_type: str, data: Any) -> None:
        self._event_history.append(
            {
                "type": event_type,
                "timestamp": int(time.time()),
                "data": data,
            }
        )
        if len(self._event_history) > self._max_history:
            self._event_history = self._event_history[-self._max_history :]

    def get_recent_events(self, limit: int = 50) -> list[dict]:
        return self._event_history[-limit:]

    def serialize_contact(self, contact) -> dict:
        pk = contact.public_key
        if isinstance(pk, bytes):
            pk = pk.hex()
        return {
            "public_key": pk,
            "name": contact.name,
            "adv_type": contact.adv_type,
            "flags": contact.flags,
            "out_path_len": contact.out_path_len,
            "out_path": contact.out_path.hex()
            if isinstance(contact.out_path, bytes)
            else "",
            "last_advert_timestamp": contact.last_advert_timestamp,
            "lastmod": contact.lastmod,
            "gps_lat": contact.gps_lat,
            "gps_lon": contact.gps_lon,
        }
