from __future__ import annotations
import asyncio
from fastapi import WebSocket

class WSNotifier:
    def __init__(self):
        self._lock = asyncio.Lock()
        self._users: dict[str, set[WebSocket]] = {}

    async def connect(self, user_id: str, ws: WebSocket):
        await ws.accept()
        async with self._lock:
            self._users.setdefault(user_id, set()).add(ws)

    async def disconnect(self, user_id: str, ws: WebSocket):
        async with self._lock:
            conns = self._users.get(user_id)
            if not conns:
                return
            conns.discard(ws)
            if not conns:
                self._users.pop(user_id, None)

    async def notify_user(self, user_id: str, payload: dict):
        async with self._lock:
            conns = list(self._users.get(user_id, set()))
        for ws in conns:
            try:
                await ws.send_json(payload)
            except Exception:
                await self.disconnect(user_id, ws)
