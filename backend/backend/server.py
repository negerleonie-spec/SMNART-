"""Home Core v2 – Hub auf Render: Auth, Rollen, validierter State, Relay zur lokalen Bridge."""
from __future__ import annotations

import asyncio
import hmac
import json
import logging
import os
import time
import uuid
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Dict, Iterable, Optional, Tuple

from fastapi import FastAPI, WebSocket
from fastapi.responses import FileResponse, JSONResponse

from backend.protocol import (
    ROOM_ID_RE, SCENES, T_ACK, T_ERROR, T_LOG, T_PING, T_PONG, T_STATE_SYNC,
    T_VOICE, T_VOICE_REPLY, Command, clean_room_settings, parse_command,
)
from backend.router import IntentRouter, build_router_from_env

logging.basicConfig(level=os.getenv("LOG_LEVEL", "INFO"))
log = logging.getLogger("home-core")

ROOT = Path(__file__).resolve().parent.parent
INDEX = ROOT / "dashboard" / "index.html"

WS_TOKEN = os.getenv("WS_TOKEN", "")
BRIDGE_TOKEN = os.getenv("BRIDGE_TOKEN", "") or WS_TOKEN  # besser: getrennt setzen!
ALLOW_NO_AUTH = os.getenv("ALLOW_NO_AUTH") == "1"          # NUR für lokale Entwicklung
ALLOWED_ORIGINS = {o.strip() for o in os.getenv("ALLOWED_ORIGINS", "").split(",") if o.strip()}

MAX_MSG_CHARS = 16_384
MAX_ROOMS = 64
RATE_PER_SEC, RATE_BURST = 10.0, 30.0
VOICE_MIN_INTERVAL = 1.0
SEND_TIMEOUT = 5.0


@dataclass(eq=False)
class Conn:
    ws: WebSocket
    role: str  # "client" | "bridge"
    cid: str
    tokens: float = RATE_BURST
    last: float = field(default_factory=time.monotonic)
    last_voice: float = 0.0
    lock: asyncio.Lock = field(default_factory=asyncio.Lock)

    def allow(self) -> bool:
        now = time.monotonic()
        self.tokens = min(RATE_BURST, self.tokens + (now - self.last) * RATE_PER_SEC)
        self.last = now
        if self.tokens < 1:
            return False
        self.tokens -= 1
        return True


class Hub:
    def __init__(self) -> None:
        self.conns: Dict[str, Conn] = {}
        self.bridge: Optional[Conn] = None
        self.router: Optional[IntentRouter] = None
        # Der Event-Loop ist single-threaded: State-Mutationen ohne await dazwischen sind atomar.
        self.state: Dict[str, Any] = {
            "rev": 0, "mode": "hybrid", "activeScene": "focus", "rooms": {}, "bridgeOnline": False,
        }

    # ---------- State ----------
    def snapshot(self) -> Dict[str, Any]:
        return json.loads(json.dumps(self.state))

    def _bump(self) -> None:
        self.state["rev"] += 1

    def _apply(self, cmd: Command) -> None:
        if cmd.kind == "scene":
            self.state["activeScene"] = cmd.payload["scene"]
        elif cmd.kind == "mode":
            self.state["mode"] = cmd.payload["mode"]
        else:
            rooms = self.state["rooms"]
            rooms[cmd.room_id] = {**rooms.get(cmd.room_id, {}), **cmd.payload}

    def _merge_bridge_state(self, p: Dict[str, Any]) -> None:
        """Die Bridge meldet den Ist-Zustand. Nur Whitelist, nie 'mode' (Server ist Quelle)."""
        if p.get("activeScene") in SCENES:
            self.state["activeScene"] = p["activeScene"]
        rooms = p.get("rooms")
        if isinstance(rooms, dict):
            for rid, s in rooms.items():
                if not isinstance(rid, str) or not ROOM_ID_RE.match(rid):
                    continue
                if rid not in self.state["rooms"] and len(self.state["rooms"]) >= MAX_ROOMS:
                    continue
                try:
                    clean = clean_room_settings(s)
                except ValueError:
                    continue
                self.state["rooms"][rid] = {**self.state["rooms"].get(rid, {}), **clean}

    # ---------- Senden ----------
    async def _write(self, conn: Conn, text: str) -> None:
        async with conn.lock:  # keine parallelen Sends auf derselben Verbindung
            await conn.ws.send_text(text)

    async def send(self, conn: Conn, msg: Dict[str, Any]) -> bool:
        try:
            await asyncio.wait_for(self._write(conn, json.dumps(msg)), SEND_TIMEOUT)
            return True
        except Exception:
            log.info("send fehlgeschlagen, trenne %s (%s)", conn.cid, conn.role)
            await self.drop(conn, code=1011, reason="send_failed")
            return False

    async def broadcast(self, msg: Dict[str, Any], roles: Optional[Iterable[str]] = None) -> None:
        targets = [c for c in list(self.conns.values()) if roles is None or c.role in roles]
        if targets:
            await asyncio.gather(*(self.send(c, msg) for c in targets))

    async def broadcast_state(self) -> None:
        # Immer der volle Snapshot (idempotent, mit rev) – Clients ersetzen ihren State.
        await self.broadcast({"topic": T_STATE_SYNC, "payload": self.snapshot()}, roles=("client",))

    async def error(self, conn: Conn, code: str, ref: Optional[str] = None, detail: str = "") -> None:
        payload: Dict[str, Any] = {"code": code, "ref": ref}
        if detail:
            payload["detail"] = detail[:120]
        await self.send(conn, {"topic": T_ERROR, "payload": payload})

    # ---------- Lebenszyklus ----------
    async def add(self, conn: Conn) -> None:
        if conn.role == "bridge" and self.bridge is not None:
            log.warning("Neue Bridge ersetzt bestehende Verbindung")
            await self.drop(self.bridge, code=4000, reason="replaced", notify=False)
        self.conns[conn.cid] = conn
        if conn.role == "bridge":
            self.bridge = conn
            self.state["bridgeOnline"] = True
            self._bump()
            await self.send(conn, {"topic": T_STATE_SYNC, "payload": self.snapshot()})
            await self.broadcast_state()
        else:
            await self.send(conn, {"topic": T_STATE_SYNC, "payload": self.snapshot()})
        log.info("verbunden: %s (%s), gesamt=%d", conn.cid, conn.role, len(self.conns))

    async def drop(self, conn: Conn, code: int = 1000, reason: str = "", notify: bool = True) -> None:
        if self.conns.pop(conn.cid, None) is None:
            return  # idempotent
        was_bridge = conn is self.bridge
        if was_bridge:
            self.bridge = None
            self.state["bridgeOnline"] = False
            self._bump()
        try:
            await asyncio.wait_for(conn.ws.close(code=code, reason=reason), 2)
        except Exception:
            pass
        log.info("getrennt: %s (%s), gesamt=%d", conn.cid, conn.role, len(self.conns))
        if was_bridge and notify:
            await self.broadcast_state()

    # ---------- Empfangsschleife ----------
    async def serve(self, conn: Conn) -> None:
        while True:
            event = await conn.ws.receive()
            if event["type"] == "websocket.disconnect":
                return
            raw = event.get("text")
            if raw is None:
                await self.error(conn, "binary_not_supported")
                continue
            if len(raw) > MAX_MSG_CHARS:
                await self.drop(conn, code=1009, reason="too_large")
                return
            if not conn.allow():
                await self.error(conn, "rate_limited")
                continue
            try:
                msg = json.loads(raw)
            except ValueError:
                await self.error(conn, "bad_json")
                continue
            if not isinstance(msg, dict):
                await self.error(conn, "invalid_message")
                continue
            try:
                await self.dispatch(conn, msg)
            except Exception:
                log.exception("Fehler bei Nachricht von %s", conn.cid)
                await self.error(conn, "internal_error", str(msg.get("id", ""))[:64] or None)

    async def dispatch(self, conn: Conn, msg: Dict[str, Any]) -> None:
        topic, payload = msg.get("topic"), msg.get("payload", {})
        mid = str(msg.get("id") or uuid.uuid4().hex)[:64]
        if not isinstance(topic, str) or not isinstance(payload, dict):
            await self.error(conn, "invalid_message", mid)
            return
        if topic == T_PING:
            await self.send(conn, {"topic": T_PONG, "payload": {"ts": time.time()}})
            return
        if conn.role == "bridge":
            await self.on_bridge_message(conn, topic, payload, mid)
            return
        if topic == T_VOICE:
            await self.on_voice(conn, payload, mid)
            return
        try:
            cmd = parse_command(topic, payload)
        except ValueError as e:
            await self.error(conn, "invalid_command", mid, str(e))
            return
        await self.execute(conn, cmd, mid)

    # ---------- Kommandos ----------
    async def execute(self, conn: Conn, cmd: Command, mid: str) -> None:
        if cmd.kind == "room" and cmd.room_id not in self.state["rooms"] \
                and len(self.state["rooms"]) >= MAX_ROOMS:
            await self.error(conn, "too_many_rooms", mid)
            return
        fwd = {"topic": cmd.topic, "payload": cmd.payload, "id": mid}
        bridge = self.bridge
        if cmd.kind == "mode":
            if bridge:
                await self.send(bridge, fwd)  # Best effort
        else:
            if bridge is None or not await self.send(bridge, fwd):
                await self.error(conn, "bridge_offline", mid)
                return
        self._apply(cmd)
        self._bump()
        await self.broadcast_state()

    async def on_bridge_message(self, conn: Conn, topic: str, payload: Dict[str, Any], mid: str) -> None:
        if topic == T_STATE_SYNC:
            self._merge_bridge_state(payload)
            self._bump()
            await self.broadcast_state()
        elif topic == T_ACK:
            await self.broadcast({"topic": T_ACK, "payload": payload}, roles=("client",))
        elif topic == T_LOG:
            clean = {"level": str(payload.get("level", "info"))[:10], "text": str(payload.get("text", ""))[:200]}
            await self.broadcast({"topic": T_LOG, "payload": clean}, roles=("client",))
        else:
            await self.error(conn, "forbidden_topic", mid)

    async def on_voice(self, conn: Conn, payload: Dict[str, Any], mid: str) -> None:
        text = payload.get("text")
        if self.router is None:
            await self.error(conn, "voice_unavailable", mid)
            return
        if not isinstance(text, str) or not text.strip() or len(text) > 300:
            await self.error(conn, "invalid_utterance", mid)
            return
        now = time.monotonic()
        if now - conn.last_voice < VOICE_MIN_INTERVAL:
            await self.error(conn, "rate_limited", mid)
            return
        conn.last_voice = now
        # Hinweis: der LLM-Fallback (max. ~6 s) blockiert nur die Verbindung des Sprechers.
        result = await self.router.route(text, mode=self.state["mode"], state=self.snapshot())
        await self.broadcast({"topic": T_VOICE_REPLY, "payload": {
            "ref": mid, "text": text, "reply": result.reply, "status": result.status,
            "source": result.source,
        }}, roles=("client",))
        for cmd in result.commands:
            await self.execute(conn, cmd, uuid.uuid4().hex)


hub = Hub()


# ---------- Auth ----------
def _extract_token(ws: WebSocket) -> Tuple[str, Optional[str]]:
    """Bevorzugt: Authorization-Header (Bridge) oder Subprotocol 'bearer, <token>' (Browser).
    Query-Parameter ?token= bleibt als Fallback (landet sonst in Logs → --no-access-log)."""
    auth = ws.headers.get("authorization", "")
    if auth.lower().startswith("bearer "):
        return auth[7:].strip(), None
    protos = [p.strip() for p in ws.headers.get("sec-websocket-protocol", "").split(",") if p.strip()]
    if len(protos) == 2 and protos[0] == "bearer":
        return protos[1], "bearer"
    return ws.query_params.get("token", ""), None


def _authenticate(ws: WebSocket) -> Tuple[Optional[str], Optional[str]]:
    role = "bridge" if ws.query_params.get("role") == "bridge" else "client"
    expected = BRIDGE_TOKEN if role == "bridge" else WS_TOKEN
    token, sub = _extract_token(ws)
    if not expected:
        return (role, sub) if ALLOW_NO_AUTH else (None, None)  # fail closed
    if token and hmac.compare_digest(token.encode(), expected.encode()):
        return role, sub
    return None, None


@asynccontextmanager
async def lifespan(_: FastAPI):
    if not WS_TOKEN and not ALLOW_NO_AUTH:
        log.error("WS_TOKEN fehlt – alle WebSocket-Verbindungen werden abgelehnt.")
    if ALLOW_NO_AUTH:
        log.warning("ALLOW_NO_AUTH=1 – nur für lokale Entwicklung verwenden!")
    if WS_TOKEN and BRIDGE_TOKEN == WS_TOKEN:
        log.warning("BRIDGE_TOKEN == WS_TOKEN: ein Dashboard könnte sich als Bridge ausgeben. Getrennte Tokens setzen.")
    try:
        hub.router = build_router_from_env()
    except Exception:
        log.exception("Router-Init fehlgeschlagen – Voice deaktiviert")
    yield
    for c in list(hub.conns.values()):
        await hub.drop(c, code=1001, reason="server_shutdown", notify=False)


app = FastAPI(lifespan=lifespan)


@app.get("/")
def index():
    if not INDEX.is_file():
        return JSONResponse({"error": "dashboard/index.html fehlt"}, status_code=404)
    return FileResponse(INDEX)


@app.get("/health")
def health():
    return {"ok": True, "clients": sum(1 for c in hub.conns.values() if c.role == "client"),
            "bridge": hub.bridge is not None}


@app.websocket("/ws")
async def ws_endpoint(ws: WebSocket):
    role, subprotocol = _authenticate(ws)
    if role is None:
        await asyncio.sleep(0.5)  # bremst Brute-Force
        await ws.close(code=1008)
        return
    if role == "client" and ALLOWED_ORIGINS and ws.headers.get("origin", "") not in ALLOWED_ORIGINS:
        await ws.close(code=1008)
        return
    await ws.accept(subprotocol=subprotocol)
    conn = Conn(ws=ws, role=role, cid=uuid.uuid4().hex[:8])
    try:
        await hub.add(conn)
        await hub.serve(conn)
    except Exception:
        log.exception("Verbindung %s abgebrochen", conn.cid)
    finally:
        await hub.drop(conn)
