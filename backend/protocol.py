"""Gemeinsames Protokoll: Topics, Validierung, Command-Parsing (Server, Bridge, Router)."""
from __future__ import annotations

import re
from dataclasses import dataclass
from typing import Any, Dict, Optional

T_SCENE = "home/scene/set"
T_MODE = "home/system/mode"
T_STATE_SYNC = "home/state/sync"
T_ACK = "home/command/ack"
T_LOG = "home/event/log"
T_ERROR = "home/system/error"
T_PING = "home/system/ping"
T_PONG = "home/system/pong"
T_VOICE = "home/voice/utterance"
T_VOICE_REPLY = "home/voice/reply"

SCENES = ("focus", "evening", "gaming", "all_off")
MODES = ("local", "hybrid")

ROOM_ID_RE = re.compile(r"^[a-z0-9_-]{1,32}$")
ROOM_TOPIC_RE = re.compile(r"^home/room/([a-z0-9_-]{1,32})/set$")
HEX_RE = re.compile(r"^#[0-9a-fA-F]{6}$")
ROOM_KEYS = {"on", "brightness", "color"}


def room_topic(room_id: str) -> str:
    return f"home/room/{room_id}/set"


def clean_room_settings(raw: Any) -> Dict[str, Any]:
    """Whitelist + Typprüfung. Wirft ValueError bei ungültigen Eingaben."""
    if not isinstance(raw, dict):
        raise ValueError("settings must be an object")
    extra = set(raw) - ROOM_KEYS
    if extra:
        raise ValueError(f"unknown keys: {sorted(extra)}")
    out: Dict[str, Any] = {}
    if "on" in raw:
        if not isinstance(raw["on"], bool):
            raise ValueError("on must be boolean")
        out["on"] = raw["on"]
    if "brightness" in raw:
        b = raw["brightness"]
        if isinstance(b, bool) or not isinstance(b, (int, float)) or not 0 <= b <= 100:
            raise ValueError("brightness must be 0..100")
        out["brightness"] = int(round(b))
    if "color" in raw:
        c = raw["color"]
        if not isinstance(c, str) or not HEX_RE.match(c):
            raise ValueError("color must be #rrggbb")
        out["color"] = c.lower()
    if not out:
        raise ValueError("empty settings")
    return out


@dataclass(frozen=True)
class Command:
    kind: str  # "scene" | "room" | "mode"
    topic: str
    payload: Dict[str, Any]
    room_id: Optional[str] = None


def parse_command(topic: Any, payload: Any) -> Command:
    """Validiert ein Steuer-Kommando. Wirft ValueError (sichere, kurze Meldung)."""
    if not isinstance(topic, str) or not isinstance(payload, dict):
        raise ValueError("invalid message")
    if topic == T_SCENE:
        scene = payload.get("scene")
        if scene not in SCENES:
            raise ValueError("unknown scene")
        return Command("scene", topic, {"scene": scene})
    if topic == T_MODE:
        mode = payload.get("mode")
        if mode not in MODES:
            raise ValueError("unknown mode")
        return Command("mode", topic, {"mode": mode})
    m = ROOM_TOPIC_RE.match(topic)
    if m:
        return Command("room", topic, clean_room_settings(payload), m.group(1))
    raise ValueError("unknown topic")
