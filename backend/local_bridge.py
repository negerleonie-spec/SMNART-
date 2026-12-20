#!/usr/bin/env python3
"""Home Core v2 – lokale Bridge (Heimnetz).

Baut AUSGEHEND eine wss://-Verbindung zu Render auf (keine Portfreigabe nötig),
setzt Kommandos auf MQTT/Tapo um und meldet Ist-Zustand zurück.

Start (im Repo-Root):  python -m backend.local_bridge --dry-run --url ws://localhost:8000/ws
"""
from __future__ import annotations

import argparse
import asyncio
import colorsys
import json
import logging
import os
import random
import signal
import sys
import time
from collections import OrderedDict
from pathlib import Path
from typing import Any, Dict, List, Optional
from urllib.parse import parse_qsl, urlencode, urlparse, urlunparse

from backend.protocol import (
    MODES, T_ACK, T_LOG, T_MODE, T_PING, T_STATE_SYNC, Command, clean_room_settings, parse_command,
)

log = logging.getLogger("bridge")
DEVICE_TIMEOUT = 8.0


def _all_off(rooms: List[str]) -> Dict[str, Any]:
    return {r: {"on": False} for r in rooms}


_ROOMS = {
    "wohnzimmer": [{"driver": "tapo", "model": "l530", "ip": "192.168.1.50"}],
    "buero": [{"driver": "mqtt", "topic": "zigbee2mqtt/buero_licht/set"}],
    "schlafzimmer": [{"driver": "mqtt", "topic": "zigbee2mqtt/schlafzimmer_licht/set"}],
    "kueche": [{"driver": "tapo", "model": "l510", "ip": "192.168.1.51"}],
}
DEMO_CONFIG: Dict[str, Any] = {
    "mqtt": {"host": "127.0.0.1", "port": 1883, "base": "home", "mirror": False},
    "rooms": _ROOMS,
    "scenes": {
        "focus": {"buero": {"on": True, "brightness": 100}, "wohnzimmer": {"on": False}},
        "evening": {"wohnzimmer": {"on": True, "brightness": 40, "color": "#ffb066"},
                    "kueche": {"on": True, "brightness": 30}, "buero": {"on": False}},
        "gaming": {"wohnzimmer": {"on": True, "brightness": 20, "color": "#7a3cff"},
                   "buero": {"on": True, "brightness": 15, "color": "#00e5ff"}},
        "all_off": _all_off(list(_ROOMS)),
    },
}


# ------------------------------------------------------------------ Config
def load_config(path: Optional[str]) -> Dict[str, Any]:
    if path and Path(path).is_file():
        cfg = json.loads(Path(path).read_text(encoding="utf-8"))
        log.info("Config: %s", path)
    else:
        if path:
            log.warning("Config %s nicht gefunden – nutze eingebaute Demo-Config", path)
        cfg = json.loads(json.dumps(DEMO_CONFIG))
    cfg.setdefault("mqtt", DEMO_CONFIG["mqtt"])
    for room, devices in cfg.get("rooms", {}).items():
        for d in devices:
            if d.get("driver") == "mqtt" and "topic" not in d:
                raise SystemExit(f"Config: {room}: mqtt-Gerät braucht 'topic'")
            if d.get("driver") == "tapo" and not {"model", "ip"} <= set(d):
                raise SystemExit(f"Config: {room}: tapo-Gerät braucht 'model' und 'ip'")
            if d.get("driver") not in ("mqtt", "tapo"):
                raise SystemExit(f"Config: {room}: unbekannter driver {d.get('driver')!r}")
    for scene, plan in cfg.get("scenes", {}).items():
        for room, s in plan.items():
            if room not in cfg["rooms"]:
                raise SystemExit(f"Config: Szene {scene}: unbekannter Raum {room}")
            clean_room_settings(s)
    return cfg


def backoff(attempt: int, base: float = 1.0, cap: float = 60.0) -> float:
    ceiling = min(cap, base * (2 ** attempt))
    return ceiling / 2 + random.uniform(0, ceiling / 2)  # "equal jitter"


# ------------------------------------------------------------------ Treiber
class Driver:
    label = "?"

    async def apply(self, s: Dict[str, Any]) -> None:
        raise NotImplementedError


class DryRunDriver(Driver):
    def __init__(self, label: str) -> None:
        self.label = label

    async def apply(self, s: Dict[str, Any]) -> None:
        log.info("[DRY-RUN] %s <- %s", self.label, s)


class MqttBus:
    """Eine MQTT-Verbindung mit eigener Reconnect-Schleife."""

    def __init__(self, cfg: Dict[str, Any]) -> None:
        self.cfg = cfg
        self._client = None
        self._task: Optional[asyncio.Task] = None

    def start(self) -> None:
        self._task = asyncio.create_task(self._run(), name="mqtt")

    async def stop(self) -> None:
        if self._task:
            self._task.cancel()
            await asyncio.gather(self._task, return_exceptions=True)

    async def _run(self) -> None:
        import aiomqtt  # lazy: Dry-Run braucht es nicht

        attempt = 0
        while True:
            t0 = time.monotonic()
            try:
                async with aiomqtt.Client(
                    hostname=self.cfg.get("host", "127.0.0.1"), port=int(self.cfg.get("port", 1883)),
                    username=self.cfg.get("username") or os.getenv("MQTT_USERNAME"),
                    password=os.getenv("MQTT_PASSWORD") or self.cfg.get("password"),
                    identifier="home-core-bridge", keepalive=30,
                ) as client:
                    self._client = client
                    await client.subscribe(f"{self.cfg.get('base', 'home')}/bridge/ping")
                    log.info("MQTT verbunden")
                    async for _ in client.messages:  # hält die Verbindung, wirft bei Abbruch
                        pass
            except asyncio.CancelledError:
                raise
            except Exception as e:
                log.warning("MQTT getrennt: %r", e)
            finally:
                self._client = None
            attempt = 0 if time.monotonic() - t0 > 30 else attempt + 1
            await asyncio.sleep(backoff(attempt))

    async def publish(self, topic: str, payload: str, retain: bool = False) -> None:
        c = self._client
        if c is None:
            raise ConnectionError("MQTT nicht verbunden")
        await c.publish(topic, payload=payload, qos=1, retain=retain)


class MqttDriver(Driver):
    """Zigbee2MQTT-Stil ({"state":"ON","brightness":0..254,"color":{"hex":..}}). Bei Bedarf anpassen."""

    def __init__(self, label: str, bus: MqttBus, topic: str) -> None:
        self.label, self.bus, self.topic = label, bus, topic

    async def apply(self, s: Dict[str, Any]) -> None:
        p: Dict[str, Any] = {}
        br = s.get("brightness")
        on = False if br == 0 else s.get("on")
        if on is not None:
            p["state"] = "ON" if on else "OFF"
        if br:
            p["brightness"] = round(br * 254 / 100)
            p.setdefault("state", "ON")
        if "color" in s and on is not False:
            p["color"] = {"hex": s["color"]}
            p.setdefault("state", "ON")
        await self.bus.publish(self.topic, json.dumps(p))


class TapoSession:
    def __init__(self) -> None:
        self._client = None

    def client(self):
        if self._client is None:
            from tapo import ApiClient  # lazy

            self._client = ApiClient(os.environ["TAPO_EMAIL"], os.environ["TAPO_PASSWORD"])
        return self._client


class TapoDriver(Driver):
    COLOR = {"l530", "l535", "l630", "l900", "l920", "l930"}
    DIMMABLE = COLOR | {"l510", "l520", "l610"}

    def __init__(self, label: str, session: TapoSession, model: str, ip: str) -> None:
        self.label, self.session, self.model, self.ip = label, session, model.lower(), ip
        self._dev = None

    async def _handle(self):
        if self._dev is None:
            factory = getattr(self.session.client(), self.model, None)
            if factory is None:
                raise ValueError(f"tapo: Modell {self.model!r} unbekannt")
            self._dev = await factory(self.ip)
        return self._dev

    async def apply(self, s: Dict[str, Any]) -> None:
        try:
            dev = await self._handle()
            br = s.get("brightness")
            on = False if br == 0 else s.get("on")
            if on is False:
                await dev.off()
                return
            await dev.on()
            if br and self.model in self.DIMMABLE:
                await dev.set_brightness(br)
            if "color" in s:
                if self.model in self.COLOR:
                    c = s["color"]
                    h, sat, _ = colorsys.rgb_to_hsv(*(int(c[i:i + 2], 16) / 255 for i in (1, 3, 5)))
                    await dev.set_hue_saturation(int(h * 360), int(sat * 100))
                else:
                    log.warning("%s: Farbe nicht unterstützt (%s)", self.label, self.model)
        except Exception:
            self._dev = None  # nächster Versuch loggt neu ein
            raise


# ------------------------------------------------------------------ Controller
class DeviceController:
    def __init__(self, cfg: Dict[str, Any], dry_run: bool) -> None:
        self.cfg, self.dry_run = cfg, dry_run
        self._bus: Optional[MqttBus] = None
        self._tapo: Optional[TapoSession] = None
        self.rooms: Dict[str, List[Driver]] = {}
        mirror = bool(cfg["mqtt"].get("mirror"))
        if mirror and not dry_run:
            self._get_bus()
        for room_id, devices in cfg["rooms"].items():
            drivers: List[Driver] = []
            for i, d in enumerate(devices):
                label = f"{room_id}#{i}:{d['driver']}"
                if dry_run:
                    drivers.append(DryRunDriver(label))
                elif d["driver"] == "mqtt":
                    drivers.append(MqttDriver(label, self._get_bus(), d["topic"]))
                else:
                    if not (os.getenv("TAPO_EMAIL") and os.getenv("TAPO_PASSWORD")):
                        raise SystemExit("TAPO_EMAIL / TAPO_PASSWORD fehlen (oder --dry-run nutzen)")
                    self._tapo = self._tapo or TapoSession()
                    drivers.append(TapoDriver(label, self._tapo, d["model"], d["ip"]))
            self.rooms[room_id] = drivers

    def _get_bus(self) -> MqttBus:
        self._bus = self._bus or MqttBus(self.cfg["mqtt"])
        return self._bus

    def start(self) -> None:
        if self._bus:
            self._bus.start()

    async def stop(self) -> None:
        if self._bus:
            await self._bus.stop()

    @staticmethod
    async def _one(drv: Driver, s: Dict[str, Any]) -> None:
        await asyncio.wait_for(drv.apply(s), DEVICE_TIMEOUT)

    async def set_room(self, room_id: str, s: Dict[str, Any]) -> List[str]:
        drivers = self.rooms.get(room_id)
        if drivers is None:
            return [f"Raum '{room_id}' nicht in der Bridge-Config"]
        res = await asyncio.gather(*(self._one(d, s) for d in drivers), return_exceptions=True)
        return [f"{d.label}: {r!r}" for d, r in zip(drivers, res) if isinstance(r, Exception)]

    async def set_scene(self, scene: str) -> Dict[str, List[str]]:
        plan = self.cfg["scenes"].get(scene)
        if plan is None:
            raise KeyError(f"Szene '{scene}' nicht in der Bridge-Config")
        names = list(plan)
        results = await asyncio.gather(*(self.set_room(r, plan[r]) for r in names))
        return dict(zip(names, results))

    async def mirror(self, topic: str, payload: Dict[str, Any]) -> None:
        """Optional: Topics 1:1 auf MQTT spiegeln (z. B. für Home Assistant)."""
        if not self.cfg["mqtt"].get("mirror"):
            return
        if self.dry_run:
            log.info("[DRY-RUN] mqtt mirror %s %s", topic, payload)
        elif self._bus:
            await asyncio.wait_for(
                self._bus.publish(topic, json.dumps(payload), retain=(topic == T_MODE)), DEVICE_TIMEOUT)


# ------------------------------------------------------------------ Bridge
class Bridge:
    def __init__(self, url: str, token: str, ctl: DeviceController, dry_run: bool) -> None:
        self.url, self.token, self.ctl, self.dry_run = url, token, ctl, dry_run
        self.mode = "hybrid"
        self._seen: "OrderedDict[str, None]" = OrderedDict()

    def _duplicate(self, mid: str) -> bool:
        if mid in self._seen:
            return True
        self._seen[mid] = None
        while len(self._seen) > 256:
            self._seen.popitem(last=False)
        return False

    async def run(self) -> None:
        from websockets.asyncio.client import connect
        from websockets.exceptions import InvalidStatus

        attempt = 0
        while True:
            t0 = time.monotonic()
            auth_failed = False
            try:
                async with connect(
                    self.url, additional_headers={"Authorization": f"Bearer {self.token}"},
                    open_timeout=15, ping_interval=20, ping_timeout=20, close_timeout=5,
                    max_size=64 * 1024,
                ) as ws:
                    await self._session(ws)
            except asyncio.CancelledError:
                raise
            except InvalidStatus as e:
                code = e.response.status_code
                auth_failed = code in (401, 403)
                log.error("Server lehnt ab (HTTP %s)%s", code, " – Token/Rolle prüfen" if auth_failed else "")
            except Exception as e:
                log.warning("Verbindung verloren/fehlgeschlagen: %r", e)
            attempt = 0 if time.monotonic() - t0 > 30 else attempt + 1
            delay = 60.0 if auth_failed else backoff(attempt)
            log.info("Neuer Versuch in %.1fs (Versuch %d)", delay, attempt)
            await asyncio.sleep(delay)

    async def _send(self, ws, topic: str, payload: Dict[str, Any]) -> None:
        await ws.send(json.dumps({"topic": topic, "payload": payload}))

    async def _session(self, ws) -> None:
        log.info("Mit Hub verbunden%s", " (dry-run)" if self.dry_run else "")
        await self._send(ws, T_LOG, {"level": "info",
                                     "text": "Bridge verbunden" + (" (dry-run)" if self.dry_run else "")})
        async for raw in ws:
            if isinstance(raw, bytes):
                continue
            try:
                msg = json.loads(raw)
            except ValueError:
                continue
            if isinstance(msg, dict):
                try:
                    await self._handle(ws, msg)
                except Exception:
                    log.exception("Fehler beim Verarbeiten: %s", str(raw)[:200])

    async def _handle(self, ws, msg: Dict[str, Any]) -> None:
        topic, payload, mid = msg.get("topic"), msg.get("payload"), msg.get("id")
        if topic == T_PING or not isinstance(topic, str) or not isinstance(payload, dict):
            return
        if topic == T_STATE_SYNC:  # Snapshot nach (Re-)Connect: nur Modus übernehmen, NICHT Geräte schalten
            if payload.get("mode") in MODES:
                self.mode = payload["mode"]
            return
        try:
            cmd: Command = parse_command(topic, payload)
        except ValueError as e:
            log.warning("Ungültiges Kommando verworfen: %s", e)
            return
        if mid and self._duplicate(str(mid)):
            return

        errors: Dict[str, Any] = {}
        state: Dict[str, Any] = {}
        if cmd.kind == "scene":
            scene = cmd.payload["scene"]
            try:
                results = await self.ctl.set_scene(scene)
            except KeyError as e:
                errors["scene"] = [str(e)]
                results = {}
            errors.update({r: e for r, e in results.items() if e})
            ok_rooms = {r: self.ctl.cfg["scenes"][scene][r] for r, e in results.items() if not e}
            if ok_rooms:
                state = {"activeScene": scene, "rooms": ok_rooms}
            summary = f"Szene {scene}" + (" (teilweise Fehler)" if errors else " aktiv")
        elif cmd.kind == "room":
            errs = await self.ctl.set_room(cmd.room_id, cmd.payload)
            if errs:
                errors[cmd.room_id] = errs
            else:
                state = {"rooms": {cmd.room_id: cmd.payload}}
            summary = f"Raum {cmd.room_id}" + (" Fehler" if errs else " gesetzt")
        else:
            self.mode = cmd.payload["mode"]
            summary = f"Modus {self.mode}"

        if not errors:
            try:
                await self.ctl.mirror(cmd.topic, cmd.payload)
            except Exception as e:
                log.warning("MQTT-Mirror fehlgeschlagen: %r", e)
        for r, e in errors.items():
            log.error("%s: %s", r, e)

        await self._send(ws, T_ACK, {"ref": mid, "topic": topic, "ok": not errors, "errors": errors})
        if state:
            await self._send(ws, T_STATE_SYNC, state)
        await self._send(ws, T_LOG, {"level": "error" if errors else "info",
                                     "text": ("[dry-run] " if self.dry_run else "") + summary})


# ------------------------------------------------------------------ main
def build_url(raw: str) -> str:
    u = urlparse(raw)
    if u.scheme not in ("ws", "wss"):
        raise SystemExit("URL muss mit wss:// (oder ws:// für localhost) beginnen")
    if u.scheme == "ws" and (u.hostname or "") not in ("localhost", "127.0.0.1", "::1"):
        raise SystemExit("Unverschlüsseltes ws:// ist nur für localhost erlaubt")
    q = dict(parse_qsl(u.query))
    q["role"] = "bridge"
    return urlunparse(u._replace(path=u.path if u.path not in ("", "/") else "/ws", query=urlencode(q)))


async def amain(args: argparse.Namespace) -> None:
    token = os.getenv("e809ffe09e606b1bdf753759b0027dea") or os.getenv("9cb942717b701209ea3c4ebb4def92b0")
    if not token:
        raise SystemExit("BRIDGE_TOKEN (oder WS_TOKEN) nicht gesetzt")
    if not args.url:
        raise SystemExit("--url oder RENDER_WS_URL fehlt (z. B. wss://home-core-v2.onrender.com/ws)")
    cfg = load_config(args.config)
    ctl = DeviceController(cfg, dry_run=args.dry_run)
    bridge = Bridge(build_url(args.url), token, ctl, args.dry_run)

    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, stop.set)
        except NotImplementedError:  # Windows
            pass
    ctl.start()
    runner = asyncio.create_task(bridge.run())
    await stop.wait()
    runner.cancel()
    await asyncio.gather(runner, return_exceptions=True)
    await ctl.stop()


def main() -> None:
    ap = argparse.ArgumentParser(description="Home Core v2 – lokale Bridge")
    ap.add_argument("--url", default=os.getenv("RENDER_WS_URL"))
    ap.add_argument("--config", default=os.getenv("BRIDGE_CONFIG", "bridge_config.json"))
    ap.add_argument("--dry-run", action="store_true", default=os.getenv("BRIDGE_DRY_RUN") == "1",
                    help="Keine echten Geräte-/MQTT-Zugriffe, nur Logging")
    ap.add_argument("--print-config", action="store_true", help="Demo-Config ausgeben und beenden")
    ap.add_argument("-v", "--verbose", action="store_true")
    args = ap.parse_args()
    if args.print_config:
        print(json.dumps(DEMO_CONFIG, indent=2, ensure_ascii=False))
        return
    logging.basicConfig(level=logging.DEBUG if args.verbose else logging.INFO,
                        format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    if sys.platform == "win32":  # aiomqtt/paho braucht den Selector-Loop
        asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())
    try:
        asyncio.run(amain(args))
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
