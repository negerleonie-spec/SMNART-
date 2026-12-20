# Home Core v2

Local-first Smart Home: Wand-Dashboard (`dashboard/index.html`) → Hub auf Render (`backend/server.py`) ⇄ lokale Bridge im Heimnetz (`backend/local_bridge.py`) → MQTT / Tapo.
Die Bridge verbindet sich **ausgehend** per `wss://` – keine Portfreigabe im Router nötig.

## Lokal testen (ohne Hardware)
```bash
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt -r requirements-bridge.txt
export WS_TOKEN=dev-client BRIDGE_TOKEN=dev-bridge
uvicorn backend.server:app --reload --port 8000
# zweites Terminal (gleiche Env-Vars):
python -m backend.local_bridge --url ws://localhost:8000/ws --dry-run
```
Dashboard: http://localhost:8000 – Kommandos erscheinen in der Bridge als `[DRY-RUN] …`.

## Deploy auf Render
1. Repo zu GitHub pushen (`render.yaml` im Root).
2. Render → New → Blueprint → Repo wählen.
3. Secrets setzen: `WS_TOKEN`, `BRIDGE_TOKEN` (verschieden!), optional `ALLOWED_ORIGINS`.
   Token erzeugen: `python -c "import secrets; print(secrets.token_urlsafe(32))"`

| Variable | Pflicht | Zweck |
|---|---|---|
| `WS_TOKEN` | ja | Token der Dashboards. Ohne Token lehnt der Server alles ab. |
| `BRIDGE_TOKEN` | empfohlen | Token der Bridge (Fallback: `WS_TOKEN`, mit Warnung) |
| `ALLOWED_ORIGINS` | empfohlen | Komma-getrennte Origins, die sich als Dashboard verbinden dürfen |
| `DEFAULT_ROOM` | nein | Raum für „Licht an“ ohne Raumangabe |
| `ROUTER_ROOMS` | nein | JSON `{"raum_id": ["alias", …]}` – IDs wie im Dashboard |
| `LLM_API_KEY`, `LLM_MODEL` | nein | LLM-Fallback (nur im `hybrid`-Modus) |
| `ALLOW_NO_AUTH=1` | nie auf Render | nur lokale Entwicklung |

## Lokale Bridge starten
```bash
python -m backend.local_bridge --print-config > bridge_config.json   # Räume/Geräte/Szenen anpassen
export RENDER_WS_URL=wss://home-core-v2.onrender.com/ws
export BRIDGE_TOKEN=...            # wie auf Render
export TAPO_EMAIL=... TAPO_PASSWORD=...   # nur bei Tapo-Geräten
export MQTT_PASSWORD=...                  # optional
python -m backend.local_bridge --config bridge_config.json          # erst mit --dry-run testen
```
Dauerbetrieb (Raspberry Pi o. ä.) als systemd-Service:
```ini
[Unit]
Description=Home Core Bridge
After=network-online.target
Wants=network-online.target

[Service]
User=homecore
WorkingDirectory=/opt/home-core
EnvironmentFile=/etc/home-core.env
ExecStart=/opt/home-core/.venv/bin/python -m backend.local_bridge --config /opt/home-core/bridge_config.json
Restart=always
RestartSec=5

[Install]
WantedBy=multi-user.target
```
