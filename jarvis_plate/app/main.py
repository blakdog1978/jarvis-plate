"""Jarvis Plate — add-on locale per Home Assistant.

Unifica il riconoscimento targhe: whitelist, storico, regole a sequenza di zone,
pannello ingress, sensori pubblicati via MQTT discovery.
"""
from __future__ import annotations

import asyncio
import base64
import json
import os
import re
import sqlite3
import threading
import time
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import httpx
from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import FileResponse, HTMLResponse, JSONResponse, Response
from i18n import render_ui

DATA_DIR = Path(os.getenv("DATA_DIR", "/data"))
DATA_DIR.mkdir(parents=True, exist_ok=True)
SNAP_DIR = DATA_DIR / "snapshots"
SNAP_DIR.mkdir(exist_ok=True)
DB_PATH = DATA_DIR / "jarvis_plate.db"
CFG_PATH = DATA_DIR / "config.json"
OPTS_PATH = DATA_DIR / "options.json"
STATIC_DIR = Path(__file__).parent / "static"

SUPERVISOR_TOKEN = os.getenv("SUPERVISOR_TOKEN", "")
HA_URL = os.getenv("HA_URL") or ("http://supervisor/core/api" if SUPERVISOR_TOKEN else "http://172.30.32.1:8123/api")
HA_TOKEN = os.getenv("HA_TOKEN") or SUPERVISOR_TOKEN
WS_URL = os.getenv("WS_URL") or (
    "ws://supervisor/core/websocket" if SUPERVISOR_TOKEN else "ws://172.30.32.1:8123/api/websocket"
)

DEFAULT_CFG: dict[str, Any] = {
    "pr_token": "",
    "region": "it",
    "country": "it",
    "plate_regex": "",
    "mmc": False,
    "score_min": 0.85,
    "cooldown_s": 90,
    "budget_daily": 80,
    "retention_days": 30,
    "notify_service": "",
    "notify_unknown": False,
    "telegram_enabled": True,
    "telegram_service": "telegram_bot.send_message",
    "telegram_chat_id": "",
    "notifications": {
        "known": True,
        "unknown": False,
        "action": True,
        "targets": [],
    },
    "auto_actions": True,
    "auto_time_start": "",
    "auto_time_end": "",
    "auto_condition_entity": "",
    "auto_condition_state": "on",
    "gate_service": "switch.turn_on",
    "gate_entity": "",
    "video_base": "",
    "frigate_mqtt": True,
    "ocr_engine": "cloud",
    "ocr_score_min": 0.6,
    "mqtt": {"host": "", "port": 1883, "user": "", "password": ""},
    "cameras": [],
    "rules": [],
}

# Formati targa comuni (stringa normalizzata: solo A-Z e 0-9).
COUNTRY_PRESETS: dict[str, dict[str, str]] = {
    "it": {"label": "Italia", "regex": "[A-Z]{2}[0-9]{3}[A-Z]{2}", "pr": "it", "example": "AB123CD"},
    "fr": {"label": "Francia", "regex": "[A-Z]{2}[0-9]{3}[A-Z]{2}", "pr": "fr", "example": "AB123CD"},
    "de": {"label": "Germania", "regex": "[A-Z]{1,3}[A-Z]{1,2}[0-9]{1,4}", "pr": "de", "example": "MAB1234"},
    "at": {"label": "Austria", "regex": "[A-Z]{1,2}[0-9]{1,4}[A-Z]{0,2}", "pr": "at", "example": "W1234AB"},
    "ch": {"label": "Svizzera", "regex": "[A-Z]{2}[0-9]{1,6}", "pr": "ch", "example": "ZH123456"},
    "es": {"label": "Spagna", "regex": "[0-9]{4}[A-Z]{3}", "pr": "es", "example": "1234ABC"},
    "gb": {"label": "Regno Unito", "regex": "[A-Z]{2}[0-9]{2}[A-Z]{3}", "pr": "gb", "example": "AB12CDE"},
    "nl": {"label": "Paesi Bassi", "regex": "[A-Z0-9]{6,7}", "pr": "nl", "example": "AB123C"},
    "be": {"label": "Belgio", "regex": "[0-9][A-Z]{3}[0-9]{3}", "pr": "be", "example": "1ABC123"},
    "pt": {"label": "Portogallo", "regex": "[A-Z]{2}[0-9]{2}[A-Z]{2}", "pr": "pt", "example": "AB12CD"},
    "pl": {"label": "Polonia", "regex": "[A-Z]{2,3}[A-Z0-9]{4,5}", "pr": "pl", "example": "WZ1234A"},
    "any": {"label": "Qualsiasi (generico)", "regex": "[A-Z0-9]{4,8}", "pr": "", "example": "ABC123"},
    "custom": {"label": "Personalizzato (regex)", "regex": "", "pr": "", "example": "AB123CD"},
}

_lock = threading.Lock()
_last: dict[str, Any] = {"plate": "", "camera": "", "score": 0, "allowed": False, "ts": ""}
_scan_locks: dict[str, float] = {}
_plate_cd: dict[str, float] = {}
_seq_hits: dict[tuple[str, int], float] = {}
_seq_cd: dict[str, float] = {}
_scan_at: dict[str, float] = {}
_last_seen: dict[str, float] = {}


# ---------------------------------------------------------------- storage
def db() -> sqlite3.Connection:
    conn = sqlite3.connect(DB_PATH, timeout=10)
    conn.row_factory = sqlite3.Row
    return conn


def init_db() -> None:
    with db() as c:
        c.executescript(
            """
            CREATE TABLE IF NOT EXISTS plates(
              id INTEGER PRIMARY KEY AUTOINCREMENT,
              plate TEXT UNIQUE NOT NULL,
              label TEXT DEFAULT '',
              owner TEXT DEFAULT '',
              allowed INTEGER DEFAULT 1,
              notes TEXT DEFAULT '',
              valid_until TEXT DEFAULT '',
              created_at TEXT DEFAULT ''
            );
            CREATE TABLE IF NOT EXISTS reads(
              id INTEGER PRIMARY KEY AUTOINCREMENT,
              ts TEXT NOT NULL,
              plate TEXT NOT NULL,
              score REAL DEFAULT 0,
              camera TEXT DEFAULT '',
              zone TEXT DEFAULT '',
              source TEXT DEFAULT 'cloud',
              allowed INTEGER DEFAULT 0,
              image TEXT DEFAULT '',
              raw TEXT DEFAULT ''
            );
            CREATE INDEX IF NOT EXISTS idx_reads_ts ON reads(ts DESC);
            CREATE INDEX IF NOT EXISTS idx_reads_plate ON reads(plate, ts DESC);
            """
        )
        cols = [r["name"] for r in c.execute("PRAGMA table_info(plates)").fetchall()]
        if "actions" not in cols:
            c.execute("ALTER TABLE plates ADD COLUMN actions TEXT DEFAULT '[]'")
        if "auto_enabled" not in cols:
            c.execute("ALTER TABLE plates ADD COLUMN auto_enabled INTEGER DEFAULT 0")
        if "notify" not in cols:
            c.execute("ALTER TABLE plates ADD COLUMN notify TEXT DEFAULT '{}'")
        if "auto_from" not in cols:
            c.execute("ALTER TABLE plates ADD COLUMN auto_from TEXT DEFAULT ''")
        if "auto_to" not in cols:
            c.execute("ALTER TABLE plates ADD COLUMN auto_to TEXT DEFAULT ''")
        if "conditions" not in cols:
            c.execute("ALTER TABLE plates ADD COLUMN conditions TEXT DEFAULT '[]'")
        rcols = [r["name"] for r in c.execute("PRAGMA table_info(reads)").fetchall()]
        if "handled" not in rcols:
            c.execute("ALTER TABLE reads ADD COLUMN handled INTEGER DEFAULT 1")


def load_cfg() -> dict[str, Any]:
    cfg = json.loads(json.dumps(DEFAULT_CFG))
    if OPTS_PATH.exists():
        try:
            opts = json.loads(OPTS_PATH.read_text())
            for k, v in opts.items():
                if k in cfg and v not in (None, ""):
                    cfg[k] = v
        except Exception:
            pass
    if CFG_PATH.exists():
        try:
            saved = json.loads(CFG_PATH.read_text())
            for k, v in saved.items():
                if isinstance(v, dict) and isinstance(cfg.get(k), dict):
                    cfg[k].update(v)
                else:
                    cfg[k] = v
        except Exception:
            pass
    _normalize_notifications(cfg)
    return cfg


def _normalize_notifications(cfg: dict[str, Any]) -> None:
    n = cfg.get("notifications") or {}
    n.setdefault("targets", [])
    for k in ("known", "unknown", "action", "noaction"):
        v = n.get(k)
        if isinstance(v, bool) or v is None:
            n[k] = {"enabled": bool(v), "targets": []}
        elif isinstance(v, dict):
            v.setdefault("enabled", True)
            v.setdefault("targets", [])
        else:
            n[k] = {"enabled": False, "targets": []}
    cfg["notifications"] = n


def save_cfg(cfg: dict[str, Any]) -> None:
    CFG_PATH.write_text(json.dumps(cfg, indent=2, ensure_ascii=False))


def now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


# ---------------------------------------------------------------- helpers
def normalize(plate: str) -> str:
    return re.sub(r"[^A-Z0-9]", "", (plate or "").upper())


def _country_key(cfg: dict[str, Any], cam: dict[str, Any] | None = None) -> str:
    key = str((cam or {}).get("country") or cfg.get("country") or cfg.get("region") or "it").strip().lower()
    return key if (key in COUNTRY_PRESETS or key == "custom") else "it"


def _plate_pattern(cfg: dict[str, Any], cam: dict[str, Any] | None = None) -> re.Pattern[str]:
    key = _country_key(cfg, cam)
    if key == "custom":
        rx = (cfg.get("plate_regex") or "").strip()
    else:
        rx = COUNTRY_PRESETS[key].get("regex") or ""
    rx = rx.strip("^$") or "[A-Z0-9]{4,8}"
    try:
        return re.compile(r"^(?:" + rx + r")$")
    except re.error:
        return re.compile(r"^[A-Z0-9]{4,8}$")


def _pr_regions(cfg: dict[str, Any], cam: dict[str, Any] | None = None) -> str:
    reg = str(cfg.get("region") or "").strip()
    if reg:
        return reg
    key = _country_key(cfg, cam)
    return COUNTRY_PRESETS.get(key, {}).get("pr") or (key if key not in ("custom", "any") else "it")


def fuzzy(a: str, b: str) -> bool:
    a, b = normalize(a), normalize(b)
    if not a or not b:
        return False
    if a == b:
        return True
    if len(a) != len(b):
        return False
    return sum(1 for x, y in zip(a, b) if x != y) <= 2


def find_plate(conn: sqlite3.Connection, plate: str) -> sqlite3.Row | None:
    p = normalize(plate)
    row = conn.execute("SELECT * FROM plates WHERE plate=?", (p,)).fetchone()
    if row:
        return row
    for cand in conn.execute("SELECT * FROM plates").fetchall():
        if fuzzy(cand["plate"], p):
            return cand
    return None


def is_valid(row: sqlite3.Row | None) -> bool:
    if not row or not row["allowed"]:
        return False
    vu = (row["valid_until"] or "").strip()
    if vu and vu < datetime.now().date().isoformat():
        return False
    return True


# ---------------------------------------------------------------- Home Assistant
def ha_headers() -> dict[str, str]:
    return {"Authorization": f"Bearer {HA_TOKEN}"}


async def ha_states(client: httpx.AsyncClient) -> list[dict[str, Any]]:
    r = await client.get(f"{HA_URL}/states", headers=ha_headers(), timeout=15)
    r.raise_for_status()
    return r.json()


async def ha_service(client: httpx.AsyncClient, service: str, data: dict[str, Any]) -> Any:
    domain, name = service.split(".", 1)
    r = await client.post(f"{HA_URL}/services/{domain}/{name}", headers=ha_headers(), json=data, timeout=15)
    r.raise_for_status()
    return r.json() if r.content else None


async def ha_snapshot(client: httpx.AsyncClient, entity: str, url: str | None = None) -> bytes:
    """Scatto targa: usa il flusso principale (go2rtc) se configurato, altrimenti la camera HA."""
    if url:
        try:
            r = await client.get(url, timeout=25)
            if r.status_code == 200 and r.content[:2] == b"\xff\xd8" and len(r.content) > 20000:
                return r.content
        except Exception:
            pass
    r = await client.get(f"{HA_URL}/camera_proxy/{entity}", headers=ha_headers(), timeout=25)
    r.raise_for_status()
    return r.content


def cam_snapshot_url(cam: dict[str, Any], cfg: dict[str, Any]) -> str | None:
    """URL immagine per la camera secondo la modalità scelta (go2rtc, HA, URL)."""
    mode = (cam.get("snapshot_mode") or "").strip()
    if not mode:
        if cam.get("snapshot_stream"):
            mode = "go2rtc"
        elif cam.get("snapshot_url"):
            mode = "url"
        else:
            mode = "ha"
    if mode == "go2rtc":
        base = (cfg.get("video_base") or "").strip().rstrip("/")
        stream = (cam.get("snapshot_stream") or "").strip()
        if base and stream:
            return f"{base}/api/frame.jpeg?src={stream}"
        return None
    if mode == "url":
        return (cam.get("snapshot_url") or "").strip() or None
    return None


_OCR_ENGINE = None
_OCR_LOCK = threading.Lock()
_PLATE7 = re.compile(r"^[A-Z]{2}[0-9]{3}[A-Z]{2}$")


def _ocr_engine():
    global _OCR_ENGINE
    with _OCR_LOCK:
        if _OCR_ENGINE is None:
            from rapidocr_onnxruntime import RapidOCR
            _OCR_ENGINE = RapidOCR()
        return _OCR_ENGINE


def _plate_candidates(txt: str, pattern: re.Pattern[str] | None = None, generic: bool = False) -> list[str]:
    s = re.sub(r"[^A-Z0-9]", "", (txt or "").upper())
    out: list[str] = []
    if not s:
        return out
    pat = pattern or _PLATE7
    if generic:
        if 4 <= len(s) <= 8 and pat.match(s):
            out.append(s)
        return out
    # prima i singoli token (evita di fondere parole adiacenti in una finta targa)
    for tok in (txt or "").split():
        w = re.sub(r"[^A-Z0-9]", "", tok.upper())
        if 4 <= len(w) <= 8 and pat.match(w) and w not in out:
            out.append(w)
    if out:
        return out
    for length in range(8, 3, -1):
        if len(s) < length:
            continue
        for i in range(0, len(s) - length + 1):
            w = s[i:i + length]
            if pat.match(w) and w not in out:
                out.append(w)
        if out:
            break
    if not out and 4 <= len(s) <= 8 and pat.match(s):
        out.append(s)
    return out


def local_read_plate(img_bytes: bytes, known: list[str], pattern: re.Pattern[str] | None = None,
                     generic: bool = False) -> dict[str, Any]:
    """OCR locale (RapidOCR) sul frame: ritorna la targa migliore e il punteggio."""
    import io
    import numpy as np
    from PIL import Image, ImageOps, ImageEnhance

    ocr = _ocr_engine()
    im = Image.open(io.BytesIO(img_bytes)).convert("RGB")
    W, H = im.size
    # regione utile: parte bassa/centrale (dove passa l'auto) per risparmiare tempo
    rx1, ry1 = int(W * 0.15), int(H * 0.25)
    region = im.crop((rx1, ry1, W, H))
    res, _ = ocr(np.array(region))
    items: list[tuple[str, float]] = []
    boxes: list[tuple[int, int, int, int]] = []
    for box, txt, sc in (res or []):
        try:
            sc = float(sc)
        except Exception:
            sc = 0.0
        for cand in _plate_candidates(txt, pattern, generic):
            items.append((cand, sc))
        if _plate_candidates(txt, pattern, generic) or len(re.sub(r"[^A-Z0-9]", "", (txt or "").upper())) >= 5:
            xs = [p[0] for p in box]
            ys = [p[1] for p in box]
            boxes.append((int(min(xs)), int(min(ys)), int(max(xs)), int(max(ys))))
    def _dist(cs):
        return min((sum(1 for a, b in zip(c, k) if a != b) for c in cs for k in known), default=9)

    # secondo passaggio solo se il primo non ha già una targa simile alla whitelist
    second = boxes[:2] if _dist([c for c, _ in items]) > 1 else []
    for x1, y1, x2, y2 in second:
        try:
            pad = 15
            c = region.crop((max(0, x1 - pad), max(0, y1 - pad),
                             min(region.width, x2 + pad), min(region.height, y2 + pad)))
            c = ImageOps.expand(c, border=15, fill=(255, 255, 255))
            c = c.resize((c.width * 4, c.height * 4), Image.LANCZOS)
            g = ImageEnhance.Contrast(ImageOps.autocontrast(ImageOps.grayscale(c))).enhance(1.6)
            r2, _ = ocr(np.array(g))
            for _b, t2, s2 in (r2 or []):
                for cand in _plate_candidates(t2, pattern, generic):
                    items.append((cand, float(s2) * 0.99))
        except Exception:
            pass
    if not items:
        return {"ok": True, "plate": "", "score": 0.0, "results": []}

    def rank(it):
        cand, sc = it
        d = min((sum(1 for a, b in zip(cand, k) if a != b) for k in known), default=9)
        return (d, -sc)

    items.sort(key=rank)
    best, sc = items[0]
    return {"ok": True, "plate": best, "score": sc,
            "results": [{"plate": p, "score": s} for p, s in items[:5]]}


# ---------------------------------------------------------------- MQTT
class Mqtt:
    def __init__(self) -> None:
        self.client = None
        self.connected = False
        self._lock = threading.Lock()

    def start(self, cfg: dict[str, Any]) -> None:
        mq = cfg.get("mqtt") or {}
        host = (mq.get("host") or "").strip()
        if not host:
            return
        try:
            import paho.mqtt.client as mqtt
        except Exception:
            return
        with self._lock:
            if self.client:
                try:
                    self.client.loop_stop()
                    self.client.disconnect()
                except Exception:
                    pass
            c = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id="jarvis_plate")
            if mq.get("user"):
                c.username_pw_set(mq.get("user"), mq.get("password") or "")
            c.on_connect = self._on_connect
            c.on_message = self._on_message
            self.client = c
            try:
                c.connect_async(host, int(mq.get("port") or 1883), 30)
                c.loop_start()
            except Exception:
                self.client = None

    def _on_connect(self, c, userdata, flags, rc, properties=None) -> None:
        self.connected = True
        self._discovery(c)
        c.subscribe("jarvis_plate/scan/#")
        c.subscribe("jarvis_plate/auto/set")
        c.subscribe("jarvis_plate/auto/+/set")
        c.subscribe("frigate/events")
        self.publish_auto_states()
        try:
            conn = db()
            for r in conn.execute("SELECT plate, label, auto_enabled FROM plates").fetchall():
                self.publish_plate_switch(r["plate"], bool(r["auto_enabled"]), r["label"] or "")
            conn.close()
        except Exception:
            pass

    def _on_message(self, c, userdata, msg) -> None:
        try:
            if msg.topic.startswith("jarvis_plate/scan/"):
                cam = msg.topic.split("/")[-1]
                asyncio.run_coroutine_threadsafe(scan_camera(cam, trigger="mqtt"), LOOP)
                return
            if msg.topic == "frigate/events":
                try:
                    if not load_cfg().get("frigate_mqtt", True):
                        return
                    self._frigate_event(json.loads(msg.payload.decode()))
                except Exception:
                    pass
                return
            payload = msg.payload.decode().strip().upper()
            on = payload in ("ON", "1", "TRUE", "SI", "SÌ")
            if msg.topic == "jarvis_plate/auto/set":
                cfg = load_cfg()
                cfg["auto_actions"] = on
                save_cfg(cfg)
                self.publish("jarvis_plate/auto/state", "ON" if on else "OFF")
                return
            if msg.topic.startswith("jarvis_plate/auto/") and msg.topic.endswith("/set"):
                plate = normalize(msg.topic.split("/")[2])
                conn = db()
                conn.execute("UPDATE plates SET auto_enabled=? WHERE plate=?", (1 if on else 0, plate))
                conn.commit()
                conn.close()
                self.publish(f"jarvis_plate/auto/{plate}/state", "ON" if on else "OFF")
        except Exception:
            pass

    def _frigate_event(self, ev: dict[str, Any]) -> None:
        """Trigger reale: evento 'new' di Frigate su una camera configurata."""
        try:
            if ev.get("type") not in ("new", "update"):
                return
            after = ev.get("after") or {}
            camera = after.get("camera") or ""
            label = (after.get("label") or "").lower()
            if label not in ("car", "truck", "bus", "motorcycle"):
                return
            zones = set(after.get("entered_zones") or []) | set(after.get("current_zones") or [])
            cfg = load_cfg()
            cam = next((c for c in cfg.get("cameras", [])
                        if c.get("name") == camera or c.get("entity_id") == f"camera.{camera}"), None)
            if not cam or cam.get("enabled") is False:
                return
            need = cam.get("trigger_zones") or []
            if need and not (set(need) & zones):
                return
            if not cam_ready(cam):
                return
            now = time.time()
            cam_name = cam.get("name") or camera
            if now - _last_seen.get(cam_name, 0) < 120:
                return
            _last_seen[cam_name] = now
            asyncio.run_coroutine_threadsafe(scan_triggered(cam.get("name") or camera, trigger="frigate"), LOOP)
        except Exception:
            pass

    def publish_auto_states(self) -> None:
        cfg = load_cfg()
        self.publish("jarvis_plate/auto/state", "ON" if cfg.get("auto_actions", True) else "OFF")
        try:
            conn = db()
            rows = conn.execute("SELECT plate, auto_enabled FROM plates").fetchall()
            conn.close()
            for r in rows:
                topic = f"jarvis_plate/auto/{r['plate']}/state"
                self.publish(topic, "ON" if r["auto_enabled"] else "OFF")
        except Exception:
            pass

    def publish_plate_switch(self, plate: str, enabled: bool, label: str = "") -> None:
        if not (self.client and self.connected):
            return
        cfg = {"name": f"Auto {label or plate}", "object_id": f"jarvis_plate_auto_{plate.lower()}",
               "unique_id": f"jarvis_plate_auto_{plate.lower()}",
               "command_topic": f"jarvis_plate/auto/{plate}/set",
               "state_topic": f"jarvis_plate/auto/{plate}/state",
               "payload_on": "ON", "payload_off": "OFF",
               "icon": "mdi:car-key",
               "device": {"identifiers": ["jarvis_plate"], "name": "Jarvis Plate",
                          "manufacturer": "Jarvis", "model": "LPR"}}
        self.client.publish(f"homeassistant/switch/jarvis_plate/auto_{plate.lower()}/config",
                            json.dumps(cfg), retain=True)
        self.publish(f"jarvis_plate/auto/{plate}/state", "ON" if enabled else "OFF")

    def _discovery(self, c) -> None:
        dev = {"identifiers": ["jarvis_plate"], "name": "Jarvis Plate", "manufacturer": "Jarvis", "model": "LPR"}
        base = "homeassistant"
        ents = {
            "sensor/jarvis_plate/last": {
                "name": "Last plate",
                "object_id": "jarvis_plate_last",
                "unique_id": "sensor_jarvis_plate_last",
                "state_topic": "jarvis_plate/last",
                "json_attributes_topic": "jarvis_plate/last_attr",
                "icon": "mdi:car",
            },
            "sensor/jarvis_plate/known": {
                "name": "Last known plate",
                "object_id": "jarvis_plate_last_known",
                "unique_id": "sensor_jarvis_plate_known",
                "state_topic": "jarvis_plate/known",
                "icon": "mdi:car-connected",
            },
            "sensor/jarvis_plate/calls": {
                "name": "Calls left",
                "object_id": "jarvis_plate_calls_left",
                "unique_id": "sensor_jarvis_plate_calls",
                "state_topic": "jarvis_plate/calls",
                "icon": "mdi:counter",
                "state_class": "measurement",
            },
            "sensor/jarvis_plate/unknown_today": {
                "name": "Unknown today",
                "object_id": "jarvis_plate_unknown_today",
                "unique_id": "sensor_jarvis_plate_unknown_today",
                "state_topic": "jarvis_plate/unknown_today",
                "icon": "mdi:car-alert",
                "state_class": "total",
            },
            "binary_sensor/jarvis_plate/authorized": {
                "name": "Authorized vehicle",
                "object_id": "jarvis_plate_authorized",
                "unique_id": "binary_sensor_jarvis_plate_authorized",
                "state_topic": "jarvis_plate/authorized",
                "payload_on": "ON",
                "payload_off": "OFF",
                "expire_after": 120,
                "icon": "mdi:gate",
            },
            "switch/jarvis_plate/auto": {
                "name": "Auto apertura targhe",
                "object_id": "jarvis_plate_auto_open",
                "unique_id": "jarvis_plate_auto_open_v2",
                "command_topic": "jarvis_plate/auto/set",
                "state_topic": "jarvis_plate/auto/state",
                "payload_on": "ON",
                "payload_off": "OFF",
                "icon": "mdi:gate-open",
            },
        }
        for k, v in ents.items():
            v["device"] = dev
            c.publish(f"{base}/{k}/config", json.dumps(v), retain=True)

    def publish(self, topic: str, payload: str, retain: bool = True) -> None:
        if self.client and self.connected:
            try:
                self.client.publish(topic, payload, retain=retain)
            except Exception:
                pass


MQTT = Mqtt()


# ---------------------------------------------------------------- pipeline
async def record_read(
    client: httpx.AsyncClient,
    cfg: dict[str, Any],
    plate: str,
    score: float,
    camera: str,
    source: str,
    image_bytes: bytes | None,
    raw: dict[str, Any] | None = None,
) -> dict[str, Any]:
    global _last
    plate = normalize(plate)
    conn = db()
    row = find_plate(conn, plate)
    allowed = is_valid(row)
    cam = next((c for c in cfg.get("cameras", []) if c.get("name") == camera), {})
    zone = cam.get("zone", "")
    ts = now_iso()

    img_name = ""
    if image_bytes:
        img_name = f"{datetime.now().strftime('%Y%m%d-%H%M%S')}_{plate or 'scan'}_{camera}.jpg"
        try:
            (SNAP_DIR / img_name).write_bytes(image_bytes)
        except Exception:
            img_name = ""

    cur = conn.execute(
        "INSERT INTO reads(ts,plate,score,camera,zone,source,allowed,image,raw,handled) VALUES(?,?,?,?,?,?,?,?,?,?)",
        (ts, plate, score, camera, zone, source, int(allowed), img_name,
         json.dumps(raw or {}, ensure_ascii=False), 1 if allowed else 0),
    )
    read_id = cur.lastrowid
    conn.commit()
    conn.close()

    _last = {"plate": plate, "camera": camera, "score": score, "allowed": allowed, "ts": ts}
    label = (row["label"] if row else "") or ""
    MQTT.publish("jarvis_plate/last", plate)
    MQTT.publish(
        "jarvis_plate/last_attr",
        json.dumps({"score": score, "camera": camera, "source": source, "allowed": allowed,
                    "label": label, "zone": zone, "read_id": read_id}, ensure_ascii=False),
    )
    if allowed:
        MQTT.publish("jarvis_plate/known", plate)
        MQTT.publish("jarvis_plate/authorized", "ON")
        threading.Timer(60.0, lambda: MQTT.publish("jarvis_plate/authorized", "OFF")).start()
        fired = ""
        paused = False
        if row and auto_allowed(cfg, row):
            fired = await run_plate_actions(client, cfg, row, plate, camera)
        elif row and cfg.get("auto_actions", True) and not bool(row["auto_enabled"]):
            paused = True
        extra = ""
        if fired:
            extra = f"\n🚪 Apertura automatica eseguita ({fired} azioni)"
        elif paused:
            extra = "\n⏸️ Apertura automatica non eseguita (disattivata per questa targa)"
        else:
            extra = "\n⏸️ Apertura automatica non eseguita"
        text = (f"🚗 Targa riconosciuta: {plate}\n{label or 'veicolo conosciuto'}\n"
                f"camera: {camera} · score {score:.2f}{extra}")
        kind = notify_kind(cfg, row, "action" if fired else "noaction")
        if kind:
            await notify_event(client, cfg, kind, text, row)

    await publish_counters(client)

    evt = {"plate": plate, "score": score, "camera": camera, "zone": zone, "allowed": allowed,
           "label": label, "read_id": read_id, "ts": ts, "source": source}
    if not allowed and not _is_ignored(cfg, plate):
        await notify_event(client, cfg, "unknown",
                           f"❓ Targa non conosciuta: {plate}\ncamera: {camera} · score {score:.2f}\nApri il pannello → Da confermare")
    if not allowed and cfg.get("notify_unknown") and not _is_ignored(cfg, plate):
        try:
            await ha_service(client, "persistent_notification.create", {
                "title": "Targa non conosciuta",
                "message": f"{plate} — camera {camera} (score {score:.2f})",
                "notification_id": f"jarvis_plate_{read_id}",
            })
        except Exception:
            pass
    await evaluate_rules(client, cfg, evt)
    return evt


def _is_ignored(cfg: dict[str, Any], plate: str) -> bool:
    return any(fuzzy(plate, x) for x in (cfg.get("ignore_plates") or []))


def cam_ready(cam: dict[str, Any]) -> bool:
    """Verifica le condizioni della camera (tutte devono essere vere)."""
    conds: list[dict[str, Any]] = []
    if isinstance(cam.get("conditions"), list):
        conds = [c for c in cam["conditions"]
                 if isinstance(c, dict) and (c.get("entity_id") or "").strip()]
    req = cam.get("require_state") or {}
    if (req.get("entity_id") or "").strip():
        conds.append({"entity_id": req.get("entity_id"), "state": req.get("state", "off")})
    if not conds:
        return True
    for c in conds:
        ent = (c.get("entity_id") or "").strip()
        want = str(c.get("state", "off"))
        try:
            r = httpx.get(f"{HA_URL}/states/{ent}", headers=ha_headers(), timeout=5)
            if r.status_code == 200 and r.json().get("state") != want:
                return False
        except Exception:
            pass
    return True


async def publish_counters(client: httpx.AsyncClient) -> None:
    try:
        conn = db()
        today = datetime.now().strftime("%Y-%m-%d")
        unknown = conn.execute(
            "SELECT COUNT(*) c FROM reads WHERE allowed=0 AND substr(ts,1,10)=?", (today,)
        ).fetchone()["c"]
        conn.close()
        MQTT.publish("jarvis_plate/unknown_today", str(unknown))
    except Exception:
        pass


async def evaluate_rules(client: httpx.AsyncClient, cfg: dict[str, Any], evt: dict[str, Any]) -> None:
    conn = db()
    for rule in cfg.get("rules", []):
        if not rule.get("enabled", True):
            continue
        steps = rule.get("steps") or []
        if len(steps) < 1:
            continue
        if steps[-1].get("camera") and steps[-1]["camera"] != evt["camera"]:
            continue
        if rule.get("authorized_only") and not evt["allowed"]:
            continue
        window = int(rule.get("window_s") or 300)
        since = (datetime.now(timezone.utc) - timedelta(seconds=window)).isoformat(timespec="seconds")
        rows = conn.execute(
            "SELECT camera,zone,ts FROM reads WHERE plate=? AND ts>=? ORDER BY ts ASC",
            (evt["plate"], since),
        ).fetchall()
        seq = [{"camera": r["camera"], "zone": r["zone"]} for r in rows]
        if _match_sequence(seq, steps):
            last_fire = rule.get("_last_fire", 0)
            cooldown = int(rule.get("cooldown_s") or 120)
            if time.time() - last_fire < cooldown:
                continue
            rule["_last_fire"] = time.time()
            await run_action(client, cfg, rule, evt)
    conn.close()


def _match_sequence(seq: list[dict[str, Any]], steps: list[dict[str, Any]]) -> bool:
    i = 0
    for item in seq:
        if i >= len(steps):
            break
        s = steps[i]
        if s.get("camera") and s["camera"] != item["camera"]:
            continue
        if s.get("zone") and s["zone"] != item["zone"]:
            continue
        i += 1
    return i >= len(steps)


async def run_action(client: httpx.AsyncClient, cfg: dict[str, Any], rule: dict[str, Any], evt: dict[str, Any]) -> None:
    act = rule.get("action") or {}
    kind = act.get("type", "notify")
    if kind == "open_gate":
        svc = cfg.get("gate_service") or "switch.turn_on"
        ent = cfg.get("gate_entity") or ""
        if ent:
            try:
                await ha_service(client, svc, {"entity_id": ent})
            except Exception:
                pass
        if act.get("notify", True):
            await _notify(client, cfg, f"Cancello aperto per {evt['plate']} ({rule.get('name','regola')})")
    elif kind == "script":
        script = act.get("script") or ""
        if script:
            try:
                await ha_service(client, "script.turn_on", {"entity_id": script})
            except Exception:
                pass
    else:
        await _notify(client, cfg, act.get("message") or f"Targa {evt['plate']} su {evt['camera']}")


async def _notify(client: httpx.AsyncClient, cfg: dict[str, Any], message: str) -> None:
    """Invio diretto ai target della scheda Notifiche (usato dalle regole)."""
    n = cfg.get("notifications") or {}
    for t in (n.get("targets") or []):
        if t.get("enabled") is False:
            continue
        svc = (t.get("service") or "").strip()
        if not svc or "." not in svc:
            continue
        data = dict(t.get("data") or {})
        data.setdefault("message", message)
        if svc.startswith("telegram_bot."):
            if "target" in data and "chat_id" not in data:
                tgt = data.pop("target")
                if isinstance(tgt, (list, tuple)):
                    tgt = tgt[0] if tgt else ""
                data["chat_id"] = str(tgt)
            data.setdefault("parse_mode", "plain_text")
        if "title" not in data and svc.startswith("notify."):
            data["title"] = "Jarvis Plate"
        try:
            await ha_service(client, svc, data)
        except Exception:
            pass


async def send_telegram(client: httpx.AsyncClient, cfg: dict[str, Any], plate: str,
                        label: str, camera: str, score: float) -> None:
    chat = str(cfg.get("telegram_chat_id") or "").strip()
    if not chat:
        return
    svc = cfg.get("telegram_service") or "telegram_bot.send_message"
    text = f"🚗 Targa riconosciuta: {plate}\n{label or 'veicolo conosciuto'}\ncamera: {camera} · score {score:.2f}"
    try:
        await ha_service(client, svc, {"message": text, "target": [chat]})
        return
    except Exception:
        pass
    try:
        await ha_service(client, svc, {"message": text, "chat_id": chat})
    except Exception:
        pass


async def run_plate_actions(client: httpx.AsyncClient, cfg: dict[str, Any], row: sqlite3.Row,
                            plate: str, camera: str) -> int:
    """Esegue le azioni configurate per una singola targa (es. cancello + garage)."""
    cd = int(cfg.get("cooldown_s") or 90)
    if time.time() - _plate_cd.get(plate, 0) < cd:
        return 0
    try:
        raw = row["actions"] if "actions" in row.keys() else "[]"
        actions = json.loads(raw or "[]")
    except Exception:
        actions = []
    fired = 0
    names: list[str] = []
    for act in actions:
        svc = (act.get("service") or "").strip()
        if not svc or "." not in svc:
            continue
        data = dict(act.get("data") or {})
        ent = act.get("entity_id")
        if ent:
            data.setdefault("entity_id", ent)
        try:
            await ha_service(client, svc, data)
            fired += 1
            names.append(f"{svc} {ent or ''}".strip())
            await asyncio.sleep(0.4)
        except Exception:
            pass
    if fired:
        _plate_cd[plate] = time.time()
        try:
            await ha_service(client, "persistent_notification.create", {
                "title": "Jarvis Plate",
                "message": f"{plate} ({camera}): eseguite {fired} azioni → {', '.join(names)}",
                "notification_id": f"jarvis_plate_actions_{plate}",
            })
        except Exception:
            pass
    return fired


def _in_window(start: str, end: str) -> bool:
    """Finestra temporale: 'HH:MM' (giornaliera) oppure 'YYYY-MM-DDTHH:MM' (data+ora)."""
    start = (start or "").strip()
    end = (end or "").strip()
    if not start or not end:
        return True
    now = datetime.now()
    if len(start) >= 16 or len(end) >= 16:
        def parse(v: str, is_end: bool) -> datetime:
            v = v.strip()
            if len(v) == 10:
                v = v + ("T23:59" if is_end else "T00:00")
            return datetime.fromisoformat(v)
        try:
            s = parse(start, False)
            e = parse(end, True)
            return s <= now <= e
        except Exception:
            return True
    nowhm = now.strftime("%H:%M")
    if start <= end:
        return start <= nowhm <= end
    return nowhm >= start or nowhm <= end


def auto_allowed(cfg: dict[str, Any], row: sqlite3.Row) -> bool:
    """Apertura automatica: master + per-targa + finestra oraria + condizione HA."""
    if not cfg.get("auto_actions", True):
        return False
    try:
        if "auto_enabled" in row.keys() and not row["auto_enabled"]:
            return False
    except Exception:
        pass
    try:
        pfrom = (row["auto_from"] if "auto_from" in row.keys() else "") or ""
        pto = (row["auto_to"] if "auto_to" in row.keys() else "") or ""
    except Exception:
        pfrom = pto = ""
    if pfrom or pto:
        # finestra specifica della targa (ha priorità su quella globale)
        if not _in_window(pfrom, pto):
            return False
    elif not _in_window(cfg.get("auto_time_start") or "", cfg.get("auto_time_end") or ""):
        return False
    # condizioni: se la targa ne ha di proprie valgono quelle, altrimenti la globale
    conds: list[dict[str, Any]] = []
    try:
        raw = row["conditions"] if "conditions" in row.keys() else "[]"
        v = json.loads(raw or "[]")
        if isinstance(v, list):
            conds = [c for c in v if isinstance(c, dict) and (c.get("entity_id") or "").strip()]
    except Exception:
        conds = []
    if not conds:
        ent = (cfg.get("auto_condition_entity") or "").strip()
        if ent:
            conds = [{"entity_id": ent, "state": cfg.get("auto_condition_state") or "on"}]
    for c in conds:
        ent = (c.get("entity_id") or "").strip()
        want = str(c.get("state") or "on").strip()
        try:
            r = httpx.get(f"{HA_URL}/states/{ent}", headers=ha_headers(), timeout=5)
            if r.status_code == 200 and r.json().get("state") != want:
                return False
        except Exception:
            pass
    return True


def parse_plate_notify(row: sqlite3.Row | None) -> dict[str, Any] | None:
    if not row:
        return None
    try:
        if "notify" not in row.keys():
            return None
        v = json.loads(row["notify"] or "{}")
        return v if isinstance(v, dict) and v else None
    except Exception:
        return None


def notify_enabled(cfg: dict[str, Any], row: sqlite3.Row | None, kind: str) -> bool:
    """True se l'evento di notifica 'kind' è attivo (override targa o globale)."""
    n = cfg.get("notifications") or {}
    pn = parse_plate_notify(row)
    if pn is not None and pn.get("enabled", True):
        return bool((pn.get("events") or {}).get(kind))
    ev = n.get(kind) or {}
    if isinstance(ev, bool):
        return ev
    return bool(ev.get("enabled"))


def notify_kind(cfg: dict[str, Any], row: sqlite3.Row | None, outcome: str) -> str | None:
    """Tipo di notifica da inviare per una targa conosciuta.

    Con override per targa valgono SOLO 'action' (apertura eseguita) e 'noaction'
    (apertura non eseguita). Senza override: l'esito se attivo globalmente,
    altrimenti ripiega sull'avviso generico 'known'.
    """
    pn = parse_plate_notify(row)
    if pn is not None and pn.get("enabled", True):
        evs = pn.get("events") or {}
        return outcome if evs.get(outcome) else None
    n = cfg.get("notifications") or {}
    ev = n.get(outcome) or {}
    if isinstance(ev, bool):
        ev = {"enabled": ev}
    if ev.get("enabled"):
        return outcome
    ev = n.get("known") or {}
    if isinstance(ev, bool):
        ev = {"enabled": ev}
    return "known" if ev.get("enabled") else None


async def notify_event(client: httpx.AsyncClient, cfg: dict[str, Any], kind: str, text: str,
                       row: sqlite3.Row | None = None) -> None:
    """Notifica: se la targa ha una sua configurazione la usa, altrimenti quella globale."""
    n = cfg.get("notifications") or {}
    targets = n.get("targets") or []
    chosen: list[int] = []
    pn = parse_plate_notify(row)
    if pn is not None and pn.get("enabled", True):
        evs = pn.get("events") or {}
        if not evs.get(kind):
            return
        chosen = pn.get("targets") or []
    else:
        ev = n.get(kind) or {}
        if isinstance(ev, bool):
            ev = {"enabled": ev, "targets": []}
        if not ev.get("enabled"):
            return
        chosen = ev.get("targets") or []
    if chosen:
        targets = [t for i, t in enumerate(targets) if i in chosen]
    for t in targets:
        if t.get("enabled") is False:
            continue
        svc = (t.get("service") or "").strip()
        if not svc or "." not in svc:
            continue
        data = dict(t.get("data") or {})
        data.setdefault("message", text)
        # Compatibilità Telegram (HA 2026.12: chat_id, non target; evita parse_mode markdown)
        if svc.startswith("telegram_bot."):
            if "target" in data and "chat_id" not in data:
                tgt = data.pop("target")
                if isinstance(tgt, (list, tuple)):
                    tgt = tgt[0] if tgt else ""
                data["chat_id"] = str(tgt)
            data.setdefault("parse_mode", "plain_text")
        if "title" not in data and svc.startswith("notify."):
            data["title"] = "Jarvis Plate"
        try:
            await ha_service(client, svc, data)
        except Exception:
            pass


# ---------------------------------------------------------------- scanning
def _budget_left(cfg: dict[str, Any]) -> bool:
    try:
        conn = db()
        today = datetime.now().strftime("%Y-%m-%d")
        used = conn.execute(
            "SELECT COUNT(*) c FROM reads WHERE source='cloud' AND substr(ts,1,10)=?", (today,)
        ).fetchone()["c"]
        conn.close()
        return used < int(cfg.get("budget_daily") or 80)
    except Exception:
        return True


async def scan_camera(camera: str, trigger: str = "panel") -> dict[str, Any]:
    print(f"[jarvis_plate] scan camera={camera} trigger={trigger}", flush=True)
    if trigger not in ("panel", "retry") and time.time() - _scan_at.get(camera, 0) < 15:
        return {"ok": False, "error": "cooldown"}
    _scan_at[camera] = time.time()
    cfg = load_cfg()
    cam = next((c for c in cfg.get("cameras", []) if c.get("name") == camera), None)
    if not cam:
        return {"ok": False, "error": f"camera '{camera}' non configurata"}
    engine = str(cfg.get("ocr_engine") or "cloud").strip().lower()
    ckey = _country_key(cfg, cam)
    pattern = _plate_pattern(cfg, cam)
    generic = ckey == "any"
    token = (cfg.get("pr_token") or "").strip()
    if engine != "local" and not token:
        return {"ok": False, "error": "token Plate Recognizer non configurato"}
    if engine != "local" and not _budget_left(cfg):
        return {"ok": False, "error": "budget giornaliero chiamate raggiunto"}
    if trigger != "retry" and time.time() - _scan_locks.get(camera, 0) < 3:
        return {"ok": False, "error": "scansione già in corso"}
    _scan_locks[camera] = time.time()

    async with httpx.AsyncClient() as client:
        try:
            img = await ha_snapshot(client, cam["entity_id"], cam_snapshot_url(cam, cfg))
        except Exception as e:
            return {"ok": False, "error": f"snapshot fallito: {e}"}

        if engine in ("local", "hybrid"):
            known: list[str] = []
            try:
                _c = db()
                known = [r["plate"] for r in _c.execute("SELECT plate FROM plates").fetchall()]
                _c.close()
            except Exception:
                pass
            try:
                lr = await asyncio.to_thread(local_read_plate, img, known, pattern, generic)
            except Exception as e:
                lr = {"ok": False, "error": str(e)}
            print(f"[jarvis_plate] local ocr {lr}", flush=True)
            lp = str(lr.get("plate") or "")
            ls = float(lr.get("score") or 0)
            lsmin = float(cfg.get("ocr_score_min") or 0.6)
            if lp and ls >= lsmin:
                evt = await record_read(client, cfg, lp, ls, camera, "local", img,
                                        {"engine": "rapidocr", "candidates": lr.get("results")})
                return {"ok": True, **evt, "trigger": trigger}
            if engine == "local":
                return {"ok": True, "plate": lp, "score": ls, "low_confidence": True, "camera": camera}

        data = {"regions": _pr_regions(cfg, cam)}
        if cfg.get("mmc"):
            data["mmc"] = "true"
        try:
            r = await client.post(
                "https://api.platerecognizer.com/v1/plate-reader/",
                headers={"Authorization": f"Token {token}"},
                files={"upload": ("snapshot.jpg", img, "image/jpeg")},
                data=data,
                timeout=40,
            )
            if r.status_code >= 400:
                return {"ok": False, "error": f"API {r.status_code}: {r.text[:200]}"}
            payload = r.json()
        except Exception as e:
            return {"ok": False, "error": f"errore rete: {e}"}

        results = payload.get("results") or []
        calls_left = None
        try:
            calls_left = int(payload.get("usage", {}).get("calls"))
        except Exception:
            pass
        if not results:
            return {"ok": True, "plate": "", "results": [], "camera": camera}
        best = max(results, key=lambda x: x.get("score", 0))
        plate = normalize(best.get("plate", ""))
        score = float(best.get("score", 0))
        if score < float(cfg.get("score_min") or 0.85):
            return {"ok": True, "plate": plate, "score": score, "low_confidence": True, "camera": camera}
        evt = await record_read(client, cfg, plate, score, camera, "cloud", img, best)
        if calls_left is None:
            try:
                calls_left = await _calls_left(client, token)
            except Exception:
                pass
        if calls_left is not None:
            MQTT.publish("jarvis_plate/calls", str(calls_left))
        return {"ok": True, **evt, "calls_left": calls_left, "trigger": trigger}


async def scan_triggered(cam: str, trigger: str) -> None:
    """Scan su evento: registra l'esito e riprova una volta se la targa non è leggibile."""
    res = await scan_camera(cam, trigger=trigger)
    print(f"[jarvis_plate] result camera={cam} trigger={trigger} {res}", flush=True)
    if res.get("ok") and (not res.get("plate") or res.get("low_confidence")) and trigger in ("zone", "frigate"):
        await asyncio.sleep(1.2)
        res2 = await scan_camera(cam, trigger="retry")
        print(f"[jarvis_plate] retry camera={cam} {res2}", flush=True)


async def _calls_left(client: httpx.AsyncClient, token: str) -> int | None:
    try:
        r = await client.get(
            "https://api.platerecognizer.com/v1/statistics/",
            headers={"Authorization": f"Token {token}"},
            timeout=15,
        )
        d = r.json()
        usage = d.get("usage") or {}
        if isinstance(usage, dict) and usage.get("calls") is not None:
            return int(usage["calls"])
        if d.get("total_calls") is not None:
            return int(d["total_calls"])
        return None
    except Exception:
        return None


# ---------------------------------------------------------------- HA events
LOOP: asyncio.AbstractEventLoop


async def ws_listener() -> None:
    import websockets

    while True:
        try:
            async with websockets.connect(WS_URL, max_size=8 * 1024 * 1024) as ws:
                hello = json.loads(await ws.recv())
                if hello.get("type") == "auth_required":
                    await ws.send(json.dumps({"type": "auth", "access_token": HA_TOKEN}))
                    auth = json.loads(await ws.recv())
                    if auth.get("type") != "auth_ok":
                        await asyncio.sleep(30)
                        continue
                await ws.send(json.dumps({"id": 1, "type": "subscribe_events", "event_type": "state_changed"}))
                async for raw in ws:
                    msg = json.loads(raw)
                    if msg.get("type") != "event":
                        continue
                    ev = msg["event"].get("data", {})
                    await handle_state_change(ev)
        except Exception:
            await asyncio.sleep(15)


async def handle_state_change(ev: dict[str, Any]) -> None:
    cfg = load_cfg()
    ent = ev.get("entity_id", "")
    new = ev.get("new_state") or {}
    old = ev.get("old_state") or {}
    state = str(new.get("state", ""))
    if state in ("", "unknown", "unavailable") or state == old.get("state"):
        return
    # Sequenze di zone: es. cancello_arrivo -> controllo_targa -> scansiona
    if state == "on":
        for cam in cfg.get("cameras", []):
            if cam.get("enabled") is False:
                continue
            seq = cam.get("scan_sequence") or []
            if not seq or ent not in seq:
                continue
            idx = seq.index(ent)
            now = time.time()
            _seq_hits[(cam["name"], idx)] = now
            window = float(cam.get("seq_window_s") or 30)
            ok = True
            if cam.get("seq_strict"):
                for j in range(idx):
                    t = _seq_hits.get((cam["name"], j), 0)
                    if not t or now - t > window:
                        ok = False
                        break
            if ok and idx == len(seq) - 1:
                # un solo scan per passaggio: si riarma dopo almeno 120 s senza auto in zona
                first = now - _last_seen.get(cam["name"], 0) >= 120
                _last_seen[cam["name"]] = now
                if not first:
                    continue
                if not cam_ready(cam):
                    continue
                asyncio.create_task(scan_triggered(cam["name"], "zone"))
            break
    for cam in cfg.get("cameras", []):
        if cam.get("plate_sensor") and cam["plate_sensor"] == ent:
            plate = normalize(state)
            if not plate:
                continue
            score = 1.0
            try:
                score = float(new.get("attributes", {}).get("confidence") or 1.0)
            except Exception:
                pass
            if score < 0.01:
                score = 1.0
            async with httpx.AsyncClient() as client:
                await record_read(client, cfg, plate, score, cam["name"], "local", None, {"entity_id": ent})


# ---------------------------------------------------------------- retention
async def retention_loop() -> None:
    while True:
        try:
            cfg = load_cfg()
            days = int(cfg.get("retention_days") or 30)
            cutoff = (datetime.now(timezone.utc) - timedelta(days=days)).isoformat(timespec="seconds")
            conn = db()
            conn.execute("DELETE FROM reads WHERE ts < ?", (cutoff,))
            conn.commit()
            conn.close()
            for f in SNAP_DIR.glob("*.jpg"):
                if f.stat().st_mtime < time.time() - days * 86400:
                    f.unlink(missing_ok=True)
        except Exception:
            pass
        await asyncio.sleep(6 * 3600)


@asynccontextmanager
async def lifespan(app: FastAPI):
    global LOOP
    LOOP = asyncio.get_running_loop()
    init_db()
    cfg = load_cfg()
    MQTT.start(cfg)
    asyncio.create_task(ws_listener())
    asyncio.create_task(retention_loop())
    yield


app = FastAPI(title="Jarvis Plate", lifespan=lifespan)


@app.get("/", response_class=HTMLResponse)
async def index(lang: str = "it") -> HTMLResponse:
    return HTMLResponse(render_ui(lang))


def _safe_cfg(cfg: dict[str, Any]) -> dict[str, Any]:
    out = dict(cfg)
    if out.get("pr_token"):
        out["pr_token_set"] = True
        out["pr_token"] = "••••" + out["pr_token"][-4:]
    return out


@app.get("/api/config")
async def get_config() -> JSONResponse:
    return JSONResponse(_safe_cfg(load_cfg()))


@app.get("/api/countries")
async def countries() -> JSONResponse:
    return JSONResponse(COUNTRY_PRESETS)


@app.post("/api/config")
async def set_config(request: Request) -> JSONResponse:
    body = await request.json()
    cfg = load_cfg()
    for k, v in body.items():
        if k in ("mqtt", "notifications") and isinstance(v, dict):
            cfg.setdefault(k, {}).update(v)
        elif k in ("pr_token", "pr_token_set"):
            if k == "pr_token" and v and not str(v).startswith("••••"):
                cfg["pr_token"] = str(v).strip()
        elif k in DEFAULT_CFG:
            cfg[k] = v
    save_cfg(cfg)
    MQTT.start(cfg)
    return JSONResponse({"ok": True})


@app.get("/api/plates")
async def list_plates() -> JSONResponse:
    conn = db()
    rows = [dict(r) for r in conn.execute("SELECT * FROM plates ORDER BY plate").fetchall()]
    conn.close()
    return JSONResponse(rows)


@app.post("/api/plates")
async def upsert_plate(request: Request) -> JSONResponse:
    b = await request.json()
    plate = normalize(b.get("plate", ""))
    if not plate:
        raise HTTPException(400, "targa vuota")
    conn = db()
    existing = conn.execute("SELECT * FROM plates WHERE plate=?", (plate,)).fetchone()
    raw_actions = b["actions"] if "actions" in b else (existing["actions"] if existing else [])
    if isinstance(raw_actions, str):
        try:
            raw_actions = json.loads(raw_actions)
        except Exception:
            raw_actions = []
    if not isinstance(raw_actions, list):
        raw_actions = []
    actions = json.dumps(raw_actions, ensure_ascii=False)
    if b.get("auto_enabled") is None:
        auto = int(existing["auto_enabled"]) if existing else 0
    else:
        auto = int(bool(b.get("auto_enabled")))
    notify_raw = b["notify"] if "notify" in b else (existing["notify"] if existing else {})
    if isinstance(notify_raw, str):
        try:
            notify_raw = json.loads(notify_raw)
        except Exception:
            notify_raw = {}
    if not isinstance(notify_raw, dict):
        notify_raw = {}
    notify_json = json.dumps(notify_raw, ensure_ascii=False)
    afrom = b["auto_from"] if "auto_from" in b else (existing["auto_from"] if existing else "")
    ato = b["auto_to"] if "auto_to" in b else (existing["auto_to"] if existing else "")
    cond_raw = b["conditions"] if "conditions" in b else (existing["conditions"] if existing else "[]")
    if isinstance(cond_raw, str):
        try:
            cond_raw = json.loads(cond_raw or "[]")
        except Exception:
            cond_raw = []
    if not isinstance(cond_raw, list):
        cond_raw = []
    cond_raw = [{"entity_id": str(c.get("entity_id") or "").strip(),
                 "state": str(c.get("state") or "on").strip()}
                for c in cond_raw if isinstance(c, dict) and str(c.get("entity_id") or "").strip()]
    cond_json = json.dumps(cond_raw, ensure_ascii=False)
    conn.execute(
        """INSERT INTO plates(plate,label,owner,allowed,notes,valid_until,created_at,actions,auto_enabled,notify,auto_from,auto_to,conditions)
           VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)
           ON CONFLICT(plate) DO UPDATE SET label=excluded.label,owner=excluded.owner,
             allowed=excluded.allowed,notes=excluded.notes,valid_until=excluded.valid_until,
             actions=excluded.actions,auto_enabled=excluded.auto_enabled,notify=excluded.notify,
             auto_from=excluded.auto_from,auto_to=excluded.auto_to,conditions=excluded.conditions""",
        (plate, b.get("label", ""), b.get("owner", ""), int(b.get("allowed", True)),
         b.get("notes", ""), b.get("valid_until", ""), now_iso(), actions, auto, notify_json,
         str(afrom or ""), str(ato or ""), cond_json),
    )
    MQTT.publish_plate_switch(plate, bool(auto), b.get("label", ""))
    conn.commit()
    conn.close()
    return JSONResponse({"ok": True, "plate": plate})


@app.delete("/api/plates/{plate}")
async def delete_plate(plate: str) -> JSONResponse:
    conn = db()
    conn.execute("DELETE FROM plates WHERE plate=?", (normalize(plate),))
    conn.commit()
    conn.close()
    return JSONResponse({"ok": True})


@app.post("/api/plates/auto_all")
async def auto_all(request: Request) -> JSONResponse:
    """Attiva/disattiva in blocco l'apertura automatica per tutte le targhe (es. modalità festa)."""
    b = await request.json()
    enabled = bool(b.get("enabled", True))
    conn = db()
    conn.execute("UPDATE plates SET auto_enabled=?", (1 if enabled else 0,))
    rows = conn.execute("SELECT plate, label FROM plates").fetchall()
    conn.commit()
    conn.close()
    for r in rows:
        MQTT.publish_plate_switch(r["plate"], enabled, r["label"] or "")
    return JSONResponse({"ok": True, "enabled": enabled, "plates": len(rows)})


@app.get("/api/reads")
async def list_reads(limit: int = 50) -> JSONResponse:
    conn = db()
    rows = [dict(r) for r in conn.execute("SELECT * FROM reads ORDER BY id DESC LIMIT ?", (min(limit, 500),)).fetchall()]
    conn.close()
    return JSONResponse(rows)


@app.get("/api/snapshot/{read_id}")
async def snapshot(read_id: int) -> Response:
    conn = db()
    row = conn.execute("SELECT image FROM reads WHERE id=?", (read_id,)).fetchone()
    conn.close()
    if not row or not row["image"]:
        raise HTTPException(404, "nessuna immagine")
    p = SNAP_DIR / row["image"]
    if not p.exists():
        raise HTTPException(404, "immagine non trovata")
    return FileResponse(p, media_type="image/jpeg")


@app.get("/api/entities")
async def entities(domains: str = "", search: str = "", match: str = "", exclude: str = "") -> JSONResponse:
    """Elenco entità HA per i selettori del pannello (niente nomi a memoria)."""
    doms = [d.strip() for d in domains.split(",") if d.strip()]
    rx = None
    ex = None
    if match:
        try:
            rx = re.compile(match, re.I)
        except Exception:
            rx = None
    if exclude:
        try:
            ex = re.compile(exclude, re.I)
        except Exception:
            ex = None
    out = []
    try:
        async with httpx.AsyncClient() as client:
            for s in await ha_states(client):
                eid = s["entity_id"]
                dom = eid.split(".", 1)[0]
                if doms and dom not in doms:
                    continue
                name = (s.get("attributes") or {}).get("friendly_name") or eid
                if search and search.lower() not in (eid + " " + name).lower():
                    continue
                if rx and not rx.search(eid + " " + name):
                    continue
                if ex and ex.search(eid + " " + name):
                    continue
                out.append({"entity_id": eid, "name": name, "state": s.get("state")})
    except Exception:
        pass
    out.sort(key=lambda x: x["entity_id"])
    return JSONResponse(out)


@app.get("/api/services")
async def services(domains: str = "") -> JSONResponse:
    """Elenco servizi HA nel formato domain.service."""
    doms = [d.strip() for d in domains.split(",") if d.strip()]
    out = []
    try:
        async with httpx.AsyncClient() as client:
            r = await client.get(f"{HA_URL}/services", headers=ha_headers(), timeout=20)
            for dom in r.json():
                d = dom.get("domain", "")
                if doms and d not in doms:
                    continue
                for svc in dom.get("services", {}):
                    out.append(f"{d}.{svc}")
    except Exception:
        pass
    out.sort()
    return JSONResponse(out)


@app.get("/api/streams")
async def streams(base: str = "") -> JSONResponse:
    """Elenco stream go2rtc disponibili all'indirizzo configurato (o indicato)."""
    cfg = load_cfg()
    b = (base or cfg.get("video_base") or "").strip().rstrip("/")
    out: list[str] = []
    if b:
        try:
            async with httpx.AsyncClient() as client:
                r = await client.get(f"{b}/api/streams", timeout=10)
                if r.status_code == 200:
                    d = r.json()
                    if isinstance(d, dict):
                        out = sorted(d.keys())
        except Exception:
            pass
    return JSONResponse({"base": b, "streams": out})


@app.get("/api/notify_targets")
async def notify_targets() -> JSONResponse:
    """Catalogo dei servizi di notifica realmente configurati in HA."""
    cfg = load_cfg()
    items: list[dict[str, Any]] = []
    try:
        async with httpx.AsyncClient() as client:
            r = await client.get(f"{HA_URL}/services", headers=ha_headers(), timeout=20)
            for dom in r.json():
                d = dom.get("domain", "")
                for svc in dom.get("services", {}):
                    full = f"{d}.{svc}"
                    if d == "notify":
                        items.append({"service": full, "label": svc.replace("_", " "), "needs_chat": False})
                    elif d == "telegram_bot" and svc == "send_message":
                        items.append({"service": full, "label": "Telegram", "needs_chat": True,
                                      "chat_id": cfg.get("telegram_chat_id") or ""})
                    elif d == "persistent_notification" and svc == "create":
                        items.append({"service": full, "label": "Notifica persistente HA", "needs_chat": False})
    except Exception:
        pass
    items.sort(key=lambda x: (x["service"] != "telegram_bot.send_message", x["service"].startswith("notify.") is False, x["service"]))
    return JSONResponse(items)


@app.get("/api/pending")
async def pending() -> JSONResponse:
    conn = db()
    rows = [dict(r) for r in conn.execute(
        "SELECT * FROM reads WHERE allowed=0 AND handled=0 ORDER BY id DESC LIMIT 50"
    ).fetchall()]
    conn.close()
    return JSONResponse(rows)


@app.post("/api/pending/{read_id}/accept")
async def pending_accept(read_id: int, request: Request) -> JSONResponse:
    b = await request.json()
    conn = db()
    row = conn.execute("SELECT plate FROM reads WHERE id=?", (read_id,)).fetchone()
    if not row:
        conn.close()
        raise HTTPException(404, "lettura non trovata")
    plate = b.get("plate") or row["plate"]
    conn.execute(
        """INSERT INTO plates(plate,label,owner,allowed,notes,valid_until,created_at,actions,auto_enabled)
           VALUES(?,?,?,?,?,?,?,?,0)
           ON CONFLICT(plate) DO UPDATE SET label=excluded.label, owner=excluded.owner,
             allowed=1, actions=excluded.actions""",
        (normalize(plate), b.get("label", ""), b.get("owner", ""), 1, b.get("notes", ""),
         b.get("valid_until", ""), now_iso(), json.dumps(b.get("actions") or [], ensure_ascii=False)),
    )
    conn.execute("UPDATE reads SET handled=1, allowed=1 WHERE id=?", (read_id,))
    conn.commit()
    conn.close()
    return JSONResponse({"ok": True, "plate": normalize(plate)})


@app.post("/api/pending/{read_id}/dismiss")
async def pending_dismiss(read_id: int) -> JSONResponse:
    conn = db()
    conn.execute("UPDATE reads SET handled=2 WHERE id=?", (read_id,))
    conn.commit()
    conn.close()
    return JSONResponse({"ok": True})


@app.get("/api/cameras")
async def cameras() -> JSONResponse:
    cfg = load_cfg()
    available = []
    try:
        async with httpx.AsyncClient() as client:
            for s in await ha_states(client):
                if s["entity_id"].startswith("camera."):
                    available.append({"entity_id": s["entity_id"],
                                      "name": s.get("attributes", {}).get("friendly_name") or s["entity_id"]})
    except Exception:
        pass
    return JSONResponse({"available": available, "configured": cfg.get("cameras", [])})


@app.post("/api/cameras")
async def save_camera(request: Request) -> JSONResponse:
    b = await request.json()
    cfg = load_cfg()
    old = next((c for c in cfg.get("cameras", []) if c.get("name") == b.get("name")), {})
    cams = [c for c in cfg.get("cameras", []) if c.get("name") != b.get("name")]
    cams.append({
        "name": b.get("name") or b.get("entity_id", "").replace("camera.", ""),
        "entity_id": b.get("entity_id", ""),
        "plate_sensor": b.get("plate_sensor", ""),
        "zone": b.get("zone", ""),
        "scan_sequence": b.get("scan_sequence") or [],
        "seq_window_s": int(b.get("seq_window_s") or 30),
        "seq_strict": bool(b.get("seq_strict", False)),
        "require_state": b.get("require_state") or {},
        "conditions": b.get("conditions", old.get("conditions")) or [],
        "trigger_zones": b.get("trigger_zones", old.get("trigger_zones")),
        "snapshot_url": b.get("snapshot_url", old.get("snapshot_url") or ""),
        "snapshot_mode": b.get("snapshot_mode", old.get("snapshot_mode") or ""),
        "snapshot_stream": b.get("snapshot_stream", old.get("snapshot_stream") or ""),
        "country": b.get("country", old.get("country") or ""),
        "enabled": bool(b.get("enabled", old.get("enabled", True))),
    })
    cfg["cameras"] = cams
    save_cfg(cfg)
    return JSONResponse({"ok": True})


@app.delete("/api/cameras/{name}")
async def delete_camera(name: str) -> JSONResponse:
    cfg = load_cfg()
    cfg["cameras"] = [c for c in cfg.get("cameras", []) if c.get("name") != name]
    save_cfg(cfg)
    return JSONResponse({"ok": True})


@app.post("/api/scan/{camera}")
async def scan(camera: str) -> JSONResponse:
    return JSONResponse(await scan_camera(camera))


@app.get("/api/rules")
async def rules() -> JSONResponse:
    return JSONResponse(load_cfg().get("rules", []))


@app.post("/api/rules")
async def save_rule(request: Request) -> JSONResponse:
    b = await request.json()
    cfg = load_cfg()
    rule = {
        "id": b.get("id") or str(int(time.time() * 1000)),
        "name": b.get("name", "Regola"),
        "enabled": bool(b.get("enabled", True)),
        "authorized_only": bool(b.get("authorized_only", True)),
        "window_s": int(b.get("window_s") or 300),
        "cooldown_s": int(b.get("cooldown_s") or 120),
        "steps": b.get("steps", []),
        "action": b.get("action", {"type": "notify"}),
    }
    cfg["rules"] = [r for r in cfg.get("rules", []) if r.get("id") != rule["id"]] + [rule]
    save_cfg(cfg)
    return JSONResponse({"ok": True, "rule": rule})


@app.delete("/api/rules/{rule_id}")
async def delete_rule(rule_id: str) -> JSONResponse:
    cfg = load_cfg()
    cfg["rules"] = [r for r in cfg.get("rules", []) if str(r.get("id")) != rule_id]
    save_cfg(cfg)
    return JSONResponse({"ok": True})


@app.post("/api/open_gate")
async def open_gate() -> JSONResponse:
    cfg = load_cfg()
    ent = cfg.get("gate_entity")
    if not ent:
        return JSONResponse({"ok": False, "error": "gate_entity non configurata"})
    async with httpx.AsyncClient() as client:
        try:
            await ha_service(client, cfg.get("gate_service") or "switch.turn_on", {"entity_id": ent})
            return JSONResponse({"ok": True})
        except Exception as e:
            return JSONResponse({"ok": False, "error": str(e)})


@app.get("/api/stats")
async def stats() -> JSONResponse:
    conn = db()
    today = datetime.now().strftime("%Y-%m-%d")
    total = conn.execute("SELECT COUNT(*) c FROM reads").fetchone()["c"]
    today_c = conn.execute("SELECT COUNT(*) c FROM reads WHERE substr(ts,1,10)=?", (today,)).fetchone()["c"]
    unknown = conn.execute("SELECT COUNT(*) c FROM reads WHERE allowed=0 AND substr(ts,1,10)=?", (today,)).fetchone()["c"]
    plates = conn.execute("SELECT COUNT(*) c FROM plates").fetchone()["c"]
    conn.close()
    return JSONResponse({"total": total, "today": today_c, "unknown_today": unknown,
                         "plates": plates, "last": _last, "mqtt": MQTT.connected})


@app.post("/api/notify_test")
async def notify_test() -> JSONResponse:
    cfg = load_cfg()
    sent = 0
    async with httpx.AsyncClient() as client:
        for kind in ("known", "unknown", "action", "noaction"):
            ev = (cfg.get("notifications") or {}).get(kind) or {}
            if isinstance(ev, bool):
                ev = {"enabled": ev}
            if ev.get("enabled"):
                await notify_event(client, cfg, kind, f"🧪 Test notifica Jarvis Plate ({kind})")
                sent += 1
    return JSONResponse({"ok": True, "events_sent": sent})


@app.get("/api/health")
async def health() -> JSONResponse:
    ha = False
    try:
        async with httpx.AsyncClient() as client:
            r = await client.get(f"{HA_URL}/", headers=ha_headers(), timeout=8)
            ha = r.status_code < 500
    except Exception:
        pass
    cfg = load_cfg()
    return JSONResponse({"ok": True, "ha": ha, "mqtt": MQTT.connected,
                         "pr_token": bool(cfg.get("pr_token")), "cameras": len(cfg.get("cameras", []))})
