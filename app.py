# -*- coding: utf-8 -*-
"""
MQTT Dashboard (MK4) - v2
=========================

Lokales Web-Dashboard fuer MQTT-Topics: Diagramme, Schalter, Slider und
Anzeigen, frei in Gruppen sortierbar. Ein Python-Skript (`app.py`), keine
Cloud, kein Account.

Seit v2.0.0 im Design und mit dem Bedienkonzept des Drucker Dashboards
(MK6):

  * ANSICHT (Standard): nur anzeigen und bedienen - Diagramme, Schalter,
    Slider, Anzeigen. Kein Hinzufuegen/Loeschen hier.
  * EINSTELLUNGEN (Knopf oben rechts): Broker, Gruppen, Diagramme,
    Schalter/Anzeigen und virtuelle Topics anlegen, BEARBEITEN, kopieren,
    sortieren und entfernen.

Alle Einstellungen liegen menschenlesbar in `config.json` neben der exe
bzw. neben diesem Skript. Eine vorhandene `mqtt_dashboard_config.json`
aus v1.x wird beim ersten Start automatisch uebernommen.

Abhaengigkeiten: flask, paho-mqtt (1.6.x und 2.x werden beide
unterstuetzt). Kein Flask-SocketIO mehr (siehe UEBERGABE.md).

Versionierung: APP_VERSION ist die einzige Quelle der Wahrheit - der
GitHub-Actions-Workflow liest sie aus und benennt Release/Tag danach.
"""

APP_VERSION = "2.4.0"

import os
import base64
import sys
import json
import time
import math
import ast
import re
import uuid
import copy
import socket
import colorsys
import threading
from collections import deque

# v2.0.1: mitgelieferte Python-Bibliotheken (Ordner "vendor" neben app.py,
# z. B. fuer die Offline-Installation auf dem GL.iNet Brume 2 per
# install.sh). Fehlt der Ordner oder laeuft die gebaute exe, wird ganz
# normal aus den installierten Paketen geladen.
_VENDOR_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "vendor")
if not getattr(sys, "frozen", False) and os.path.isdir(_VENDOR_DIR):
    sys.path.insert(0, _VENDOR_DIR)

from flask import Flask, Response, jsonify, request
import paho.mqtt.client as mqtt


app = Flask(__name__)
app.config["MAX_CONTENT_LENGTH"] = 5 * 1024 * 1024   # Schutz fuer den Konfigurations-Upload


# ----------------------------------------------------------------------
# Pfade / Konstanten
# ----------------------------------------------------------------------
def base_dir() -> str:
    """Ordner der exe (PyInstaller --onefile) bzw. dieses Skripts."""
    if getattr(sys, "frozen", False):
        return os.path.dirname(sys.executable)
    return os.path.dirname(os.path.abspath(__file__))


CONFIG_PATH = os.path.join(base_dir(), "config.json")
# v1.x-Konfiguration - wird beim ersten Start von v2 einmalig uebernommen
LEGACY_CONFIG_PATH = os.path.join(base_dir(), "mqtt_dashboard_config.json")

RANGE_CHOICES_H = [1, 6, 12, 24, 48, 72]   # v2.3.0: 72 h ergaenzt
MAX_RANGE_H = 72
RETAIN_MS = (MAX_RANGE_H + 1) * 3600 * 1000
STORE_MIN_INTERVAL_MS = 1000      # max. 1 gespeicherter Messpunkt/s je Topic (wie v1.9)
# v2.0.3: Verlauf zeitlich gestaffelt statt fester Punktzahl. Bis v2.0.2 galt
# max. 20 000 Punkte je Topic - bei 1 Wert/s reichte das nur ~5,5 h, in der
# 24h-/48h-Ansicht brach die Linie deshalb mitten im Diagramm ab.
#   letzte Stunde ........ jeder Punkt (max. 1/s)
#   1 h bis 12 h ......... min + max je 15 s
#   12 h bis 73 h ........ min + max je 60 s (seit v2.3.0: 72-h-Ansicht)
# Bei 1 Wert/s sind das max. ~16 200 Punkte je Topic fuer volle 73 h; Spitzen
# bleiben durch min/max erhalten.
RAW_KEEP_MS = 3600 * 1000
MID_KEEP_MS = 12 * 3600 * 1000
MID_BUCKET_MS = 15 * 1000
COARSE_BUCKET_MS = 60 * 1000
COMPACT_EVERY_MS = 10 * 1000
MAX_SEND_POINTS = 1500            # max. Punkte je Topic beim Erstabruf
VAR_NAMES = "abcdefgh"            # Variablen fuer virtuelle Topics (v1.9: a-f)
SELF_PUBLISH_WINDOW_S = 5.0

WIDGET_TYPES = ("switch", "slider", "display")
CHART_HEIGHTS = ("s", "m", "l")
DEVICE_KEYS = (
    "lamp", "fan", "camera", "shutter", "motion", "plug", "heating", "ac",
    "lock", "speaker", "sensor", "temperature", "power", "solar", "water",
    "door", "washer", "server", "generic",
)

# Akzentfarben im MK6-Stil (Gruppen + Standardfarben der Diagrammlinien)
GROUP_PALETTE = [
    "#ff9142", "#3ddc97", "#4aa3ff", "#ff5d5d", "#e8b23d", "#b38cff",
    "#2ed3d3", "#ff7ac6", "#9aa5b1", "#7bd88f", "#c49a6c", "#5b8cff",
]
# Gruppenfarben aus v1.9 (dunkle Hintergruende) -> gleiche Position in GROUP_PALETTE
LEGACY_GROUP_COLORS = [
    "#1e2d1e", "#1e1e2d", "#2d1e1e", "#2d2a1e", "#1e2a2d", "#2a1e2d",
    "#263020", "#202630", "#302020", "#303025", "#202530", "#252030",
]

# v2.1.0: Internet-Topics (Wetter von Open-Meteo, EPEX-Strompreis von
# Energy-Charts/aWATTar). Ein Topic = Basis-Topic + "/" + Unter-Topic.
INTERNET_DEFAULT = {
    "base_topic": "dashboard/internet",
    "publish": True,
    "retain": True,
    "weather": {
        "enabled": False,
        "location": "",
        "latitude": None,
        "longitude": None,
        "interval_min": 10,
        "values": {
            "temperature": {"enabled": True, "topic": "wetter/temperatur"},
            "apparent": {"enabled": False, "topic": "wetter/gefuehlte_temperatur"},
            "humidity": {"enabled": False, "topic": "wetter/luftfeuchte"},
            "wind": {"enabled": False, "topic": "wetter/wind"},
            "radiation": {"enabled": False, "topic": "wetter/sonneneinstrahlung"},
        },
    },
    "price": {
        "enabled": False,
        "zone": "DE-LU",
        "unit": "ct_kwh",
        "surcharge_ct": 0.0,
        "vat_pct": 19.0,
        "values": {
            "current": {"enabled": True, "topic": "strompreis/aktuell"},
            "min": {"enabled": False, "topic": "strompreis/heute_min"},
            "max": {"enabled": False, "topic": "strompreis/heute_max"},
            "avg": {"enabled": False, "topic": "strompreis/heute_mittel"},
            "total": {"enabled": False, "topic": "strompreis/endpreis"},
        },
    },
}

DEFAULT_CONFIG = {
    "server": {"host": "0.0.0.0", "port": 5001},
    "title": "MQTT Dashboard",
    "default_range_h": 24,
    "broker": {
        "host": "",
        "port": 1883,
        "username": "",
        "password": "",
        "client_id": "",
    },
    "groups": [],
    "charts": [],
    "widgets": [],
    "virtual_topics": [],
    "internet": copy.deepcopy(INTERNET_DEFAULT),
}

COLLECTIONS = ("groups", "charts", "widgets", "virtual_topics")
ID_PREFIX = {"groups": "grp", "charts": "chart", "widgets": "w", "virtual_topics": "vt"}


def now_ms() -> int:
    return int(time.time() * 1000)


def new_id(prefix: str) -> str:
    return "%s_%s" % (prefix, uuid.uuid4().hex[:10])


# ----------------------------------------------------------------------
# Kleine Helfer fuer Validierung
# ----------------------------------------------------------------------
def _str(v, maxlen=200) -> str:
    if v is None:
        return ""
    return str(v).strip()[:maxlen]


def _float_or_none(v):
    if v is None or v == "":
        return None
    try:
        f = float(str(v).replace(",", "."))
    except (TypeError, ValueError):
        raise ValueError("'%s' ist keine Zahl." % v)
    if not math.isfinite(f):
        raise ValueError("'%s' ist keine gültige Zahl." % v)
    return f


def _hex_color(v, fallback):
    s = _str(v, 7).lower()
    if len(s) == 7 and s[0] == "#":
        try:
            int(s[1:], 16)
            return s
        except ValueError:
            pass
    return fallback


def _hsl_to_hex(value, fallback):
    """v1.9 speicherte Linienfarben als 'hsl(h,70%,50%)'."""
    try:
        s = str(value).strip()
        if s.startswith("#"):
            return _hex_color(s, fallback)
        inner = s[s.index("(") + 1:s.index(")")]
        h, sat, light = [p.strip().rstrip("%") for p in inner.split(",")]
        r, g, b = colorsys.hls_to_rgb(float(h) / 360.0, float(light) / 100.0, float(sat) / 100.0)
        return "#%02x%02x%02x" % (int(r * 255), int(g * 255), int(b * 255))
    except Exception:
        return fallback


# ----------------------------------------------------------------------
# Sichere Formeln fuer virtuelle Topics
# ----------------------------------------------------------------------
# v1.9 nutzte eval() mit leeren __builtins__ - das ist ueber Attributzugriffe
# ((). __class__ ...) aushebelbar. Seit v2.0.0 wird die Formel vorab per AST
# auf eine Positivliste geprueft: nur Zahlen, Variablen a-h, Rechen-/Vergleichs-
# operatoren und die Funktionen unten.
SAFE_FUNCS = {
    "abs": abs, "min": min, "max": max, "round": round, "pow": pow,
    "sqrt": math.sqrt, "log": math.log, "log10": math.log10, "exp": math.exp,
    "floor": math.floor, "ceil": math.ceil,
    "sin": math.sin, "cos": math.cos, "tan": math.tan,
}
SAFE_CONSTS = {"pi": math.pi}
_ALLOWED_NODES = (
    ast.Expression, ast.BinOp, ast.UnaryOp, ast.BoolOp, ast.Compare, ast.IfExp,
    ast.Call, ast.Name, ast.Load, ast.Constant,
    ast.Add, ast.Sub, ast.Mult, ast.Div, ast.FloorDiv, ast.Mod, ast.Pow,
    ast.USub, ast.UAdd, ast.Not, ast.And, ast.Or,
    ast.Eq, ast.NotEq, ast.Lt, ast.LtE, ast.Gt, ast.GtE,
)


def compile_formula(formula: str, n_vars: int):
    formula = (formula or "").strip()
    if not formula:
        raise ValueError("Formel fehlt.")
    try:
        tree = ast.parse(formula, mode="eval")
    except SyntaxError:
        raise ValueError("Formel ist syntaktisch ungültig.")
    allowed_vars = set(VAR_NAMES[:n_vars])
    for node in ast.walk(tree):
        if not isinstance(node, _ALLOWED_NODES):
            raise ValueError("Nicht erlaubter Ausdruck in der Formel: %s" % type(node).__name__)
        if isinstance(node, ast.Constant) and not isinstance(node.value, (int, float)):
            raise ValueError("In der Formel sind nur Zahlen als Konstanten erlaubt.")
        if isinstance(node, ast.Name):
            if node.id not in allowed_vars and node.id not in SAFE_FUNCS and node.id not in SAFE_CONSTS:
                raise ValueError(
                    "Unbekannter Name '%s' - erlaubt sind %s sowie %s."
                    % (node.id, ", ".join(sorted(allowed_vars)) or "(keine Variablen)",
                       ", ".join(sorted(list(SAFE_FUNCS) + list(SAFE_CONSTS))))
                )
        if isinstance(node, ast.Call):
            if not isinstance(node.func, ast.Name) or node.func.id not in SAFE_FUNCS:
                raise ValueError("Nur die erlaubten Funktionen können aufgerufen werden.")
            if node.keywords:
                raise ValueError("Funktionsaufrufe mit Schlüsselwort-Argumenten sind nicht erlaubt.")
        if isinstance(node, ast.BinOp) and isinstance(node.op, ast.Pow):
            if isinstance(node.right, ast.Constant) and isinstance(node.right.value, (int, float)) \
                    and abs(node.right.value) > 100:
                raise ValueError("Exponent zu groß (max. 100).")
    return compile(tree, "<formel>", "eval")


def eval_formula(code, values):
    env = dict(SAFE_FUNCS)
    env.update(SAFE_CONSTS)
    env.update(dict(zip(VAR_NAMES, values)))
    result = eval(code, {"__builtins__": {}}, env)  # noqa: S307 - per AST geprueft
    result = float(result)
    if not math.isfinite(result):
        raise ValueError("Ergebnis ist keine endliche Zahl.")
    return result


# ----------------------------------------------------------------------
# Validierung der Konfigurations-Eintraege
# ----------------------------------------------------------------------
def _group_ids(cfg):
    return {g["id"] for g in cfg.get("groups", [])}


def _clean_group_id(raw, cfg):
    gid = _str(raw, 64)
    if not gid or gid == "default":
        return None
    return gid if gid in _group_ids(cfg) else None


def validate_group(data, cfg, item_id=None):
    name = _str(data.get("name"), 60)
    if not name:
        raise ValueError("Bitte einen Namen für die Gruppe angeben.")
    return {"name": name, "color": _hex_color(data.get("color"), GROUP_PALETTE[0])}


def validate_chart(data, cfg, item_id=None):
    name = _str(data.get("name"), 80) or "Diagramm"
    series_in = data.get("series") or []
    if not isinstance(series_in, list):
        raise ValueError("Ungültige Topic-Liste.")
    series = []
    for i, s in enumerate(series_in):
        if not isinstance(s, dict):
            continue
        topic = _str(s.get("topic"), 300)
        if not topic:
            continue
        axis = _str(s.get("axis"), 8)
        series.append({
            "topic": topic,
            "label": _str(s.get("label"), 60),
            "color": _hex_color(s.get("color"), GROUP_PALETTE[i % len(GROUP_PALETTE)]),
            # v2.2.0: eigene Einheit je Topic (leer = Standard-Einheit des Diagramms)
            # und Y-Achse: auto (andere Einheit als 1. Topic -> rechts), left, right
            "unit": _str(s.get("unit"), 16),
            "axis": axis if axis in ("auto", "left", "right") else "auto",
        })
    if not series:
        raise ValueError("Bitte mindestens ein Topic für das Diagramm angeben.")
    if len(series) > 12:
        raise ValueError("Maximal 12 Topics je Diagramm.")
    y_min = _float_or_none(data.get("y_min"))
    y_max = _float_or_none(data.get("y_max"))
    if y_min is not None and y_max is not None and y_min >= y_max:
        raise ValueError("Y-Min links muss kleiner als Y-Max links sein.")
    y2_min = _float_or_none(data.get("y2_min"))
    y2_max = _float_or_none(data.get("y2_max"))
    if y2_min is not None and y2_max is not None and y2_min >= y2_max:
        raise ValueError("Y-Min rechts muss kleiner als Y-Max rechts sein.")
    range_h = data.get("range_h")
    try:
        range_h = int(range_h) if range_h not in (None, "", 0, "0") else None
    except (TypeError, ValueError):
        range_h = None
    if range_h is not None and range_h not in RANGE_CHOICES_H:
        range_h = None
    height = _str(data.get("height"), 1) or "m"
    return {
        "name": name,
        "group_id": _clean_group_id(data.get("group_id"), cfg),
        "series": series,
        "unit": _str(data.get("unit"), 16),
        "y_min": y_min,
        "y_max": y_max,
        "y2_min": y2_min,
        "y2_max": y2_max,
        "height": height if height in CHART_HEIGHTS else "m",
        "stepped": bool(data.get("stepped")),
        "fill": bool(data.get("fill")),
        "range_h": range_h,
    }


def validate_widget(data, cfg, item_id=None):
    wtype = _str(data.get("type"), 10)
    if wtype not in WIDGET_TYPES:
        raise ValueError("Unbekannter Element-Typ.")
    name = _str(data.get("name"), 60)
    topic = _str(data.get("topic"), 300)
    if not name:
        raise ValueError("Bitte eine Bezeichnung angeben.")
    if not topic:
        raise ValueError("Bitte ein Topic angeben.")
    device = _str(data.get("device"), 20)
    out = {
        "type": wtype,
        "name": name,
        "topic": topic,
        "device": device if device in DEVICE_KEYS else "generic",
        "group_id": _clean_group_id(data.get("group_id"), cfg),
        "unit": _str(data.get("unit"), 16),
    }
    if wtype in ("switch", "slider"):
        out["command_topic"] = _str(data.get("command_topic"), 300)
        out["retain"] = bool(data.get("retain"))
    if wtype == "switch":
        on = _str(data.get("payload_on"), 100)
        off = _str(data.get("payload_off"), 100)
        if on == "" or off == "":
            raise ValueError("Bitte Payload für AN und AUS angeben (z. B. 1 / 0 oder ON / OFF).")
        if on == off:
            raise ValueError("Payload für AN und AUS müssen sich unterscheiden.")
        out["payload_on"] = on
        out["payload_off"] = off
    elif wtype == "slider":
        mn = _float_or_none(data.get("min"))
        mx = _float_or_none(data.get("max"))
        st = _float_or_none(data.get("step"))
        mn = 0.0 if mn is None else mn
        mx = 100.0 if mx is None else mx
        st = 1.0 if st is None else st
        if mn >= mx:
            raise ValueError("Minimum muss kleiner als Maximum sein.")
        if st <= 0:
            raise ValueError("Schrittweite muss größer als 0 sein.")
        out.update({"min": mn, "max": mx, "step": st})
    else:  # display
        out["payload_on"] = _str(data.get("payload_on"), 100)
        dec = data.get("decimals")
        try:
            dec = int(dec) if dec not in (None, "") else None
        except (TypeError, ValueError):
            dec = None
        if dec is not None:
            dec = max(0, min(6, dec))
        out["decimals"] = dec
    return out


def validate_virtual(data, cfg, item_id=None):
    name = _str(data.get("name"), 300)
    if not name:
        raise ValueError("Bitte einen Namen (Topic) für das virtuelle Topic angeben.")
    sources = [_str(s, 300) for s in (data.get("sources") or []) if _str(s, 300)]
    if not sources:
        raise ValueError("Bitte mindestens ein Quell-Topic angeben.")
    if len(sources) > len(VAR_NAMES):
        raise ValueError("Maximal %d Quell-Topics (Variablen %s)." % (len(VAR_NAMES), ", ".join(VAR_NAMES)))
    if name in sources:
        raise ValueError("Ein virtuelles Topic darf nicht von sich selbst abhängen.")
    for vt in cfg.get("virtual_topics", []):
        if vt["id"] != item_id and vt["name"] == name:
            raise ValueError("Es gibt bereits ein virtuelles Topic mit diesem Namen.")
    formula = _str(data.get("formula"), 500)
    compile_formula(formula, len(sources))  # wirft ValueError mit Klartext
    return {"name": name, "sources": sources, "formula": formula,
            "unit": _str(data.get("unit"), 16)}


VALIDATORS = {
    "groups": validate_group,
    "charts": validate_chart,
    "widgets": validate_widget,
    "virtual_topics": validate_virtual,
}


# ----------------------------------------------------------------------
# Konfiguration (config.json)
# ----------------------------------------------------------------------
def migrate_legacy(old: dict) -> dict:
    """Uebernimmt eine v1.x-Konfiguration (mqtt_dashboard_config.json)."""
    cfg = copy.deepcopy(DEFAULT_CONFIG)
    cfg["broker"]["host"] = _str((old.get("broker") or {}).get("ip"), 200)
    items = old.get("items", old.get("widgets", [])) or []
    groups, charts, widgets, vts = [], [], [], []
    for it in items:
        if not isinstance(it, dict) or not it.get("id"):
            continue
        t = it.get("type")
        gid = it.get("group_id")
        gid = None if gid in (None, "", "default") else gid
        if t == "group":
            col = (it.get("color") or "").lower()
            if col in LEGACY_GROUP_COLORS:
                col = GROUP_PALETTE[LEGACY_GROUP_COLORS.index(col)]
            groups.append({"id": it["id"], "name": _str(it.get("name"), 60) or "Gruppe",
                           "color": _hex_color(col, GROUP_PALETTE[len(groups) % len(GROUP_PALETTE)])})
        elif t == "virtual":
            vts.append({"id": it["id"], "name": _str(it.get("vname"), 300),
                        "sources": list(it.get("sources") or []),
                        "formula": _str(it.get("formula"), 500), "unit": ""})
        elif t == "chart":
            series = []
            for i, (topic, col) in enumerate((it.get("topics") or {}).items()):
                fb = GROUP_PALETTE[i % len(GROUP_PALETTE)]
                series.append({"topic": topic, "label": "", "color": _hsl_to_hex(col, fb)})
            charts.append({"id": it["id"], "name": _str(it.get("name"), 80) or "Diagramm",
                           "group_id": gid, "series": series, "unit": "", "y_min": None,
                           "y_max": None, "height": "m", "stepped": False, "fill": False,
                           "range_h": None})
        elif t in ("button", "slider", "display"):
            w = {"id": it["id"], "name": _str(it.get("name"), 60) or "Element",
                 "topic": _str(it.get("topic"), 300), "group_id": gid, "unit": "",
                 "device": it.get("device") if it.get("device") in DEVICE_KEYS else "generic"}
            if t == "button":
                w.update({"type": "switch", "payload_on": _str(it.get("payload_on"), 100) or "1",
                          "payload_off": _str(it.get("payload_off"), 100) or "0",
                          "command_topic": "", "retain": False})
            elif t == "slider":
                w.update({"type": "slider", "min": float(it.get("slider_min", 0) or 0),
                          "max": float(it.get("slider_max", 100) or 100),
                          "step": float(it.get("slider_step", 1) or 1),
                          "command_topic": "", "retain": False})
            else:
                w.update({"type": "display", "payload_on": _str(it.get("payload_on"), 100),
                          "decimals": None})
            widgets.append(w)
    cfg["groups"], cfg["charts"], cfg["widgets"], cfg["virtual_topics"] = groups, charts, widgets, vts
    return cfg


def normalize_config(cfg: dict) -> dict:
    for key, default in DEFAULT_CONFIG.items():
        if key not in cfg or not isinstance(cfg[key], type(default)):
            cfg[key] = copy.deepcopy(default)
    for key, default in DEFAULT_CONFIG["server"].items():
        cfg["server"].setdefault(key, default)
    for key, default in DEFAULT_CONFIG["broker"].items():
        cfg["broker"].setdefault(key, default)
    try:
        cfg["server"]["port"] = int(cfg["server"]["port"])
    except (TypeError, ValueError):
        cfg["server"]["port"] = DEFAULT_CONFIG["server"]["port"]
    try:
        cfg["broker"]["port"] = int(cfg["broker"]["port"])
    except (TypeError, ValueError):
        cfg["broker"]["port"] = 1883
    if cfg.get("default_range_h") not in RANGE_CHOICES_H:
        cfg["default_range_h"] = 24
    try:
        cfg["internet"] = clean_internet(cfg.get("internet"), strict=False)
    except ValueError:
        cfg["internet"] = copy.deepcopy(INTERNET_DEFAULT)
    gids = _group_ids(cfg)
    for coll in COLLECTIONS:
        clean = []
        for idx, item in enumerate(cfg[coll]):
            if not isinstance(item, dict) or not item.get("id"):
                continue
            item.setdefault("order", idx)
            if coll in ("charts", "widgets"):
                if item.get("group_id") not in gids:
                    item["group_id"] = None
            clean.append(item)
        cfg[coll] = clean
    return cfg


_ID_OK = re.compile(r"^[A-Za-z0-9_-]{1,64}$")
_COLL_LABEL = {"groups": "Gruppe", "charts": "Diagramm", "widgets": "Element",
               "virtual_topics": "Virtuelles Topic"}


def import_config(raw, current):
    """v2.0.5: hochgeladene Konfiguration pruefen und in eine saubere config
    umwandeln. Jeder Eintrag laeuft durch dieselben Pruefungen wie beim
    Anlegen in den Einstellungen; fehlerhafte Eintraege werden uebersprungen
    und als Warnung gemeldet. Akzeptiert auch das v1.x-Format.
    Rueckgabe: (neue_config, warnungen, info)"""
    if not isinstance(raw, dict):
        raise ValueError("Die Datei enthält keine MQTT-Dashboard-Konfiguration.")
    info = {"legacy": False, "password_kept": False, "internet_kept": False}
    if "items" in raw and not any(k in raw for k in COLLECTIONS):
        raw = migrate_legacy(raw)
        info["legacy"] = True
        # v1.x kannte weder Port noch Titel/Zeitraum -> aktuelle Werte behalten
        raw["server"] = copy.deepcopy(current["server"])
        raw["title"] = current.get("title")
        raw["default_range_h"] = current.get("default_range_h")
        raw.pop("internet", None)        # v1.x kannte keine Internet-Topics -> aktuelle behalten
    if not any(k in raw for k in COLLECTIONS + ("broker",)):
        raise ValueError("Die Datei enthält keine MQTT-Dashboard-Konfiguration "
                         "(weder Broker noch Gruppen, Diagramme, Elemente oder virtuelle Topics).")
    new = copy.deepcopy(DEFAULT_CONFIG)
    warnings = []

    # Allgemein
    srv = raw.get("server") if isinstance(raw.get("server"), dict) else {}
    new["server"]["host"] = _str(srv.get("host"), 64) or current["server"].get("host", "0.0.0.0")
    try:
        port = int(srv.get("port"))
        if not 1 <= port <= 65535:
            raise ValueError
    except (TypeError, ValueError):
        port = current["server"]["port"]
        if srv.get("port") not in (None, ""):
            warnings.append("Webserver-Port ungültig - der bisherige Port %d bleibt." % port)
    new["server"]["port"] = port
    new["title"] = _str(raw.get("title"), 60) or current.get("title") or DEFAULT_CONFIG["title"]
    rng = raw.get("default_range_h")
    new["default_range_h"] = rng if rng in RANGE_CHOICES_H else current.get("default_range_h", 24)

    # Broker
    b = raw.get("broker") if isinstance(raw.get("broker"), dict) else {}
    nb = new["broker"]
    nb["host"] = _str(b.get("host"), 200)
    try:
        nb["port"] = int(b.get("port") or 1883)
        if not 1 <= nb["port"] <= 65535:
            raise ValueError
    except (TypeError, ValueError):
        nb["port"] = 1883
        warnings.append("Broker-Port ungültig - 1883 wird verwendet.")
    nb["username"] = _str(b.get("username"), 200)
    nb["client_id"] = _str(b.get("client_id"), 100)
    nb["password"] = str(b.get("password") or "")[:200]
    cb = current["broker"]
    # Downloads enthalten das Passwort standardmaessig nicht -> beim selben
    # Broker/Benutzer das bisher gespeicherte Passwort behalten.
    if not nb["password"] and cb.get("password") and nb["host"] == cb.get("host") \
            and nb["username"] == cb.get("username"):
        nb["password"] = cb["password"]
        info["password_kept"] = True

    # Gruppen zuerst (Diagramme/Elemente verweisen darauf), dann der Rest
    for coll in ("groups", "charts", "widgets", "virtual_topics"):
        items = raw.get(coll, [])
        if not isinstance(items, list):
            warnings.append("Bereich '%s' ist keine Liste und wurde übersprungen." % coll)
            continue
        used = set()
        for idx, it in enumerate(items):
            if not isinstance(it, dict):
                warnings.append("%s Nr. %d ist ungültig und wurde übersprungen." % (_COLL_LABEL[coll], idx + 1))
                continue
            iid = str(it.get("id") or "")
            if not _ID_OK.match(iid) or iid in used:
                iid = new_id(ID_PREFIX[coll])
            try:
                clean = VALIDATORS[coll](it, new, iid)
            except ValueError as e:
                name = _str(it.get("name"), 60) or "Nr. %d" % (idx + 1)
                warnings.append("%s \u201e%s\u201c übersprungen: %s" % (_COLL_LABEL[coll], name, e))
                continue
            try:
                order = int(it.get("order", idx))
            except (TypeError, ValueError):
                order = idx
            entry = dict({"id": iid}, **clean)
            entry["order"] = order
            new[coll].append(entry)
            used.add(iid)
    if isinstance(raw.get("internet"), dict):
        try:
            new["internet"] = clean_internet(raw["internet"], strict=True)
        except ValueError as e:
            new["internet"] = copy.deepcopy(current.get("internet") or INTERNET_DEFAULT)
            warnings.append("Internet-Topics ungültig (%s) - die bisherigen Einstellungen bleiben." % e)
    else:
        new["internet"] = copy.deepcopy(current.get("internet") or INTERNET_DEFAULT)
        info["internet_kept"] = True
    return normalize_config(new), warnings, info


class ConfigStore:
    def __init__(self, path: str, legacy_path: str):
        self.path = path
        self.lock = threading.RLock()
        self.migrated_from_legacy = False
        self.cfg = self._load(legacy_path)

    def _load(self, legacy_path):
        cfg = None
        if os.path.exists(self.path):
            try:
                with open(self.path, "r", encoding="utf-8") as f:
                    cfg = json.load(f)
            except Exception as e:
                broken = "%s.defekt-%d" % (self.path, int(time.time()))
                print("[Config] config.json nicht lesbar (%s) - gesichert als %s, starte mit Standardwerten." % (e, broken))
                try:
                    os.replace(self.path, broken)
                except OSError:
                    pass
                cfg = None
        if cfg is None and os.path.exists(legacy_path):
            try:
                with open(legacy_path, "r", encoding="utf-8") as f:
                    cfg = migrate_legacy(json.load(f))
                self.migrated_from_legacy = True
                print("[Config] v1.x-Konfiguration uebernommen: %s" % legacy_path)
            except Exception as e:
                print("[Config] v1.x-Konfiguration nicht lesbar:", e)
                cfg = None
        if cfg is None:
            cfg = copy.deepcopy(DEFAULT_CONFIG)
        cfg = normalize_config(cfg)
        self.cfg = cfg
        self.save()
        return cfg

    def save(self):
        with self.lock:
            tmp = self.path + ".tmp"
            try:
                with open(tmp, "w", encoding="utf-8") as f:
                    json.dump(self.cfg, f, indent=2, ensure_ascii=False)
                os.replace(tmp, self.path)
            except Exception as e:
                print("[Config] Speicherfehler:", e)

    def snapshot(self) -> dict:
        with self.lock:
            return copy.deepcopy(self.cfg)


# ----------------------------------------------------------------------
# Messwerte (im Speicher, wie v1.9)
# ----------------------------------------------------------------------
def _bisect_ts(seq, ts):
    """Erster Index mit seq[i][0] >= ts (seq: Liste von (ts, wert))."""
    lo, hi = 0, len(seq)
    while lo < hi:
        mid = (lo + hi) // 2
        if seq[mid][0] < ts:
            lo = mid + 1
        else:
            hi = mid
    return lo


def _decimate_minmax(points, max_points):
    """Reduziert auf ca. max_points Punkte, behaelt dabei Spitzen (min/max je Abschnitt)."""
    n = len(points)
    if n <= max_points or max_points < 4:
        return points
    buckets = max_points // 2
    size = n / float(buckets)
    out = []
    for b in range(buckets):
        start = int(b * size)
        end = min(n, int((b + 1) * size)) or start + 1
        chunk = points[start:end]
        if not chunk:
            continue
        mn = min(range(len(chunk)), key=lambda i: chunk[i][1])
        mx = max(range(len(chunk)), key=lambda i: chunk[i][1])
        for i in sorted({mn, mx}):
            out.append(chunk[i])
    if out[-1] is not points[-1]:
        out.append(points[-1])
    return out


class _Series:
    """Verlauf eines Topics in drei Zeitstufen (alt -> neu: coarse, mid, raw)."""
    __slots__ = ("raw", "mid", "coarse", "last_compact")

    def __init__(self):
        self.raw = deque()
        self.mid = deque()
        self.coarse = deque()
        self.last_compact = 0

    def all_points(self):
        return list(self.coarse) + list(self.mid) + list(self.raw)

    def newest_ts(self):
        for d in (self.raw, self.mid, self.coarse):
            if d:
                return d[-1][0]
        return None

    def empty(self):
        return not (self.raw or self.mid or self.coarse)


def _compact_into(src, dst, cutoff, bucket_ms):
    """Verschiebt alle Punkte aus src mit ts < cutoff nach dst, je Zeitabschnitt
    nur Minimum und Maximum (zeitlich sortiert). cutoff liegt auf einer
    Abschnittsgrenze, angebrochene Abschnitte bleiben also unangetastet."""
    cur = None
    mn = mx = None

    def flush():
        if mn is None:
            return
        if mn is mx or mn[1] == mx[1]:
            dst.append(mn)
        elif mn[0] <= mx[0]:
            dst.append(mn)
            dst.append(mx)
        else:
            dst.append(mx)
            dst.append(mn)

    while src and src[0][0] < cutoff:
        p = src.popleft()
        bkt = p[0] // bucket_ms
        if bkt != cur:
            flush()
            cur, mn, mx = bkt, p, p
        else:
            if p[1] < mn[1]:
                mn = p
            if p[1] > mx[1]:
                mx = p
    flush()


class TopicStore:
    def __init__(self):
        self.lock = threading.Lock()
        self.data = {}    # topic -> _Series
        self.state = {}   # topic -> {value, numeric, ts, source}

    @staticmethod
    def _compact_series(ser, now):
        _compact_into(ser.raw, ser.mid, ((now - RAW_KEEP_MS) // MID_BUCKET_MS) * MID_BUCKET_MS, MID_BUCKET_MS)
        _compact_into(ser.mid, ser.coarse, ((now - MID_KEEP_MS) // COARSE_BUCKET_MS) * COARSE_BUCKET_MS,
                      COARSE_BUCKET_MS)
        cutoff = now - RETAIN_MS
        for d in (ser.coarse, ser.mid, ser.raw):
            while d and d[0][0] < cutoff:
                d.popleft()
        ser.last_compact = now

    def compact_all(self):
        """Regelmaessig aufgerufen (Hintergrund-Thread), damit auch Topics, die
        nichts mehr senden, verdichtet und nach 73 h verworfen werden."""
        with self.lock:
            now = now_ms()
            for t in list(self.data):
                ser = self.data[t]
                self._compact_series(ser, now)
                if ser.empty():
                    del self.data[t]

    @staticmethod
    def parse_numeric(payload: str):
        s = payload.strip()
        if not s or len(s) > 40:
            return None
        try:
            f = float(s.replace(",", ".")) if s.count(",") == 1 and "." not in s else float(s)
        except ValueError:
            return None
        return f if math.isfinite(f) else None

    def update(self, topic, payload, source="remote", numeric=None):
        if numeric is None:
            numeric = self.parse_numeric(payload)
        with self.lock:
            ts = now_ms()  # bewusst INNERHALB der Sperre, siehe live_since()
            self.state[topic] = {"value": payload, "numeric": numeric, "ts": ts, "source": source}
            if numeric is not None:
                ser = self.data.get(topic)
                if ser is None:
                    ser = self.data[topic] = _Series()
                last = ser.newest_ts()
                if last is None or ts - last >= STORE_MIN_INTERVAL_MS:
                    ser.raw.append((ts, numeric))
                if ts - ser.last_compact >= COMPACT_EVERY_MS:
                    self._compact_series(ser, ts)
        return numeric

    def latest_numeric(self, topic):
        with self.lock:
            st = self.state.get(topic)
            return None if st is None else st.get("numeric")

    def get_state(self, topic):
        with self.lock:
            st = self.state.get(topic)
            return dict(st) if st else None

    def states_for(self, topics):
        with self.lock:
            return {t: dict(self.state[t]) for t in topics if t in self.state}

    def history(self, topics, since, max_points):
        out = {}
        with self.lock:
            now = now_ms()
            for t in topics:
                ser = self.data.get(t)
                if ser is None or ser.empty():
                    out[t] = []
                    continue
                seq = ser.all_points()
                i = _bisect_ts(seq, since)
                # einen Punkt vor dem Fenster mitliefern (Linie beginnt am linken Rand)
                pts = seq[max(0, i - 1):]
                out[t] = [[p[0], p[1]] for p in _decimate_minmax(pts, max_points)]
        return now, out

    def live_since(self, topics, since):
        out = {}
        with self.lock:
            now = now_ms()
            for t in topics:
                ser = self.data.get(t)
                newest = ser.newest_ts() if ser is not None else None
                if newest is None or newest <= since:
                    continue
                # Normalfall: nur die letzten Sekunden -> genuegt die feinste Stufe
                seq = list(ser.raw) if ser.raw and ser.raw[0][0] <= since else ser.all_points()
                i = _bisect_ts(seq, since + 1)
                pts = seq[i:]
                if pts:
                    out[t] = [[p[0], p[1]] for p in _decimate_minmax(pts, 2000)]
        return now, out

    def topic_list(self, limit=3000):
        with self.lock:
            items = sorted(self.state.items(), key=lambda kv: kv[0])[:limit]
            return [{"topic": t, "value": s["value"][:80], "numeric": s["numeric"] is not None,
                     "source": s["source"], "ts": s["ts"]} for t, s in items]

    def count(self):
        with self.lock:
            return len(self.state)


# ----------------------------------------------------------------------
# Virtuelle Topics
# ----------------------------------------------------------------------
class VirtualEngine:
    def __init__(self, store: TopicStore):
        self.store = store
        self.lock = threading.Lock()
        self.items = []     # [(vt, code)]
        self.by_source = {}
        self.errors = {}    # vt_id -> Fehlertext

    def rebuild(self, cfg):
        items, by_source, errors = [], {}, {}
        for vt in cfg.get("virtual_topics", []):
            try:
                code = compile_formula(vt.get("formula", ""), len(vt.get("sources", [])))
            except ValueError as e:
                errors[vt["id"]] = str(e)
                continue
            items.append((vt, code))
            for src in vt.get("sources", []):
                by_source.setdefault(src, []).append((vt, code))
        with self.lock:
            self.items, self.by_source, self.errors = items, by_source, errors
        for vt, code in items:   # sofort mit vorhandenen Werten berechnen
            self._compute(vt, code, 0)

    def on_update(self, topic, depth=0):
        if depth > 3:
            return
        with self.lock:
            targets = list(self.by_source.get(topic, []))
        for vt, code in targets:
            self._compute(vt, code, depth)

    def _compute(self, vt, code, depth):
        values = []
        for src in vt["sources"]:
            v = self.store.latest_numeric(src)
            if v is None:
                return
            values.append(v)
        try:
            result = eval_formula(code, values)
        except Exception as e:
            with self.lock:
                self.errors[vt["id"]] = "Rechenfehler: %s" % e
            return
        with self.lock:
            self.errors.pop(vt["id"], None)
        txt = ("%.6f" % result).rstrip("0").rstrip(".")
        self.store.update(vt["name"], txt, source="virtual", numeric=result)
        self.on_update(vt["name"], depth + 1)

    def error_map(self):
        with self.lock:
            return dict(self.errors)


# ----------------------------------------------------------------------
# MQTT
# ----------------------------------------------------------------------
def _make_mqtt_client(client_id: str):
    """paho-mqtt 2.x verlangt die Callback-API-Version, 1.6.x kennt sie nicht."""
    if hasattr(mqtt, "CallbackAPIVersion"):
        return mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id=client_id or "")
    return mqtt.Client(client_id=client_id or "")


def _rc_ok(rc) -> bool:
    try:
        return int(getattr(rc, "value", rc)) == 0
    except (TypeError, ValueError):
        return False


class MqttManager:
    def __init__(self, on_message):
        self._on_message_cb = on_message
        self.lock = threading.Lock()
        self.client = None
        self.connected = False
        self.last_error = ""
        self.host = ""
        self.port = 1883

    def start(self, broker: dict):
        self.stop()
        host = _str(broker.get("host"), 200)
        port = int(broker.get("port") or 1883)
        with self.lock:
            self.host, self.port = host, port
            self.connected = False
            self.last_error = "" if host else "Kein Broker eingetragen."
        if not host:
            return
        client = _make_mqtt_client(_str(broker.get("client_id"), 100))
        if broker.get("username"):
            client.username_pw_set(broker.get("username"), broker.get("password") or None)
        client.on_connect = self._on_connect
        client.on_disconnect = self._on_disconnect
        client.on_message = self._on_message
        client.reconnect_delay_set(min_delay=1, max_delay=30)
        try:
            client.connect_async(host, port, 60)
            client.loop_start()
        except Exception as e:
            with self.lock:
                self.last_error = "Verbindung fehlgeschlagen: %s" % e
            print("[MQTT]", self.last_error)
            return
        with self.lock:
            self.client = client
        print("[MQTT] Verbinde mit %s:%d ..." % (host, port))

    def stop(self):
        with self.lock:
            client, self.client = self.client, None
            self.connected = False
        if client is not None:
            try:
                client.disconnect()
            except Exception:
                pass
            try:
                client.loop_stop()
            except Exception:
                pass

    def _on_connect(self, client, userdata, flags, rc, *args):
        if _rc_ok(rc):
            with self.lock:
                self.connected = True
                self.last_error = ""
            client.subscribe("#")
            print("[MQTT] Verbunden, abonniere '#'.")
        else:
            with self.lock:
                self.connected = False
                self.last_error = "Broker lehnt Verbindung ab (Code %s) - Benutzername/Passwort prüfen." % rc
            print("[MQTT]", self.last_error)

    def _on_disconnect(self, client, userdata, *args):
        with self.lock:
            if self.client is client:
                self.connected = False
                if not self.last_error:
                    self.last_error = "Verbindung getrennt - neuer Versuch läuft automatisch."

    def _on_message(self, client, userdata, msg):
        try:
            self._on_message_cb(msg.topic, msg.payload)
        except Exception as e:
            print("[MQTT] Fehler bei Nachricht auf %s: %s" % (msg.topic, e))

    def publish(self, topic, payload, retain=False):
        with self.lock:
            client, ok = self.client, self.connected
        if client is None or not ok:
            raise RuntimeError("Nicht mit dem MQTT-Broker verbunden.")
        info = client.publish(topic, payload, qos=0, retain=bool(retain))
        if not _rc_ok(info.rc):
            raise RuntimeError("Senden fehlgeschlagen (Code %s)." % info.rc)

    def status(self):
        with self.lock:
            return {"connected": self.connected, "host": self.host, "port": self.port,
                    "error": self.last_error}


# ----------------------------------------------------------------------
# Internet-Topics (v2.1.0)
# ----------------------------------------------------------------------
# Quellen (kostenlos, ohne Konto/API-Schluessel):
#   Wetter ....... Open-Meteo (open-meteo.com, CC BY 4.0)
#   Strompreis ... Energy-Charts / Fraunhofer ISE (EPEX Day-Ahead, EUR/MWh),
#                  Ersatz fuer DE-LU/AT: aWATTar (nur aktueller Preis)
# Die URLs lassen sich fuer Tests per Umgebungsvariable umbiegen.
URL_FORECAST = os.environ.get("MQTTDASH_URL_FORECAST", "https://api.open-meteo.com/v1/forecast")
URL_GEOCODE = os.environ.get("MQTTDASH_URL_GEOCODE", "https://geocoding-api.open-meteo.com/v1/search")
URL_PRICE = os.environ.get("MQTTDASH_URL_PRICE", "https://api.energy-charts.info/price")
URL_AWATTAR = {
    "DE-LU": os.environ.get("MQTTDASH_URL_AWATTAR_DE", "https://api.awattar.de/v1/marketdata"),
    "AT": os.environ.get("MQTTDASH_URL_AWATTAR_AT", "https://api.awattar.at/v1/marketdata"),
}

# Alle Zonen liegen in MEZ/MESZ (wichtig fuer "heute" bei Min/Max/Mittel)
PRICE_ZONES = [
    ("DE-LU", "Deutschland / Luxemburg"), ("AT", "Österreich"), ("CH", "Schweiz"),
    ("NL", "Niederlande"), ("BE", "Belgien"), ("FR", "Frankreich"),
    ("DK1", "Dänemark West (DK1)"), ("DK2", "Dänemark Ost (DK2)"), ("PL", "Polen"),
    ("CZ", "Tschechien"), ("SI", "Slowenien"), ("HU", "Ungarn"),
    ("IT-North", "Italien Nord"), ("SE4", "Schweden SE4"), ("NO2", "Norwegen NO2"),
]
PRICE_ZONE_IDS = [z for z, _ in PRICE_ZONES]
WEATHER_FIELDS = {   # Schluessel -> (Open-Meteo-Feld, Einheit, Nachkommastellen)
    "temperature": ("temperature_2m", "°C", 1),
    "apparent": ("apparent_temperature", "°C", 1),
    "humidity": ("relative_humidity_2m", "%", 0),
    "wind": ("wind_speed_10m", "km/h", 1),
    # v2.3.0: Globalstrahlung (GHI) auf die horizontale Flaeche, Mittel der
    # vorangegangenen 15 min bzw. Stunde (je nach Wettermodell am Ort)
    "radiation": ("shortwave_radiation", "W/m²", 0),
}
PRICE_KEYS = ("current", "min", "max", "avg", "total")
WEATHER_INTERVALS = (5, 10, 15, 30, 60)
PRICE_REFRESH_MS = 60 * 60 * 1000       # Preise stuendlich neu laden
PRICE_MIN_GAP_MS = 60 * 1000            # Energy-Charts erlaubt 2 Abrufe/min
RETRY_MS = 5 * 60 * 1000
EMIT_EVERY_MS = 60 * 1000               # Werte lokal jede Minute fortschreiben
REPUBLISH_MS = 10 * 60 * 1000           # unveraenderte Werte spaetestens alle 10 min erneut senden


def _clean_sub_topic(v, fallback):
    t = _str(v, 200).strip("/")
    while "//" in t:
        t = t.replace("//", "/")
    return t or fallback


def _topic_ok(t):
    return bool(t) and "#" not in t and "+" not in t and len(t) <= 250


def join_topic(base, sub):
    base = (base or "").strip("/")
    return "%s/%s" % (base, sub) if base else sub


def clean_internet(data, strict=True):
    """Prueft/vervollstaendigt den Internet-Bereich der Konfiguration.
    strict=False (beim Laden): fehlende/kaputte Felder still durch Standardwerte ersetzen."""
    d = data if isinstance(data, dict) else {}
    out = copy.deepcopy(INTERNET_DEFAULT)
    base = _str(d.get("base_topic", out["base_topic"]), 200).strip("/")
    if base and not _topic_ok(base):
        if strict:
            raise ValueError("Basis-Topic darf keine Platzhalter (# oder +) enthalten.")
        base = INTERNET_DEFAULT["base_topic"]
    out["base_topic"] = base
    out["publish"] = bool(d.get("publish", out["publish"]))
    out["retain"] = bool(d.get("retain", out["retain"]))

    w_in = d.get("weather") if isinstance(d.get("weather"), dict) else {}
    w = out["weather"]
    w["enabled"] = bool(w_in.get("enabled", False))
    w["location"] = _str(w_in.get("location"), 120)
    try:
        lat = _float_or_none(w_in.get("latitude"))
        lon = _float_or_none(w_in.get("longitude"))
    except ValueError:
        lat = lon = None
    if lat is not None and not -90 <= lat <= 90:
        lat = None
    if lon is not None and not -180 <= lon <= 180:
        lon = None
    w["latitude"], w["longitude"] = lat, lon
    try:
        iv = int(w_in.get("interval_min", 10))
    except (TypeError, ValueError):
        iv = 10
    w["interval_min"] = iv if iv in WEATHER_INTERVALS else 10
    if strict and w["enabled"] and (lat is None or lon is None):
        raise ValueError("Für das Wetter bitte zuerst einen Ort suchen und auswählen.")

    p_in = d.get("price") if isinstance(d.get("price"), dict) else {}
    p = out["price"]
    p["enabled"] = bool(p_in.get("enabled", False))
    zone = _str(p_in.get("zone"), 20) or "DE-LU"
    if zone not in PRICE_ZONE_IDS:
        if strict:
            raise ValueError("Unbekannte Gebotszone '%s'." % zone)
        zone = "DE-LU"
    p["zone"] = zone
    p["unit"] = "eur_mwh" if p_in.get("unit") == "eur_mwh" else "ct_kwh"
    for key, lo, hi, dflt in (("surcharge_ct", -100.0, 500.0, 0.0), ("vat_pct", 0.0, 100.0, 19.0)):
        try:
            v = _float_or_none(p_in.get(key))
        except ValueError:
            if strict:
                raise ValueError("%s ist keine Zahl." % ("Aufschlag" if key == "surcharge_ct" else "MwSt"))
            v = None
        if v is None:
            v = dflt
        if not lo <= v <= hi:
            if strict:
                raise ValueError("%s außerhalb des erlaubten Bereichs (%g bis %g)." %
                                 ("Aufschlag" if key == "surcharge_ct" else "MwSt", lo, hi))
            v = dflt
        p[key] = v

    used = {}
    for sect, keys in (("weather", list(WEATHER_FIELDS)), ("price", list(PRICE_KEYS))):
        vin = (d.get(sect) or {}).get("values") if isinstance(d.get(sect), dict) else None
        vin = vin if isinstance(vin, dict) else {}
        for k in keys:
            item_in = vin.get(k) if isinstance(vin.get(k), dict) else {}
            item = out[sect]["values"][k]
            item["enabled"] = bool(item_in.get("enabled", item["enabled"]))
            sub = _clean_sub_topic(item_in.get("topic"), item["topic"])
            if not _topic_ok(sub):
                if strict:
                    raise ValueError("Topic '%s' darf keine Platzhalter (# oder +) enthalten." % sub)
                sub = INTERNET_DEFAULT[sect]["values"][k]["topic"]
            item["topic"] = sub
            if item["enabled"] and out[sect]["enabled"]:
                full = join_topic(base, sub)
                if strict and full in used:
                    raise ValueError("Das Topic '%s' ist doppelt vergeben." % full)
                used[full] = k
    return out


# --- HTTP -------------------------------------------------------------
_SSL_CTX = None


def _ssl_context():
    """Zertifikate bevorzugt aus dem mitgelieferten certifi-Paket - damit klappt
    HTTPS auch auf dem Brume 2 ohne ca-bundle und in der macOS-App."""
    global _SSL_CTX
    if _SSL_CTX is None:
        import ssl
        try:
            import certifi
            _SSL_CTX = ssl.create_default_context(cafile=certifi.where())
        except Exception:
            _SSL_CTX = ssl.create_default_context()
    return _SSL_CTX


def http_get_json(url, params=None, timeout=15):
    import urllib.request
    import urllib.error
    import urllib.parse
    import ssl
    if params:
        url = url + ("&" if "?" in url else "?") + urllib.parse.urlencode(params)
    req = urllib.request.Request(url, headers={
        "User-Agent": "MQTT-Dashboard-MK4/%s" % APP_VERSION, "Accept": "application/json"})
    host = urllib.parse.urlparse(url).netloc
    try:
        ctx = _ssl_context() if url.startswith("https:") else None
        with urllib.request.urlopen(req, timeout=timeout, context=ctx) as resp:
            body = resp.read(4 * 1024 * 1024)
    except urllib.error.HTTPError as e:
        if e.code == 429:
            raise RuntimeError("%s: zu viele Anfragen (HTTP 429) - nächster Versuch später." % host)
        raise RuntimeError("%s antwortet mit HTTP %d." % (host, e.code))
    except urllib.error.URLError as e:
        reason = e.reason
        if isinstance(reason, ssl.SSLError) or "CERTIFICATE" in str(reason).upper():
            raise RuntimeError("%s: Zertifikat konnte nicht geprüft werden (%s)." % (host, reason))
        raise RuntimeError("%s nicht erreichbar (%s) - besteht eine Internetverbindung?" % (host, reason))
    except socket.timeout:
        raise RuntimeError("%s: Zeitüberschreitung nach %d s." % (host, timeout))
    except OSError as e:
        raise RuntimeError("%s nicht erreichbar (%s)." % (host, e))
    try:
        return json.loads(body.decode("utf-8"))
    except (UnicodeDecodeError, ValueError):
        raise RuntimeError("%s lieferte keine gültigen Daten." % host)


# --- Zeit: MEZ/MESZ ohne zoneinfo (fehlt unter Windows/OpenWrt oft) ----
def _last_sunday_utc(year, month):
    import calendar
    last = calendar.monthrange(year, month)[1]
    wd = calendar.weekday(year, month, last)          # Mo=0 .. So=6
    day = last - ((wd - 6) % 7)
    return calendar.timegm((year, month, day, 1, 0, 0)) * 1000   # 01:00 UTC


def cet_offset_ms(ts_ms):
    y = time.gmtime(ts_ms / 1000.0).tm_year
    if _last_sunday_utc(y, 3) <= ts_ms < _last_sunday_utc(y, 10):
        return 2 * 3600 * 1000
    return 3600 * 1000


def cet_day(ts_ms):
    return (ts_ms + cet_offset_ms(ts_ms)) // 86400000


# --- Auswertung der Antworten -----------------------------------------
def _parse_iso_ms(s):
    from datetime import datetime
    s = str(s).strip().replace("Z", "+00:00")
    return int(datetime.fromisoformat(s).timestamp() * 1000)


def parse_energy_charts(d):
    """Liefert [(start_ms, eur_mwh)], sortiert. Versteht das bekannte Format
    (unix_seconds + price) und das neuere v2-Format (data[].timestamp/values)."""
    pts = []
    if isinstance(d, dict) and isinstance(d.get("unix_seconds"), list) and isinstance(d.get("price"), list):
        factor = 1.0
        unit = str(d.get("unit") or "").lower().replace(" ", "")
        if "kwh" in unit and "mwh" not in unit:
            factor = 1000.0 if "ct" not in unit else 10.0
        for ts, pr in zip(d["unix_seconds"], d["price"]):
            if isinstance(ts, (int, float)) and isinstance(pr, (int, float)) and math.isfinite(pr):
                pts.append((int(ts) * 1000, float(pr) * factor))
    elif isinstance(d, dict) and isinstance(d.get("data"), list):
        for rec in d["data"]:
            if not isinstance(rec, dict):
                continue
            vals = rec.get("values")
            val = None
            if isinstance(vals, dict):
                for v in vals.values():
                    if isinstance(v, (int, float)) and math.isfinite(v):
                        val = float(v)
                        break
            elif isinstance(vals, (int, float)):
                val = float(vals)
            if val is None or not rec.get("timestamp"):
                continue
            try:
                pts.append((_parse_iso_ms(rec["timestamp"]), val))
            except (ValueError, TypeError):
                continue
    pts.sort()
    return pts


def parse_awattar(d):
    pts, ends = [], []
    for rec in (d.get("data") if isinstance(d, dict) else None) or []:
        try:
            pts.append((int(rec["start_timestamp"]), float(rec["marketprice"])))
            ends.append(int(rec["end_timestamp"]) - int(rec["start_timestamp"]))
        except (KeyError, TypeError, ValueError):
            continue
    pts.sort()
    return pts, (min(ends) if ends else 3600 * 1000)


def _interval_of(pts):
    diffs = sorted(b[0] - a[0] for a, b in zip(pts, pts[1:]) if b[0] > a[0])
    return diffs[len(diffs) // 2] if diffs else 3600 * 1000


class InternetManager:
    def __init__(self):
        self.lock = threading.Lock()
        self.wake = threading.Event()
        self.cfg = copy.deepcopy(INTERNET_DEFAULT)
        self.own_topics = set()
        self.published = {}      # topic -> (text, ts)
        self.thread = None
        self.w = {"next": 0, "last_ok": 0, "error": "", "data": {}}
        self.p = {"next": 0, "last_try": 0, "last_ok": 0, "error": "", "source": "",
                  "series": [], "interval": 0, "stats_ok": False, "zone": ""}
        self.last_emit = 0
        self.values = {}         # (sect, key) -> {text, unit, topic}
        self._emitted = set()

    # -- Steuerung --
    def configure(self, cfg_internet):
        with self.lock:
            old = self.cfg
            self.cfg = copy.deepcopy(cfg_internet)
            ow, nw = old["weather"], self.cfg["weather"]
            if (ow["latitude"], ow["longitude"], ow["enabled"]) != (nw["latitude"], nw["longitude"], nw["enabled"]):
                self.w.update({"next": 0, "data": {}, "error": "", "last_ok": 0})
            if self.cfg["price"]["zone"] != self.p["zone"] or not old["price"]["enabled"]:
                self.p.update({"next": 0, "series": [], "error": "", "last_ok": 0, "source": ""})
            self.values = {}
            self.own_topics = self._topics_locked()
            self.published = {}
            self.last_emit = 0
        self.wake.set()

    def refresh_now(self):
        with self.lock:
            self.w["next"] = 0
            self.p["next"] = 0
            self.p["last_try"] = min(self.p["last_try"], now_ms() - PRICE_MIN_GAP_MS)
        self.wake.set()

    def start(self):
        if self.thread is None:
            self.thread = threading.Thread(target=self._run, name="internet-topics", daemon=True)
            self.thread.start()

    def is_own(self, topic):
        return topic in self.own_topics

    def _topics_locked(self):
        c, out = self.cfg, set()
        for sect in ("weather", "price"):
            if c[sect]["enabled"]:
                for k, it in c[sect]["values"].items():
                    if it["enabled"]:
                        out.add(join_topic(c["base_topic"], it["topic"]))
        return out

    # -- Hauptschleife --
    def _run(self):
        while True:
            self.wake.wait(5)
            self.wake.clear()
            try:
                self._tick()
            except Exception as e:      # darf den Thread nie beenden
                print("[Internet] Fehler:", e)

    def _tick(self):
        now = now_ms()
        with self.lock:
            c = copy.deepcopy(self.cfg)
        fetched = False
        w = c["weather"]
        if w["enabled"] and w["latitude"] is not None and now >= self.w["next"]:
            self._fetch_weather(w)
            fetched = True
        pc = c["price"]
        if pc["enabled"]:
            ser = self.p["series"]
            outdated = not ser or now >= ser[-1][0] + self.p["interval"]
            due = now >= self.p["next"] or outdated
            if due and now - self.p["last_try"] >= PRICE_MIN_GAP_MS and \
                    (now >= self.p["next"] or not self.p["error"]):
                self._fetch_price(pc["zone"])
                fetched = True
        if fetched or now - self.last_emit >= EMIT_EVERY_MS:
            self._emit_all(c, now)
            self.last_emit = now

    def _fetch_weather(self, w):
        now = now_ms()
        fields = ",".join(f for f, _, _ in WEATHER_FIELDS.values())
        try:
            d = http_get_json(URL_FORECAST, {
                "latitude": "%.4f" % w["latitude"], "longitude": "%.4f" % w["longitude"],
                "current": fields, "wind_speed_unit": "kmh", "timezone": "auto"})
            cur = d.get("current") if isinstance(d, dict) else None
            if not isinstance(cur, dict):
                raise RuntimeError("Open-Meteo lieferte keine aktuellen Werte.")
            data = {}
            for k, (f, _, _) in WEATHER_FIELDS.items():
                v = cur.get(f)
                if isinstance(v, (int, float)) and math.isfinite(v):
                    data[k] = float(v)
            if not data:
                raise RuntimeError("Open-Meteo lieferte keine aktuellen Werte.")
            with self.lock:
                self.w.update({"data": data, "last_ok": now, "error": "",
                               "next": now + w["interval_min"] * 60000})
        except RuntimeError as e:
            with self.lock:
                self.w.update({"error": str(e), "next": now + min(RETRY_MS, w["interval_min"] * 60000)})
            print("[Internet] Wetter:", e)

    def _fetch_price(self, zone):
        now = now_ms()
        self.p["last_try"] = now
        errors = []
        series, interval, source, stats_ok = None, 0, "", False
        try:
            pts = parse_energy_charts(http_get_json(URL_PRICE, {"bzn": zone}))
            if not pts:
                raise RuntimeError("Energy-Charts lieferte keine Preise.")
            interval = _interval_of(pts)
            if not any(ts <= now < ts + interval for ts, _ in pts):
                raise RuntimeError("Energy-Charts: kein Preis für den aktuellen Zeitraum.")
            series, source, stats_ok = pts, "Energy-Charts", True
        except RuntimeError as e:
            errors.append(str(e))
        if series is None and zone in URL_AWATTAR:
            try:
                pts, interval = parse_awattar(http_get_json(URL_AWATTAR[zone]))
                if not any(ts <= now < ts + interval for ts, _ in pts):
                    raise RuntimeError("aWATTar: kein Preis für den aktuellen Zeitraum.")
                series, source = pts, "aWATTar (Ersatz)"
            except RuntimeError as e:
                errors.append(str(e))
        with self.lock:
            if series is not None:
                self.p.update({"series": series, "interval": interval, "source": source, "zone": zone,
                               "stats_ok": stats_ok, "last_ok": now, "error": "",
                               "next": now + PRICE_REFRESH_MS})
            else:
                self.p.update({"error": " / ".join(errors), "next": now + RETRY_MS, "zone": zone})
        for e in errors:
            print("[Internet] Strompreis:", e)

    # -- Werte erzeugen und senden --
    def _emit(self, c, sect, key, value, unit, decimals, now):
        item = c[sect]["values"][key]
        if not item["enabled"]:
            return
        topic = join_topic(c["base_topic"], item["topic"])
        txt = ("%.*f" % (decimals, value)) if decimals > 0 else str(int(round(value)))
        store.update(topic, txt, source="internet", numeric=float(txt))
        virtual.on_update(topic)
        with self.lock:
            self.values[(sect, key)] = {"text": txt, "unit": unit, "topic": topic}
        self._emitted.add((sect, key))
        if c["publish"]:
            last = self.published.get(topic)
            if last is None or last[0] != txt or now - last[1] >= REPUBLISH_MS:
                try:
                    mqtt_manager.publish(topic, txt, retain=c["retain"])
                    self.published[topic] = (txt, now)
                except RuntimeError:
                    pass      # Broker getrennt -> beim naechsten Durchlauf erneut

    def _emit_all(self, c, now):
        self._emitted = set()
        try:
            self._emit_all_inner(c, now)
        finally:
            with self.lock:   # nicht mehr erzeugte Werte (z. B. veraltet) nicht mehr anzeigen
                for k in list(self.values):
                    if k not in self._emitted:
                        del self.values[k]

    def _emit_all_inner(self, c, now):
        w = c["weather"]
        if w["enabled"] and self.w["data"] and now - self.w["last_ok"] <= (3 * w["interval_min"] + 10) * 60000:
            for k, v in self.w["data"].items():
                _, unit, dec = WEATHER_FIELDS[k]
                self._emit(c, "weather", k, v, unit, dec, now)
        pc = c["price"]
        ser, iv = self.p["series"], self.p["interval"]
        if pc["enabled"] and ser and pc["zone"] == self.p["zone"]:
            cur = next((pr for ts, pr in ser if ts <= now < ts + iv), None)
            ct = pc["unit"] == "ct_kwh"
            conv = (lambda eur_mwh: eur_mwh / 10.0) if ct else (lambda eur_mwh: eur_mwh)
            unit = "ct/kWh" if ct else "€/MWh"
            dec = 2 if ct else 1
            if cur is not None:
                self._emit(c, "price", "current", conv(cur), unit, dec, now)
                total = (cur / 10.0 + pc["surcharge_ct"]) * (1 + pc["vat_pct"] / 100.0)
                self._emit(c, "price", "total", total, "ct/kWh", 2, now)
            if self.p["stats_ok"]:
                day = cet_day(now)
                today = [pr for ts, pr in ser if cet_day(ts) == day]
                if today:
                    self._emit(c, "price", "min", conv(min(today)), unit, dec, now)
                    self._emit(c, "price", "max", conv(max(today)), unit, dec, now)
                    self._emit(c, "price", "avg", conv(sum(today) / len(today)), unit, dec, now)

    def status(self):
        with self.lock:
            c = self.cfg
            vals = {"weather": {}, "price": {}}
            for (sect, key), v in self.values.items():
                vals[sect][key] = dict(v)
            return {
                "weather": {"enabled": c["weather"]["enabled"], "error": self.w["error"],
                            "last_ok": self.w["last_ok"] or None, "location": c["weather"]["location"],
                            "values": vals["weather"]},
                "price": {"enabled": c["price"]["enabled"], "error": self.p["error"],
                          "last_ok": self.p["last_ok"] or None, "source": self.p["source"],
                          "interval_min": int(self.p["interval"] / 60000) if self.p["interval"] else None,
                          "stats_ok": self.p["stats_ok"], "values": vals["price"]},
            }


# ----------------------------------------------------------------------
# Zusammenbau
# ----------------------------------------------------------------------
config = ConfigStore(CONFIG_PATH, LEGACY_CONFIG_PATH)
store = TopicStore()
virtual = VirtualEngine(store)
_pending_self = {}           # topic -> (payload, ablauf)
_pending_lock = threading.Lock()


internet = InternetManager()


def handle_mqtt_message(topic, payload_bytes):
    if internet.is_own(topic):
        # eigenes Internet-Topic kommt vom Broker zurueck -> lokaler Wert ist massgeblich
        return
    try:
        payload = payload_bytes.decode("utf-8")
    except UnicodeDecodeError:
        payload = payload_bytes.decode("latin-1", "replace")
    source = "remote"
    with _pending_lock:
        pend = _pending_self.get(topic)
        if pend and pend[0] == payload and pend[1] >= time.time():
            source = "self"
            _pending_self.pop(topic, None)
    store.update(topic, payload, source=source)
    virtual.on_update(topic)


mqtt_manager = MqttManager(handle_mqtt_message)


def _public_config(cfg: dict) -> dict:
    cfg = copy.deepcopy(cfg)
    cfg["broker"]["password_set"] = bool(cfg["broker"].get("password"))
    cfg["broker"]["password"] = ""
    return cfg


def _err(msg, code=400):
    return jsonify({"error": msg}), code


# ----------------------------------------------------------------------
# REST-API
# ----------------------------------------------------------------------
@app.route("/api/version", methods=["GET"])
def api_version():
    return jsonify({"version": APP_VERSION})


@app.route("/api/config", methods=["GET"])
def api_config():
    out = _public_config(config.snapshot())
    out["version"] = APP_VERSION
    out["migrated_from_legacy"] = config.migrated_from_legacy
    out["range_choices_h"] = RANGE_CHOICES_H
    out["price_zones"] = PRICE_ZONES
    out["weather_intervals"] = WEATHER_INTERVALS
    return jsonify(out)


@app.route("/api/config/download", methods=["GET"])
def api_config_download():
    """v2.0.4: aktuelle Konfiguration als Datei herunterladen. Format = config.json,
    die Datei kann eine config.json also direkt ersetzen. Das Broker-Passwort
    ist nur enthalten, wenn ausdruecklich angefordert (?password=1)."""
    cfg = config.snapshot()
    with_pw = request.args.get("password") == "1"
    if not with_pw:
        cfg["broker"]["password"] = ""
    body = json.dumps(cfg, indent=2, ensure_ascii=False) + "\n"
    fname = "mqtt-dashboard-mk4-config_%s.json" % time.strftime("%Y-%m-%d_%H%M")
    resp = Response(body, mimetype="application/json; charset=utf-8")
    resp.headers["Content-Disposition"] = 'attachment; filename="%s"' % fname
    resp.headers["Cache-Control"] = "no-store"
    return resp


def _prune_backups(keep=5):
    folder = os.path.dirname(CONFIG_PATH)
    prefix = os.path.basename(CONFIG_PATH) + ".vor-import-"
    try:
        files = sorted(f for f in os.listdir(folder) if f.startswith(prefix))
    except OSError:
        return
    for f in files[:-keep]:
        try:
            os.remove(os.path.join(folder, f))
        except OSError:
            pass


@app.route("/api/config/upload", methods=["POST"])
def api_config_upload():
    """v2.0.5: Konfiguration hochladen. Mit dry_run=true nur pruefen und eine
    Zusammenfassung liefern (Vorschau im Browser), sonst uebernehmen. Die
    bisherige config.json wird vorher als config.json.vor-import-<Zeit>
    gesichert (die letzten 5 Sicherungen bleiben erhalten)."""
    data = request.get_json(silent=True)
    if not isinstance(data, dict) or "config" not in data:
        return _err("Ungültige Anfrage.")
    current = config.snapshot()
    try:
        new, warnings, info = import_config(data["config"], current)
    except ValueError as e:
        return _err(str(e))
    summary = {c: len(new[c]) for c in COLLECTIONS}
    result = {"summary": summary, "warnings": warnings, "legacy": info["legacy"],
              "password_kept": info["password_kept"], "internet_kept": info["internet_kept"],
              "broker_host": new["broker"]["host"],
              "title": new["title"],
              "restart_required": new["server"]["port"] != current["server"]["port"],
              "port": new["server"]["port"]}
    if data.get("dry_run"):
        return jsonify(dict(result, dry_run=True))
    backup = "%s.vor-import-%s" % (CONFIG_PATH, time.strftime("%Y%m%d-%H%M%S"))
    with config.lock:
        try:
            with open(backup, "w", encoding="utf-8") as f:
                json.dump(config.cfg, f, indent=2, ensure_ascii=False)
        except OSError as e:
            return _err("Sicherung der bisherigen Konfiguration fehlgeschlagen: %s" % e, 500)
        config.cfg = new
        config.migrated_from_legacy = False
        config.save()
    _prune_backups()
    broker_changed = any(new["broker"].get(k) != current["broker"].get(k)
                         for k in ("host", "port", "username", "password", "client_id"))
    if broker_changed:
        mqtt_manager.start(new["broker"])
    virtual.rebuild(config.snapshot())
    internet.configure(new["internet"])
    print("[Config] Konfiguration hochgeladen und uebernommen (Sicherung: %s)" % backup)
    return jsonify(dict(result, ok=True, backup=os.path.basename(backup), broker_changed=broker_changed))


@app.errorhandler(413)
def _too_large(e):
    return _err("Datei zu groß (max. 5 MB).", 413)


@app.route("/api/settings", methods=["PUT"])
def api_settings():
    data = request.get_json(silent=True) or {}
    title = _str(data.get("title"), 60) or DEFAULT_CONFIG["title"]
    try:
        port = int(data.get("port"))
    except (TypeError, ValueError):
        return _err("Port muss eine Zahl sein.")
    if not (1 <= port <= 65535):
        return _err("Port muss zwischen 1 und 65535 liegen.")
    try:
        rng = int(data.get("default_range_h") or 24)
    except (TypeError, ValueError):
        rng = 24
    if rng not in RANGE_CHOICES_H:
        rng = 24
    with config.lock:
        old_port = config.cfg["server"]["port"]
        config.cfg["title"] = title
        config.cfg["server"]["port"] = port
        config.cfg["default_range_h"] = rng
        config.save()
    return jsonify({"ok": True, "restart_required": port != old_port, "port": port})


@app.route("/api/broker", methods=["PUT"])
def api_broker():
    data = request.get_json(silent=True) or {}
    host = _str(data.get("host"), 200)
    try:
        port = int(data.get("port") or 1883)
    except (TypeError, ValueError):
        return _err("Broker-Port muss eine Zahl sein.")
    if not (1 <= port <= 65535):
        return _err("Broker-Port muss zwischen 1 und 65535 liegen.")
    with config.lock:
        b = config.cfg["broker"]
        b["host"] = host
        b["port"] = port
        b["username"] = _str(data.get("username"), 200)
        if data.get("clear_password"):
            b["password"] = ""
        elif data.get("password"):
            b["password"] = str(data.get("password"))[:200]
        b["client_id"] = _str(data.get("client_id"), 100)
        config.save()
        broker = dict(b)
    mqtt_manager.start(broker)
    return jsonify({"ok": True})


@app.route("/api/status", methods=["GET"])
def api_status():
    cfg = config.snapshot()
    errors = virtual.error_map()
    vstate = {}
    for vt in cfg["virtual_topics"]:
        st = store.get_state(vt["name"])
        vstate[vt["id"]] = {"value": st["value"] if st else None, "error": errors.get(vt["id"])}
    return jsonify({"broker": mqtt_manager.status(), "topic_count": store.count(),
                    "virtual": vstate, "internet": internet.status(), "now": now_ms()})


@app.route("/api/internet", methods=["PUT"])
def api_internet_save():
    data = request.get_json(silent=True) or {}
    try:
        clean = clean_internet(data, strict=True)
    except ValueError as e:
        return _err(str(e))
    with config.lock:
        config.cfg["internet"] = clean
        config.save()
    internet.configure(clean)
    return jsonify({"ok": True, "internet": clean})


@app.route("/api/internet/refresh", methods=["POST"])
def api_internet_refresh():
    internet.refresh_now()
    return jsonify({"ok": True})


@app.route("/api/internet/geocode", methods=["GET"])
def api_internet_geocode():
    name = _str(request.args.get("name"), 100)
    if len(name) < 2:
        return _err("Bitte mindestens zwei Zeichen für den Ort eingeben.")
    try:
        d = http_get_json(URL_GEOCODE, {"name": name, "count": 8, "language": "de", "format": "json"})
    except RuntimeError as e:
        return _err(str(e), 502)
    out = []
    for r in (d.get("results") if isinstance(d, dict) else None) or []:
        try:
            lat, lon = float(r["latitude"]), float(r["longitude"])
        except (KeyError, TypeError, ValueError):
            continue
        parts = [r.get("name") or ""]
        for k in ("admin2", "admin1", "country"):
            if r.get(k) and r.get(k) not in parts:
                parts.append(r[k])
        if r.get("postcodes"):
            parts[0] = "%s (%s)" % (parts[0], r["postcodes"][0])
        out.append({"label": ", ".join(p for p in parts if p), "name": r.get("name") or "",
                    "latitude": round(lat, 4), "longitude": round(lon, 4)})
    return jsonify({"results": out})


@app.route("/api/topics", methods=["GET"])
def api_topics():
    return jsonify(store.topic_list())


@app.route("/api/history", methods=["POST"])
def api_history():
    data = request.get_json(silent=True) or {}
    topics = [str(t) for t in (data.get("topics") or [])][:500]
    chart_topics = [str(t) for t in (data.get("chart_topics") or [])][:200]
    try:
        rel = int(data.get("range_ms") or 24 * 3600 * 1000)
    except (TypeError, ValueError):
        rel = 24 * 3600 * 1000
    rel = max(60000, min(rel, MAX_RANGE_H * 3600 * 1000))
    try:
        max_points = int(data.get("max_points") or MAX_SEND_POINTS)
    except (TypeError, ValueError):
        max_points = MAX_SEND_POINTS
    max_points = max(100, min(max_points, 5000))
    now, points = store.history(chart_topics, now_ms() - rel, max_points)
    return jsonify({"now": now, "points": points, "states": store.states_for(topics),
                    "connected": mqtt_manager.status()["connected"]})


@app.route("/api/live", methods=["POST"])
def api_live():
    data = request.get_json(silent=True) or {}
    topics = [str(t) for t in (data.get("topics") or [])][:500]
    chart_topics = [str(t) for t in (data.get("chart_topics") or [])][:200]
    try:
        since = int(data.get("since") or 0)
    except (TypeError, ValueError):
        since = 0
    now, points = store.live_since(chart_topics, since)
    st = mqtt_manager.status()
    return jsonify({"now": now, "points": points, "states": store.states_for(topics),
                    "connected": st["connected"], "broker": st})


@app.route("/api/publish", methods=["POST"])
def api_publish():
    data = request.get_json(silent=True) or {}
    topic = _str(data.get("topic"), 300)
    if not topic:
        return _err("Topic fehlt.")
    payload = "" if data.get("payload") is None else str(data.get("payload"))[:1000]
    with _pending_lock:
        _pending_self[topic] = (payload, time.time() + SELF_PUBLISH_WINDOW_S)
    try:
        mqtt_manager.publish(topic, payload, retain=bool(data.get("retain")))
    except RuntimeError as e:
        return _err(str(e), 503)
    return jsonify({"ok": True})


@app.route("/api/virtual_topics/test", methods=["POST"])
def api_virtual_test():
    data = request.get_json(silent=True) or {}
    sources = [_str(s, 300) for s in (data.get("sources") or []) if _str(s, 300)]
    if not sources:
        return _err("Bitte mindestens ein Quell-Topic angeben.")
    if len(sources) > len(VAR_NAMES):
        return _err("Maximal %d Quell-Topics." % len(VAR_NAMES))
    try:
        code = compile_formula(data.get("formula"), len(sources))
    except ValueError as e:
        return _err(str(e))
    values = []
    for i, s in enumerate(sources):
        v = store.latest_numeric(s)
        if v is None:
            return _err("Für %s = '%s' liegt noch kein Zahlenwert vor." % (VAR_NAMES[i], s))
        values.append(v)
    try:
        result = eval_formula(code, values)
    except Exception as e:
        return _err("Rechenfehler: %s" % e)
    return jsonify({"value": result, "inputs": dict(zip(VAR_NAMES, values))})


def _check_collection(coll):
    return coll in COLLECTIONS


def _after_change(coll):
    if coll == "virtual_topics":
        virtual.rebuild(config.snapshot())


@app.route("/api/<coll>", methods=["POST"])
def api_create(coll):
    if not _check_collection(coll):
        return _err("Unbekannter Bereich.", 404)
    data = request.get_json(silent=True) or {}
    with config.lock:
        try:
            item = VALIDATORS[coll](data, config.cfg)
        except ValueError as e:
            return _err(str(e))
        item = dict({"id": new_id(ID_PREFIX[coll])}, **item)
        items = config.cfg[coll]
        item["order"] = (max([i.get("order", 0) for i in items]) + 1) if items else 0
        items.append(item)
        config.save()
    _after_change(coll)
    return jsonify(item), 201


@app.route("/api/<coll>/<item_id>", methods=["PUT"])
def api_update(coll, item_id):
    if not _check_collection(coll):
        return _err("Unbekannter Bereich.", 404)
    data = request.get_json(silent=True) or {}
    with config.lock:
        items = config.cfg[coll]
        idx = next((i for i, it in enumerate(items) if it["id"] == item_id), None)
        if idx is None:
            return _err("Eintrag nicht gefunden (evtl. inzwischen gelöscht).", 404)
        try:
            clean = VALIDATORS[coll](data, config.cfg, item_id)
        except ValueError as e:
            return _err(str(e))
        item = dict({"id": item_id}, **clean)
        item["order"] = items[idx].get("order", idx)
        items[idx] = item
        config.save()
    _after_change(coll)
    return jsonify(item)


@app.route("/api/<coll>/<item_id>", methods=["DELETE"])
def api_delete(coll, item_id):
    if not _check_collection(coll):
        return _err("Unbekannter Bereich.", 404)
    with config.lock:
        before = len(config.cfg[coll])
        config.cfg[coll] = [it for it in config.cfg[coll] if it["id"] != item_id]
        if len(config.cfg[coll]) == before:
            return _err("Eintrag nicht gefunden.", 404)
        if coll == "groups":
            # Gruppe loeschen loescht KEINE Diagramme/Elemente - sie landen unter "Ohne Gruppe"
            for c in ("charts", "widgets"):
                for it in config.cfg[c]:
                    if it.get("group_id") == item_id:
                        it["group_id"] = None
        config.save()
    _after_change(coll)
    return jsonify({"ok": True})


@app.route("/api/<coll>/reorder", methods=["POST"])
def api_reorder(coll):
    if not _check_collection(coll):
        return _err("Unbekannter Bereich.", 404)
    order = (request.get_json(silent=True) or {}).get("order") or []
    with config.lock:
        pos = {iid: i for i, iid in enumerate(order)}
        for it in config.cfg[coll]:
            if it["id"] in pos:
                it["order"] = pos[it["id"]]
        config.save()
    return jsonify({"ok": True})


# ----------------------------------------------------------------------
# App-Symbol (v2.4.0): fuer "Zum Home-Bildschirm" auf iPad/iPhone
# (apple-touch-icon, 180 px, ohne Transparenz), Android/Chrome (Manifest,
# 192/512 px) und den Browser-Tab (favicon). Die Bilder stecken direkt in
# app.py, damit exe, Mac-App und Brume-2-Installation ohne Zusatzdateien
# auskommen. Vorlage: docs/app-icon.svg
# ----------------------------------------------------------------------
_ICON_DATA = {
    "180": """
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
9jiQjv0AAAAASUVORK5CYII=
""",
    "192": """
iVBORw0KGgoAAAANSUhEUgAAAMAAAADACAMAAABlApw1AAADAFBMVEX/mET/lEP/kUL/kTn8kkOOop1Jmu9JleY+yqFDlN39kEL8
j0DsiT91dGo8enFxSCtZOiVNOy9RNiRONCNLMyJJMSJGMiZHMCE9UEk9OTBEMiVEMSY5Mi5DMCVCMCVAMCZDLyNALyU/LyY+LyY/
LyVALiNBLB8+LiU+LSM9LyY9LiY9LiU8LiY9LSQ8LSU9LSM7LSU8LCM7LCM7KyE6LSU5LCU6LCQ4LCU5KyM6KyI4KyQ5KiE4KiI3
KiM3KSE1Kyc1KiQ1KSI0KSQvKiomLDYkKjM4KB81KCE3Jx04JRkzKCI0JyAzJh4yKCQxJyIyJiAxJR4vJyQvJiIwJR8uJSEvJB4u
JB4vIhssJiUsJSIrJSMsJCEqJCItIx4rIyApIyEsIh0rIh4qIh8sIRsqIR0qIBopIBsnJCQoIiEmIiInIR8lISEoIB0mIB4kJiwk
ISIhJSskICAhICInHxsmHxwnHhomHhklHx0lHhsiHyAiHh0gHyEfHiAdHiElHRkkHRkjHBohHRwgHBwiHBkeHR8dHR8fHBwcHSEc
HB8ZHCEiGxchGxggGhgfGhkfGRceGhoeGRcdGxwdGhodGRgdGBccGBccFxYaGx8aGhwaGRsbGBcZFxgaFxYZFxYYGyAXGyEXGh8W
GyAWGiEWGiAWGh8YGR0WGR4TGyQVGR8VGR4VGR0XGBoWGBsVGB4VFxsUGB0UFx0UFxsTFxwbFhQZFhYYFhYWFhgXFRUWFRUXFBMU
FhkVFBUUFBUVFBQUExQTFhwTFhsSFhsSFhoTFRoSFRsSFRoSFRkSFBgTExQTEhQSEhQSERIRFRkRFBoRFBkQFBkRFBgRExgQExgQ
ExcRExYQEhURERQREhMQERMQEBIPExcPEhcPEhYPEhUPERQOEhgOERUOERQMEhcPEBMOEBQOEBMOEBINEBQODxINDxMNDxINDxEM
DxMMDxIJDxUNDhEMDhIMDhEMDhALDhEIDhUMDRELDRELDRAKDRAKDQ8GDRQLDA8KDBAKDA8MCgkCChIFYcAaAAAlU0lEQVR42u2c
CVxV5brGF4Z6hR2bpBSn1JMySJKIGYpy0hREOUrhkDmhDJliaWIiGRJkdVFERVPA0o5DqZkmjlimlmNdxxxKD9cc05Opx1JPnvS+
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
""",
    "512": """
iVBORw0KGgoAAAANSUhEUgAAAgAAAAIACAMAAADDpiTIAAADAFBMVEX/lkT/kUP/kUL/kTvPnGJJmOpJluZImOs91JhGlec/k8z0
jEBEgXFuRypYOiVNPC9TNyRQNiRNMyNJMSJGMiVHMCE+WEk+OS1DMSY3MjFDMCVCMCVAMCZELyFBLyVALyU/LyY/LiQ+LyY+LiU9
LiY+LiQ/LSE9LSM8LiY8LSU7LSU8LSQ7LCM8LCI7KiE6LSU6LCU4LCU6KyM4KyQ5KiE4KiI3KSI5KR81KiQ2KSIzKSQlKjIkLTQk
KjQkKjMkKjIkKTIjKTI3KB81KCE3Jxw1Jh40KCI0JyAzJR0xKCQyJyEyJiAxJR4vJyMvJiIwJR8uJSEvJB4uJB8vIxwuIhstJiMs
JSIsJCEqJCIsIx8tIx4qIyEsIh0rIh0qIh8sIRsqIR0qIBopIBspHxonJCQnIiElIiInIR8kISEnIB4oIBwkICAoHxsmHxwlHx0j
Hx8nHholHhslHRkkHRokHBgjHRsjHBkiICIiHyAfHyIhHh4eHiEhHRwgHR4dHR8cHSEiHBogHBsfHBwcHB8ZHCAiGxghGxggGhgf
GhkfGRceGhoeGRccGxwdGhodGRgcGBccGBYcFxYaGx4ZGx4bGhwaGRobGBgbFxcZGBkaFxYZFxYXGyAXGh8WGyAWGiEWGiAWGh8W
GR8XGRwVGiAVGR8VGR4SGSEXGBwVGB0XFxoUGB0UFx0UFxsTFxwbFhUZFhYYFhYXFhYXFRUVFhkWFRUWFBUVFBUWExMUFBUUExQU
EhQTFhwTFhsSFhsSFhoTFRoSFRsSFRoTFRkTExUTEhQSEhQSEhMSERMRFRkRFBoRFBkQFBkRFBgRExcQExkQExgQExcRExYREhUR
ERMQERMQERIQEBMPExcPEhcPEhYOEhcOEhUPERYOERYOERUPERQPEBMOEBQOEBMPEBINERYNEBQNEBMLEBYODxINDxQNDxMNDxIM
DxINDhIMDhMMDhIMDhELDhMLDhELDhAIDhUNDQ8LDRELDRAKDRAKDQ8GDRQLDBAKDBAKDA8MCgkCChOxqPrxAACp6klEQVR42u29
CWDV1ZU//nCoViCIiEgB2cIWCGEHUftrhbBIwo4iyE4R2QkhiAhIQHYI+6ZMq4wt4gII4tJaHQG1ozJatFanTsG1jMtf69Sx0+no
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
AABJRU5ErkJggg==
""",
    "32": """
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
""",
    "ico": """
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
""",
}
_ICONS = {k: base64.b64decode(v) for k, v in _ICON_DATA.items()}
del _ICON_DATA


def _icon_response(key, mimetype):
    resp = Response(_ICONS[key], mimetype=mimetype)
    resp.headers["Cache-Control"] = "public, max-age=86400"
    return resp


@app.route("/apple-touch-icon.png")
@app.route("/apple-touch-icon-precomposed.png")
@app.route("/apple-touch-icon-180x180.png")
def apple_touch_icon():
    # iOS fragt diese Pfade teils auch ohne <link> direkt an
    return _icon_response("180", "image/png")


@app.route("/icon-192.png")
def icon_192():
    return _icon_response("192", "image/png")


@app.route("/icon-512.png")
def icon_512():
    return _icon_response("512", "image/png")


@app.route("/favicon-32.png")
def favicon_png():
    return _icon_response("32", "image/png")


@app.route("/favicon.ico")
def favicon_ico():
    return _icon_response("ico", "image/x-icon")


def _app_title():
    return _str(config.snapshot().get("title"), 60) or DEFAULT_CONFIG["title"]


@app.route("/manifest.webmanifest")
def web_manifest():
    title = _app_title()
    data = {
        "name": title,
        "short_name": title[:24],
        "start_url": "/",
        "scope": "/",
        "display": "standalone",
        "background_color": "#0a0c0f",
        "theme_color": "#0a0c0f",
        "icons": [
            {"src": "/icon-192.png", "sizes": "192x192", "type": "image/png"},
            {"src": "/icon-512.png", "sizes": "512x512", "type": "image/png"},
            {"src": "/apple-touch-icon.png", "sizes": "180x180", "type": "image/png"},
        ],
    }
    resp = Response(json.dumps(data, ensure_ascii=False), mimetype="application/manifest+json")
    resp.headers["Cache-Control"] = "no-cache"
    return resp


@app.route("/")
def index():
    # bewusst KEIN render_template_string: das Frontend wird nicht durch
    # Jinja geschickt (geschweifte Klammern im JS bleiben unangetastet).
    # Nur der Titel wird eingesetzt - iOS uebernimmt ihn beim Speichern
    # als Web-App als Namen unter dem Symbol.
    import html as _html
    page = INDEX_HTML.replace("__APP_TITLE__", _html.escape(_app_title(), quote=True))
    resp = Response(page, mimetype="text/html")
    resp.headers["Cache-Control"] = "no-store"
    return resp



# ----------------------------------------------------------------------
# Frontend (Ansicht + Einstellungen in EINER Seite, wie MK6)
# ----------------------------------------------------------------------
INDEX_HTML = r"""<!DOCTYPE html>
<html lang="de">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1.0, viewport-fit=cover">
<meta name="apple-mobile-web-app-capable" content="yes">
<meta name="mobile-web-app-capable" content="yes">
<meta name="apple-mobile-web-app-status-bar-style" content="black-translucent">
<meta name="apple-mobile-web-app-title" content="__APP_TITLE__">
<meta name="theme-color" content="#0a0c0f">
<link rel="apple-touch-icon" sizes="180x180" href="/apple-touch-icon.png">
<link rel="icon" type="image/png" sizes="32x32" href="/favicon-32.png">
<link rel="manifest" href="/manifest.webmanifest">
<title>__APP_TITLE__</title>
<style>
  /* Design 1:1 aus dem Drucker Dashboard (MK6) uebernommen (Farben, Schriften,
     Header, Karten, Einstellungs-Abschnitte, Modals, Toasts). Die Ansicht
     selbst nutzt bewusst Flexbox statt CSS-Grid und kein "gap" - damit
     laeuft sie wie v1.9 auch auf alten iPads (iOS 9.3+) als Wandanzeige. */
  :root{
    --bg:#0a0c0f;
    --panel:#12151a;
    --panel-2:#171b21;
    --border:#242a33;
    --text:#e5e8ec;
    --text-dim:#8891a0;
    --accent:#ff9142;
    --accent-2:#3ddc97;
    --danger:#ff5d5d;
    --info:#4aa3ff;
    --mono: 'JetBrains Mono', 'Consolas', 'SFMono-Regular', Menlo, monospace;
    --sans: 'Inter', 'Segoe UI', -apple-system, 'Helvetica Neue', Arial, sans-serif;
  }
  *{ -webkit-box-sizing:border-box; box-sizing:border-box; }
  html{ -webkit-text-size-adjust:100%; }
  body{
    margin:0; background:#0a0c0f; background:var(--bg); color:var(--text);
    font-family:var(--sans); letter-spacing:0.1px;
    -webkit-tap-highlight-color:transparent;
  }
  header{
    display:-webkit-box; display:-webkit-flex; display:flex;
    -webkit-align-items:center; align-items:center;
    -webkit-justify-content:space-between; justify-content:space-between;
    -webkit-flex-wrap:wrap; flex-wrap:wrap;
    padding:16px 32px 10px; border-bottom:1px solid var(--border);
    background:linear-gradient(180deg,#0d1014,#0a0c0f);
  }
  /* v2.4.0: als Web-App vom Home-Bildschirm gestartet liegt die Seite unter
     der (durchsichtigen) Statusleiste -> Kopfzeile nach unten schieben.
     36px fuer alte iOS ohne env(), sonst die echte Hoehe der Statusleiste. */
  html.standalone header{ padding-top:36px; }
  html.standalone header{ padding-top:calc(16px + constant(safe-area-inset-top)); }
  html.standalone header{ padding-top:calc(16px + env(safe-area-inset-top, 20px)); }
  header h1{
    font-size:18px; font-weight:600; margin:0 24px 6px 0; letter-spacing:0.5px;
    text-transform:uppercase; color:var(--text); white-space:nowrap;
  }
  header h1 span{ color:var(--accent); }
  .ver-badge{
    font-family:var(--mono); font-size:11px; color:var(--text-dim);
    font-weight:400; vertical-align:middle; margin-left:4px; text-transform:none;
  }
  header h1 .ver-badge{ color:var(--text-dim); }
  .head-controls{
    display:-webkit-box; display:-webkit-flex; display:flex;
    -webkit-align-items:center; align-items:center;
    -webkit-flex-wrap:wrap; flex-wrap:wrap; -webkit-justify-content:flex-end; justify-content:flex-end;
  }
  .head-controls > *{ margin:0 0 6px 12px; }
  .btn{
    background:var(--accent); color:#12100c; border:none; border-radius:6px;
    padding:10px 18px; font-weight:600; font-size:13px; cursor:pointer;
    letter-spacing:0.3px; transition:filter .15s ease; font-family:var(--sans);
  }
  .btn:hover{ filter:brightness(1.1); }
  .btn-ghost{
    background:transparent; color:var(--text-dim); border:1px solid var(--border);
  }
  .btn-ghost:hover{ color:var(--text); border-color:#3a4250; }
  .btn-mini{
    background:#1b2027; color:var(--text); border:1px solid var(--border);
    border-radius:5px; padding:5px 10px; font-size:11px; cursor:pointer;
    font-family:var(--mono);
  }
  .btn-mini:hover{ border-color:var(--accent-2); }
  .btn-mini:disabled{ opacity:0.35; cursor:default; }
  .btn-mini.btn-delete{ color:var(--danger); border-color:#c0392b66; }
  .btn-mini.btn-delete:hover{ border-color:var(--danger); filter:brightness(1.15); }

  .layout-switch{
    display:-webkit-box; display:-webkit-flex; display:flex;
    border:1px solid var(--border); border-radius:6px; overflow:hidden;
  }
  .layout-btn{
    background:#1b2027; color:var(--text-dim); border:none; border-right:1px solid var(--border);
    padding:9px 12px; font-size:12px; font-family:var(--mono); cursor:pointer;
  }
  .layout-btn:last-child{ border-right:none; }
  .layout-btn:hover{ color:var(--text); }
  .layout-btn.active{ background:var(--accent); color:#12100c; font-weight:600; }

  .conn-pill{
    display:-webkit-inline-box; display:-webkit-inline-flex; display:inline-flex;
    -webkit-align-items:center; align-items:center;
    font-family:var(--mono); font-size:11px; color:var(--text-dim);
    border:1px solid var(--border); border-radius:20px; padding:6px 12px; background:#11151a;
    max-width:260px; white-space:nowrap; overflow:hidden; text-overflow:ellipsis;
  }
  .status-dot{
    width:9px; height:9px; border-radius:50%; display:inline-block; margin-right:8px;
    background:var(--danger); -webkit-flex-shrink:0; flex-shrink:0;
  }
  .status-dot.online{ background:var(--accent-2); box-shadow:0 0 6px var(--accent-2); }

  /* ---------------- Ansicht ---------------- */
  #viewRoot{ padding:24px 32px 40px; max-width:1100px; margin:0 auto; }
  #viewRoot.cols-2{ max-width:1600px; }
  #viewRoot.cols-3{ max-width:2000px; }
  #viewRoot.cols-4{ max-width:2400px; }

  .grp{ margin-bottom:26px; }
  .room-header{
    display:-webkit-box; display:-webkit-flex; display:flex;
    -webkit-align-items:center; align-items:center;
    font-family:var(--mono); font-size:12px; letter-spacing:1px;
    text-transform:uppercase; color:var(--text-dim); padding-bottom:8px;
    border-bottom:1px solid var(--border); margin-bottom:14px; cursor:pointer;
    -webkit-user-select:none; user-select:none;
  }
  .room-header:hover{ color:var(--text); }
  .grp-caret{ display:inline-block; width:16px; font-size:10px; -webkit-transition:-webkit-transform .15s; transition:transform .15s; }
  .grp.collapsed .grp-caret{ -webkit-transform:rotate(-90deg); transform:rotate(-90deg); }
  .grp.collapsed .grp-body{ display:none; }
  .grp.collapsed .room-header{ margin-bottom:0; }
  .grp-dot{ width:10px; height:10px; border-radius:3px; margin-right:10px; display:inline-block; }
  .grp-count{ margin-left:auto; font-size:10.5px; letter-spacing:0.5px; text-transform:none; }

  /* Kacheln (Schalter / Slider / Anzeigen) */
  .tiles{
    display:-webkit-box; display:-webkit-flex; display:flex;
    -webkit-flex-wrap:wrap; flex-wrap:wrap; margin:-6px -6px 12px;
  }
  .tile{
    position:relative; width:-webkit-calc(16.666% - 12px); width:calc(16.666% - 12px);
    min-width:150px; margin:6px; min-height:124px; padding:14px 12px 22px;
    background:var(--panel); border:1px solid var(--border); border-radius:10px;
    display:-webkit-box; display:-webkit-flex; display:flex;
    -webkit-box-orient:vertical; -webkit-flex-direction:column; flex-direction:column;
    -webkit-align-items:center; align-items:center; -webkit-justify-content:center; justify-content:center;
    text-align:center; overflow:hidden; -webkit-user-select:none; user-select:none;
    -webkit-transition:background-color .25s, border-color .25s; transition:background-color .25s, border-color .25s;
  }
  .tile-switch{ cursor:pointer; }
  .tile-switch:active{ opacity:.8; }
  .tile-icon{ font-size:28px; line-height:1.15; opacity:.55; -webkit-transition:opacity .25s; transition:opacity .25s; }
  .tile.on .tile-icon{ opacity:1; }
  .tile-name{
    font-size:12px; font-weight:600; margin-top:6px; max-width:100%;
    overflow:hidden; text-overflow:ellipsis; white-space:nowrap;
  }
  .tile-value{
    font-family:var(--mono); font-size:13px; color:var(--text-dim); margin-top:4px;
    max-width:100%; overflow:hidden; text-overflow:ellipsis; white-space:nowrap;
  }
  .tile.on .tile-value{ color:var(--text); }
  .tile-display .tile-value{ font-size:20px; color:var(--text); font-weight:600; }
  .tile-display .tile-value small{ font-size:12px; color:var(--text-dim); font-weight:400; margin-left:3px; }
  .tile-src{
    position:absolute; left:10px; bottom:6px; font-family:var(--mono); font-size:9.5px;
    color:var(--text-dim); opacity:.7;
  }
  .tile-badge{
    position:absolute; right:8px; top:8px; font-family:var(--mono); font-size:9.5px;
    padding:1px 7px; border-radius:20px; border:1px solid var(--border); color:var(--text-dim);
    text-transform:uppercase;
  }
  .tile.on .tile-badge{ color:#12100c; border-color:transparent; }
  .tile-range{
    width:100%; margin:10px 0 0; -webkit-appearance:none; appearance:none;
    height:6px; border-radius:3px; background:#20252c; outline:none; cursor:pointer;
    border:1px solid var(--border);
  }
  .tile-range::-webkit-slider-thumb{
    -webkit-appearance:none; width:20px; height:20px; border-radius:50%;
    background:var(--accent); cursor:pointer; box-shadow:0 1px 5px rgba(0,0,0,.5);
  }
  .tile-range::-moz-range-thumb{ width:20px; height:20px; border-radius:50%; background:var(--accent); cursor:pointer; border:none; }

  /* Diagramme: Flexbox mit 1/2/3/4 Spalten (MK6-Layout-Umschalter) */
  .charts{
    display:-webkit-box; display:-webkit-flex; display:flex;
    -webkit-flex-wrap:wrap; flex-wrap:wrap; margin:-11px;
  }
  .chart-card{
    width:-webkit-calc(100% - 22px); width:calc(100% - 22px); margin:11px;
    background:var(--panel); border:1px solid var(--border); border-radius:10px; overflow:hidden;
  }
  #viewRoot.cols-2 .chart-card{ width:-webkit-calc(50% - 22px); width:calc(50% - 22px); }
  #viewRoot.cols-3 .chart-card{ width:-webkit-calc(33.333% - 22px); width:calc(33.333% - 22px); }
  #viewRoot.cols-4 .chart-card{ width:-webkit-calc(25% - 22px); width:calc(25% - 22px); }
  @media(max-width:1500px){ #viewRoot.cols-4 .chart-card{ width:-webkit-calc(33.333% - 22px); width:calc(33.333% - 22px); } }
  @media(max-width:1150px){ #viewRoot.cols-3 .chart-card, #viewRoot.cols-4 .chart-card{ width:-webkit-calc(50% - 22px); width:calc(50% - 22px); } }
  @media(max-width:760px){ #viewRoot.cols-2 .chart-card, #viewRoot.cols-3 .chart-card, #viewRoot.cols-4 .chart-card{ width:-webkit-calc(100% - 22px); width:calc(100% - 22px); } }
  .card-head{
    display:-webkit-box; display:-webkit-flex; display:flex;
    -webkit-align-items:center; align-items:center; -webkit-justify-content:space-between; justify-content:space-between;
    padding:13px 18px; border-bottom:1px solid var(--border); background:var(--panel-2);
  }
  .card-head .name{ font-size:15px; font-weight:600; }
  .type-badge{
    font-family:var(--mono); font-size:10px; padding:2px 8px; border-radius:20px;
    border:1px solid var(--border); color:var(--text-dim); text-transform:uppercase; margin-left:10px;
    white-space:nowrap;
  }
  .legend{
    display:-webkit-box; display:-webkit-flex; display:flex;
    -webkit-flex-wrap:wrap; flex-wrap:wrap; padding:10px 14px 0;
  }
  .legend-chip{
    display:-webkit-inline-box; display:-webkit-inline-flex; display:inline-flex;
    -webkit-align-items:center; align-items:center; margin:0 6px 6px 0; max-width:100%;
    background:#1b2027; border:1px solid var(--border); border-radius:6px;
    padding:5px 9px; font-family:var(--mono); font-size:11.5px; color:var(--text-dim);
  }
  .legend-chip i{ width:10px; height:10px; border-radius:2px; margin-right:7px; -webkit-flex-shrink:0; flex-shrink:0; }
  .legend-chip .lg-label{ overflow:hidden; text-overflow:ellipsis; white-space:nowrap; margin-right:8px; }
  .legend-chip b{ color:var(--text); white-space:nowrap; font-size:12.5px; }
  .chart-box{ position:relative; margin:4px 10px 10px; height:240px; }
  .chart-box.h-s{ height:160px; }
  .chart-box.h-l{ height:360px; }
  .chart-box canvas{ position:absolute; left:0; top:0; width:100%; height:100%; cursor:crosshair; }
  .chart-empty{
    position:absolute; left:0; right:0; top:42%; text-align:center; pointer-events:none;
    font-family:var(--mono); font-size:11.5px; color:var(--text-dim); display:none;
  }

  .empty-state{ text-align:center; padding:70px 20px; color:var(--text-dim); }
  .empty-state h2{ color:var(--text); font-size:16px; font-weight:600; margin:0 0 8px; }
  .empty-state .btn{ margin-top:16px; }
  .notice{
    border:1px solid #2bb98755; color:var(--accent-2); background:#0f1d17; border-radius:8px;
    padding:10px 14px; font-size:12.5px; margin-bottom:18px;
  }

  @media(max-width:760px){
    header{ padding:12px 14px 6px; }
    html.standalone header{ padding-top:32px; }
    html.standalone header{ padding-top:calc(12px + env(safe-area-inset-top, 20px)); }
    header h1{ font-size:16px; }
    .head-controls > *{ margin:0 0 6px 8px; }
    .layout-btn{ padding:8px 9px; }
    .btn{ padding:9px 13px; }
    .conn-pill{ max-width:170px; }
    #viewRoot{ padding:16px 12px 30px; }
    #colSwitch{ display:none; }
    .tile{ width:-webkit-calc(50% - 12px); width:calc(50% - 12px); min-width:0; }
    #settingsPanel{ padding:16px 12px 30px; }
    .settings-section{ padding:16px 14px; }
  }
  @media(min-width:761px) and (max-width:1100px){
    .tile{ width:-webkit-calc(25% - 12px); width:calc(25% - 12px); }
  }

  /* ---------------- Einstellungen (wie MK6) ---------------- */
  #settingsPanel{ padding:28px 32px; max-width:960px; margin:0 auto; }
  .settings-section{
    background:var(--panel); border:1px solid var(--border); border-radius:10px;
    padding:20px 24px; margin-bottom:22px;
  }
  .settings-section h2{
    font-size:14px; margin:0 0 10px 0; text-transform:uppercase; letter-spacing:0.5px;
  }
  .settings-section label, .modal label{
    font-size:11px; color:var(--text-dim); text-transform:uppercase; letter-spacing:0.5px;
    display:block; margin-bottom:6px;
  }
  .settings-section input, .settings-section select,
  .modal input, .modal select{
    background:#0d1014; border:1px solid var(--border); color:var(--text);
    padding:9px 10px; border-radius:6px; font-family:var(--mono); font-size:13px;
  }
  .settings-section input:focus, .settings-section select:focus,
  .modal input:focus, .modal select:focus{ outline:none; border-color:var(--accent); }
  .field-grid{
    display:-webkit-box; display:-webkit-flex; display:flex; -webkit-flex-wrap:wrap; flex-wrap:wrap;
    margin:0 -8px;
  }
  .field-grid > .fld{ -webkit-box-flex:1; -webkit-flex:1 1 200px; flex:1 1 200px; margin:0 8px 14px; min-width:0; }
  .field-grid > .fld.narrow{ -webkit-flex:0 1 130px; flex:0 1 130px; }
  .fld input, .fld select{ width:100%; }
  .settings-inline-form{
    display:-webkit-box; display:-webkit-flex; display:flex; -webkit-flex-wrap:wrap; flex-wrap:wrap;
    -webkit-align-items:center; align-items:center;
  }
  .settings-inline-form > *{ margin:0 10px 8px 0; }
  .settings-inline-form input{ -webkit-flex:1; flex:1; min-width:180px; }
  .hint-text{ font-size:11.5px; color:var(--text-dim); margin:0 0 14px 0; line-height:1.45; }
  .hint-text code{ font-family:var(--mono); color:var(--text); }
  .status-line{ font-family:var(--mono); font-size:12px; margin-top:6px; color:var(--text-dim); }
  .status-line.ok{ color:var(--accent-2); }
  .status-line.err{ color:var(--danger); }
  .manage-row{
    display:-webkit-box; display:-webkit-flex; display:flex;
    -webkit-align-items:center; align-items:center; -webkit-justify-content:space-between; justify-content:space-between;
    padding:10px 0; border-bottom:1px solid var(--border);
  }
  .manage-row:last-child{ border-bottom:none; }
  .manage-row > *{ margin-right:10px; }
  .manage-row > *:last-child{ margin-right:0; }
  .manage-info{ font-size:13px; -webkit-flex:1; flex:1; min-width:0; }
  .manage-info .manage-sub{
    color:var(--text-dim); font-size:11px; font-family:var(--mono); margin-top:3px;
    word-break:break-all;
  }
  .manage-info .manage-sub.err{ color:var(--danger); }
  .manage-actions{
    display:-webkit-box; display:-webkit-flex; display:flex; -webkit-align-items:center; align-items:center;
    -webkit-flex-shrink:0; flex-shrink:0; -webkit-flex-wrap:wrap; flex-wrap:wrap; -webkit-justify-content:flex-end; justify-content:flex-end;
  }
  .manage-actions > *{ margin-left:6px; margin-top:2px; margin-bottom:2px; }
  .manage-actions select{ max-width:150px; padding:5px 7px; font-size:11.5px; }
  .order-btns{ display:-webkit-box; display:-webkit-flex; display:flex; -webkit-flex-direction:column; flex-direction:column; -webkit-flex-shrink:0; flex-shrink:0; }
  .order-btns .btn-mini{ padding:2px 7px; line-height:1; margin:1px 0; }
  .swatch{ display:inline-block; width:12px; height:12px; border-radius:3px; margin-right:8px; vertical-align:-1px; }
  .emoji-ico{ font-size:18px; width:28px; text-align:center; -webkit-flex-shrink:0; flex-shrink:0; }
  @media(max-width:600px){
    .manage-row{ -webkit-flex-wrap:wrap; flex-wrap:wrap; }
    .manage-actions{ width:100%; margin-top:6px; }
  }

  .inet-block{ border:1px solid var(--border); border-radius:8px; padding:14px 16px 6px; margin:6px 0 16px; background:#0f1216; }
  .inet-head{ font-size:13.5px !important; color:var(--text) !important; }
  .inet-rows{ margin:2px 0 6px; }
  .inet-row{
    display:-webkit-box; display:-webkit-flex; display:flex; -webkit-align-items:center; align-items:center;
    -webkit-flex-wrap:wrap; flex-wrap:wrap; padding:6px 0; border-top:1px dashed #1b2027;
  }
  .inet-row .checkbox-row{ margin:0 12px 0 0 !important; width:220px; -webkit-flex-shrink:0; flex-shrink:0; }
  .inet-row input.inet-topic{ -webkit-flex:1; flex:1; min-width:160px; padding:6px 8px; font-size:12px; }
  .inet-row .inet-full{ font-family:var(--mono); font-size:10.5px; color:var(--text-dim); width:100%; margin:4px 0 0 232px; word-break:break-all; }
  .inet-row .inet-val{ font-family:var(--mono); font-size:13px; color:var(--accent-2); min-width:110px; text-align:right; margin-left:12px; white-space:nowrap; }
  .inet-results{ border:1px solid var(--border); border-radius:6px; margin:-2px 0 8px; background:#0d1014; }
  #settingsPanel a{ color:var(--info); }
  @media(max-width:600px){
    .inet-row .checkbox-row{ width:100%; }
    .inet-row .inet-full{ margin-left:0; }
    .inet-row .inet-val{ text-align:left; margin-left:0; margin-top:4px; }
  }

  /* ---------------- Modals (wie MK6) ---------------- */
  .modal-backdrop{
    display:none; position:fixed; left:0; top:0; right:0; bottom:0; background:rgba(0,0,0,.6);
    z-index:50; overflow-y:auto; -webkit-overflow-scrolling:touch; padding:30px 12px;
  }
  .modal-backdrop.show{ display:block; }
  .modal{
    background:var(--panel); border:1px solid var(--border); border-radius:10px;
    width:100%; max-width:560px; padding:24px; margin:0 auto;
  }
  .modal.wide{ max-width:720px; }
  .modal h2{ font-size:15px; margin:0 0 18px 0; text-transform:uppercase; letter-spacing:0.5px; }
  .modal-actions{
    display:-webkit-box; display:-webkit-flex; display:flex; -webkit-justify-content:flex-end; justify-content:flex-end;
    margin-top:6px;
  }
  .modal-actions .btn{ margin-left:10px; }
  .error-msg{
    color:var(--danger); font-size:12px; margin-bottom:12px; display:none;
    background:#2a1414; border:1px solid #4a1f1f; border-radius:6px; padding:8px 10px; font-family:var(--mono);
  }
  .checkbox-row{
    display:-webkit-box; display:-webkit-flex; display:flex; -webkit-align-items:center; align-items:center;
    margin:2px 0 14px 0; font-size:12.5px; color:var(--text-dim); cursor:pointer;
  }
  .settings-section label.checkbox-row, .modal label.checkbox-row{
    text-transform:none; letter-spacing:0; font-size:12.5px; margin-bottom:14px;
    display:-webkit-box; display:-webkit-flex; display:flex;
  }
  .checkbox-row input{ width:auto; margin:0 8px 0 0; accent-color:var(--accent-2); }
  .field-label{ font-size:11px; text-transform:uppercase; letter-spacing:0.6px; color:var(--text-dim); margin:4px 0 8px; }
  .series-row{
    display:-webkit-box; display:-webkit-flex; display:flex; -webkit-align-items:center; align-items:center;
    margin-bottom:8px;
  }
  .series-row > *{ margin-right:6px; }
  .series-row > *:last-child{ margin-right:0; }
  .series-row .sr-idx{
    font-family:var(--mono); font-size:11px; color:var(--text-dim); width:18px; text-align:center;
    -webkit-flex-shrink:0; flex-shrink:0;
  }
  .series-row .sr-topic{ -webkit-flex:2; flex:2; min-width:0; }
  .series-row .sr-label{ -webkit-flex:1; flex:1; min-width:0; }
  .series-row .sr-unit{ width:74px; -webkit-flex-shrink:0; flex-shrink:0; }
  .series-row .sr-axis{ width:84px; -webkit-flex-shrink:0; flex-shrink:0; padding:9px 6px; font-size:12px; }
  @media(max-width:640px){
    .series-row{ -webkit-flex-wrap:wrap; flex-wrap:wrap; padding-bottom:8px; border-bottom:1px dashed #1b2027; }
    .series-row .sr-topic{ -webkit-flex:1 1 calc(100% - 30px); flex:1 1 calc(100% - 30px); margin-bottom:6px; }
    .series-row .sr-label{ -webkit-flex:1 1 100%; flex:1 1 100%; margin:0 0 6px 24px; }
    .series-row .sr-unit{ margin-left:24px; }
  }
  .series-row .sr-color{ width:42px; height:36px; padding:2px; -webkit-flex-shrink:0; flex-shrink:0; cursor:pointer; }
  .discover{
    border:1px solid var(--border); border-radius:8px; margin:4px 0 16px; background:#0d1014;
  }
  .discover input{ width:100%; border:none; border-bottom:1px solid var(--border); border-radius:8px 8px 0 0; background:transparent; }
  .discover-list{ max-height:170px; overflow-y:auto; -webkit-overflow-scrolling:touch; padding:4px 10px; }
  .discover-row{
    display:-webkit-box; display:-webkit-flex; display:flex; -webkit-justify-content:space-between; justify-content:space-between;
    padding:5px 0; cursor:pointer; font-family:var(--mono); font-size:11.5px; border-bottom:1px dashed #1b2027;
  }
  .discover-row:last-child{ border-bottom:none; }
  .discover-row:hover{ color:var(--accent); }
  .discover-row .dv-t{ word-break:break-all; margin-right:12px; }
  .discover-row .dv-v{ color:var(--text-dim); white-space:nowrap; max-width:40%; overflow:hidden; text-overflow:ellipsis; }
  .discover-empty{ font-size:11.5px; color:var(--text-dim); padding:8px 0; font-style:italic; }
  .vt-letter{
    font-family:var(--mono); font-size:13px; font-weight:600; color:var(--accent); width:22px; text-align:center;
    -webkit-flex-shrink:0; flex-shrink:0;
  }

  .toast-container{
    position:fixed; top:18px; right:18px; z-index:80; max-width:340px;
  }
  .toast{
    background:var(--panel); border:1px solid var(--border); border-radius:8px; margin-bottom:10px;
    padding:12px 14px; font-size:13px; box-shadow:0 6px 18px rgba(0,0,0,.45);
  }
  .toast.ok{ border-color:#2bb98755; color:var(--accent-2); }
  .toast.err{ border-color:#c0392b55; color:var(--danger); }
</style>
</head>
<body>

<header>
  <h1 id="appTitle">MQTT<span>Dashboard</span> <span class="ver-badge" id="verBadge"></span></h1>

  <!-- Ansicht (Standard): nur anzeigen/bedienen -->
  <div class="head-controls" id="operatorControls">
    <span class="conn-pill" id="connPill" title="Verbindung zum MQTT-Broker"><span class="status-dot" id="connDot"></span><span id="connText">verbinde ...</span></span>
    <div class="layout-switch" id="rangeSwitch" title="Zeitraum der Diagramme"></div>
    <div class="layout-switch" id="colSwitch" title="Diagramm-Spalten">
      <button type="button" class="layout-btn" data-cols="1" onclick="setLayoutCols(1)">1</button>
      <button type="button" class="layout-btn" data-cols="2" onclick="setLayoutCols(2)">2</button>
      <button type="button" class="layout-btn" data-cols="3" onclick="setLayoutCols(3)">3</button>
      <button type="button" class="layout-btn" data-cols="4" onclick="setLayoutCols(4)">4</button>
    </div>
    <button class="btn" onclick="enterSettingsMode()">&#9881; Einstellungen</button>
  </div>

  <!-- Einstellungen-Modus -->
  <div class="head-controls" id="settingsModeControls" style="display:none;">
    <button class="btn" onclick="exitSettingsMode()">&larr; Zur Ansicht</button>
    <button class="btn" onclick="saveGeneralSettings()">Speichern</button>
  </div>
</header>

<main id="viewRoot"></main>

<div id="settingsPanel" style="display:none;">

  <div class="notice" id="migrationNotice" style="display:none;">
    Die Konfiguration aus v1.x (<code>mqtt_dashboard_config.json</code>) wurde automatisch
    &uuml;bernommen und liegt jetzt in <code>config.json</code>. Die alte Datei bleibt unver&auml;ndert liegen.
  </div>

  <div class="settings-section">
    <h2>MQTT-Broker</h2>
    <div class="hint-text">
      Das Dashboard abonniert alle Topics (<code>#</code>) dieses Brokers. &Auml;nderungen gelten sofort,
      die Verbindung wird automatisch neu aufgebaut.
    </div>
    <div class="field-grid">
      <div class="fld"><label>Broker-Adresse</label><input id="bk_host" placeholder="192.168.1.5"></div>
      <div class="fld narrow"><label>Port</label><input id="bk_port" placeholder="1883" inputmode="numeric"></div>
    </div>
    <div class="field-grid">
      <div class="fld"><label>Benutzername (optional)</label><input id="bk_user" autocomplete="off"></div>
      <div class="fld"><label>Passwort (optional, leer = unver&auml;ndert)</label><input id="bk_pass" type="password" autocomplete="new-password"></div>
      <div class="fld"><label>Client-ID (optional)</label><input id="bk_cid" placeholder="automatisch"></div>
    </div>
    <label class="checkbox-row" id="bk_clear_row" style="display:none;"><input type="checkbox" id="bk_clear"> Gespeichertes Passwort entfernen</label>
    <div class="settings-inline-form">
      <button class="btn" onclick="saveBroker()">Broker-Einstellungen speichern</button>
    </div>
    <div class="status-line" id="brokerStatus"></div>
  </div>

  <div class="settings-section">
    <h2>Gruppen</h2>
    <div class="hint-text">
      Diagramme und Schalter/Anzeigen lassen sich in der Ansicht nach Gruppe (z.&nbsp;B. Raum)
      sortiert anzeigen. Eine gel&ouml;schte Gruppe l&ouml;scht <b>keine</b> Diagramme oder Elemente -
      sie erscheinen danach unter &bdquo;Ohne Gruppe&ldquo;.
    </div>
    <div class="settings-inline-form">
      <input id="newGroupName" placeholder="Name der neuen Gruppe (z. B. Wohnzimmer)">
      <select id="newGroupColor"></select>
      <button class="btn" onclick="createGroup()">+ Gruppe anlegen</button>
    </div>
    <div id="groupsManageList" style="margin-top:6px;"></div>
  </div>

  <div class="settings-section">
    <h2>Diagramme</h2>
    <div class="hint-text">
      Jedes Diagramm bleibt jederzeit bearbeitbar: Name, Gruppe, Topics, Linienfarben,
      Einheit, Y-Achse, H&ouml;he, Linienart und eigener Zeitraum.
    </div>
    <button class="btn" onclick="openChartModal(null)">+ Diagramm hinzuf&uuml;gen</button>
    <div id="chartsManageList" style="margin-top:14px;"></div>
  </div>

  <div class="settings-section">
    <h2>Schalter, Slider &amp; Anzeigen</h2>
    <div class="hint-text">
      Kacheln in der Ansicht: <b>Schalter</b> senden AN/AUS-Payloads, <b>Slider</b> senden einen Zahlenwert,
      <b>Anzeigen</b> zeigen den aktuellen Wert eines Topics.
    </div>
    <button class="btn" onclick="openWidgetModal(null)">+ Element hinzuf&uuml;gen</button>
    <div id="widgetsManageList" style="margin-top:14px;"></div>
  </div>

  <div class="settings-section">
    <h2>Virtuelle Topics</h2>
    <div class="hint-text">
      Berechnete Werte aus bis zu acht Topics (Variablen <code>a</code>&ndash;<code>h</code>), z.&nbsp;B.
      <code>a - b</code> oder <code>(a + b) / 2</code>. Virtuelle Topics k&ouml;nnen wie echte Topics in
      Diagrammen und Anzeigen verwendet werden.
    </div>
    <button class="btn" onclick="openVirtualModal(null)">+ Virtuelles Topic hinzuf&uuml;gen</button>
    <div id="virtualManageList" style="margin-top:14px;"></div>
  </div>

  <div class="settings-section" id="internetSection">
    <h2>Internet-Topics</h2>
    <div class="hint-text">
      Virtuelle Topics, deren Werte aus dem Internet kommen. Sie stehen wie normale Topics f&uuml;r
      Diagramme, Anzeigen und virtuelle Topics zur Verf&uuml;gung und werden auf Wunsch unter der
      eingestellten Topic-Struktur an den MQTT-Broker gesendet. Der Brume&nbsp;2 bzw. PC braucht dazu Internet.
    </div>
    <div class="field-grid">
      <div class="fld"><label>Basis-Topic</label><input id="in_base" placeholder="dashboard/internet" oninput="updateInetPreview()"></div>
    </div>
    <label class="checkbox-row"><input type="checkbox" id="in_publish"> Werte an den MQTT-Broker senden</label>
    <label class="checkbox-row"><input type="checkbox" id="in_retain"> mit Retain-Flag senden (neue Abonnenten erhalten sofort den letzten Wert)</label>

    <div class="inet-block">
      <label class="checkbox-row inet-head"><input type="checkbox" id="iw_enabled"> <b>Wetter</b>&nbsp;(Open-Meteo)</label>
      <div class="settings-inline-form">
        <input id="iw_query" placeholder="Ort oder PLZ, z. B. Hamburg" onkeydown="if(event.keyCode===13) searchLocation()">
        <button class="btn btn-ghost" onclick="searchLocation()">Ort suchen</button>
        <select id="iw_interval" title="Abrufintervall"></select>
      </div>
      <div class="discover-list inet-results" id="iw_results" style="display:none;"></div>
      <div class="status-line" id="iw_selected"></div>
      <div id="iw_rows" class="inet-rows"></div>
      <div class="status-line" id="iw_status"></div>
    </div>

    <div class="inet-block">
      <label class="checkbox-row inet-head"><input type="checkbox" id="ip_enabled"> <b>Strompreis</b>&nbsp;(EPEX Day-Ahead)</label>
      <div class="field-grid">
        <div class="fld"><label>Gebotszone</label><select id="ip_zone"></select></div>
        <div class="fld narrow"><label>Einheit</label>
          <select id="ip_unit"><option value="ct_kwh">ct/kWh</option><option value="eur_mwh">&euro;/MWh</option></select></div>
        <div class="fld narrow"><label>Aufschlag ct/kWh</label><input id="ip_surcharge" inputmode="decimal" placeholder="0"></div>
        <div class="fld narrow"><label>MwSt %</label><input id="ip_vat" inputmode="decimal" placeholder="19"></div>
      </div>
      <div class="hint-text" style="margin-top:-6px;">
        Aktuell/Minimum/Maximum/Mittel sind reine B&ouml;rsenpreise (netto, ohne Netzentgelte, Steuern und
        Abgaben). Der <b>Endpreis</b> rechnet <code>(B&ouml;rsenpreis + Aufschlag) &times; (1 + MwSt)</code> in ct/kWh &ndash;
        als Aufschlag z.&nbsp;B. Netzentgelt, Umlagen und Arbeitspreis-Aufschlag des Stromanbieters eintragen.
      </div>
      <div id="ip_rows" class="inet-rows"></div>
      <div class="status-line" id="ip_status"></div>
    </div>

    <div class="settings-inline-form" style="margin-top:6px;">
      <button class="btn" onclick="saveInternet()">Internet-Topics speichern</button>
      <button class="btn btn-ghost" onclick="refreshInternet()">Jetzt abrufen</button>
    </div>
    <div class="hint-text" style="margin:8px 0 0;">
      Wetterdaten: <a href="https://open-meteo.com/" target="_blank" rel="noopener">Open-Meteo.com</a> (CC&nbsp;BY&nbsp;4.0).
      Strompreise: <a href="https://www.energy-charts.info/" target="_blank" rel="noopener">Energy-Charts / Fraunhofer ISE</a>
      (DE-LU: Bundesnetzagentur | SMARD.de, CC&nbsp;BY&nbsp;4.0; andere Zonen nur f&uuml;r private/interne Nutzung),
      Ersatzquelle f&uuml;r DE-LU/AT: aWATTar.
    </div>
  </div>

  <div class="settings-section">
    <h2>Allgemein</h2>
    <div class="field-grid">
      <div class="fld"><label>Titel des Dashboards</label><input id="gen_title" placeholder="MQTT Dashboard"></div>
      <div class="fld narrow"><label>Webserver-Port</label><input id="gen_port" inputmode="numeric"></div>
      <div class="fld narrow"><label>Standard-Zeitraum</label><select id="gen_range"></select></div>
    </div>
    <div class="hint-text">
      Wird &uuml;ber den &bdquo;Speichern&ldquo;-Knopf oben neben &bdquo;&larr; Zur Ansicht&ldquo; gesichert.
      Ein ge&auml;nderter Port gilt nach dem n&auml;chsten Neustart des Programms. Der Standard-Zeitraum gilt
      f&uuml;r Ger&auml;te, auf denen in der Ansicht noch kein Zeitraum gew&auml;hlt wurde.
    </div>
  </div>

  <div class="settings-section">
    <h2>Konfiguration sichern &amp; wiederherstellen</h2>
    <div class="hint-text">
      <b>Herunterladen</b> speichert die komplette aktuelle Konfiguration als Datei: Broker, Gruppen,
      Diagramme, Schalter/Slider/Anzeigen, virtuelle Topics und allgemeine Einstellungen
      (Format wie <code>config.json</code>, Messwerte sind nicht enthalten).
    </div>
    <label class="checkbox-row" id="dl_pw_row"><input type="checkbox" id="dl_pw" onchange="updateDownloadLink()">
      Broker-Passwort mit in die Datei schreiben (Klartext)</label>
    <div class="settings-inline-form">
      <a class="btn" id="dl_link" href="/api/config/download" download style="text-decoration:none; display:inline-block;">&#11015; Konfiguration herunterladen</a>
    </div>
    <div class="hint-text" style="margin-top:14px;">
      <b>Hochladen</b> ersetzt die aktuelle Konfiguration durch die Datei &ndash; vorher wird eine Vorschau
      zum Best&auml;tigen angezeigt. Die bisherige Konfiguration wird automatisch als
      <code>config.json.vor-import-&lt;Zeit&gt;</code> gesichert. Fehlt in der Datei das Broker-Passwort,
      bleibt das gespeicherte erhalten (gleicher Broker und Benutzer). Auch Dateien aus v1.x
      (<code>mqtt_dashboard_config.json</code>) werden &uuml;bernommen.
    </div>
    <div class="settings-inline-form">
      <input type="file" id="ul_file" accept=".json,application/json" style="display:none;" onchange="uploadConfigFile(this)">
      <button class="btn" onclick="$('ul_file').click()">&#11014; Konfiguration hochladen</button>
    </div>
    <div class="status-line" id="ul_result"></div>
  </div>
</div>

<!-- Modal: Gruppe bearbeiten -->
<div class="modal-backdrop" id="groupModal">
  <div class="modal" style="max-width:420px;">
    <h2>Gruppe bearbeiten</h2>
    <div class="error-msg" id="groupModalError"></div>
    <label>Name</label>
    <input id="gm_name" style="width:100%; margin-bottom:14px;">
    <label>Farbe</label>
    <select id="gm_color" style="width:100%; margin-bottom:14px;"></select>
    <div class="modal-actions">
      <button class="btn btn-ghost" onclick="closeModal('groupModal')">Abbrechen</button>
      <button class="btn" onclick="submitGroupModal()">Speichern</button>
    </div>
  </div>
</div>

<!-- Modal: Diagramm anlegen/bearbeiten -->
<div class="modal-backdrop" id="chartModal">
  <div class="modal wide">
    <h2 id="chartModalTitle">Diagramm hinzuf&uuml;gen</h2>
    <div class="error-msg" id="chartModalError"></div>
    <div class="field-grid">
      <div class="fld"><label>Name</label><input id="cm_name" placeholder="z. B. Temperaturen Wohnzimmer"></div>
      <div class="fld"><label>Gruppe</label><select id="cm_group"></select></div>
    </div>
    <div class="field-label">Topics &amp; Linienfarben</div>
    <div id="cm_series"></div>
    <button class="btn-mini" onclick="addSeries('')" style="margin-bottom:12px;">+ Topic hinzuf&uuml;gen</button>
    <div class="hint-text" style="margin-bottom:6px;">Empfangene Topics - antippen zum Hinzuf&uuml;gen:</div>
    <div class="discover">
      <input id="cm_filter" placeholder="Filtern ..." oninput="renderDiscover('cm')">
      <div class="discover-list" id="cm_discover"></div>
    </div>
    <div class="hint-text" style="margin:-4px 0 12px;">
      Jedes Topic kann eine <b>eigene Einheit</b> haben (leer = Standard-Einheit unten). Topics mit einer
      anderen Einheit als das erste Topic erscheinen bei Achse &bdquo;auto&ldquo; an einer <b>zweiten Y-Achse rechts</b>
      mit eigener Skala &ndash; die Zuordnung l&auml;sst sich je Topic fest auf links/rechts stellen.
    </div>
    <div class="field-grid">
      <div class="fld narrow"><label>Standard-Einheit</label><input id="cm_unit" placeholder="z. B. &deg;C" oninput="updateSeriesUnitHints()"></div>
      <div class="fld narrow"><label>Y-Min links</label><input id="cm_ymin" placeholder="auto"></div>
      <div class="fld narrow"><label>Y-Max links</label><input id="cm_ymax" placeholder="auto"></div>
      <div class="fld narrow"><label>Y-Min rechts</label><input id="cm_y2min" placeholder="auto"></div>
      <div class="fld narrow"><label>Y-Max rechts</label><input id="cm_y2max" placeholder="auto"></div>
    </div>
    <div class="field-grid">
      <div class="fld narrow"><label>H&ouml;he</label>
        <select id="cm_height"><option value="s">Klein</option><option value="m">Mittel</option><option value="l">Gro&szlig;</option></select></div>
      <div class="fld"><label>Linienart</label>
        <select id="cm_stepped"><option value="0">Linie</option><option value="1">Stufen (f&uuml;r Schaltzust&auml;nde)</option></select></div>
      <div class="fld"><label>Zeitraum</label><select id="cm_range"></select></div>
    </div>
    <label class="checkbox-row"><input type="checkbox" id="cm_fill"> Fl&auml;che unter den Linien f&uuml;llen</label>
    <div class="modal-actions">
      <button class="btn btn-ghost" onclick="closeModal('chartModal')">Abbrechen</button>
      <button class="btn" onclick="submitChartModal()">Speichern</button>
    </div>
  </div>
</div>

<!-- Modal: Schalter/Slider/Anzeige anlegen/bearbeiten -->
<div class="modal-backdrop" id="widgetModal">
  <div class="modal">
    <h2 id="widgetModalTitle">Element hinzuf&uuml;gen</h2>
    <div class="error-msg" id="widgetModalError"></div>
    <div class="field-grid">
      <div class="fld"><label>Typ</label>
        <select id="wm_type" onchange="updateWidgetTypeFields()">
          <option value="switch">Schalter (AN/AUS)</option>
          <option value="slider">Slider (Zahlenwert)</option>
          <option value="display">Anzeige (nur lesen)</option>
        </select></div>
      <div class="fld"><label>Symbol</label><select id="wm_device"></select></div>
    </div>
    <div class="field-grid">
      <div class="fld"><label>Bezeichnung</label><input id="wm_name" placeholder="z. B. Wohnzimmer Licht"></div>
      <div class="fld"><label>Gruppe</label><select id="wm_group"></select></div>
    </div>
    <label>Status-Topic</label>
    <input id="wm_topic" list="topicDatalist" placeholder="z. B. stat/wz/POWER" style="width:100%; margin-bottom:6px;">
    <div class="discover">
      <input id="wm_filter" placeholder="Empfangene Topics filtern ..." oninput="renderDiscover('wm')">
      <div class="discover-list" id="wm_discover"></div>
    </div>
    <div id="wm_cmdFields">
      <label>Befehls-Topic (optional)</label>
      <input id="wm_cmd" list="topicDatalist" placeholder="leer = an das Status-Topic senden" style="width:100%; margin-bottom:6px;">
      <div class="hint-text">Z.&nbsp;B. bei Tasmota: Status <code>stat/&hellip;/POWER</code>, Befehl <code>cmnd/&hellip;/POWER</code>.</div>
    </div>
    <div id="wm_switchFields" class="field-grid">
      <div class="fld"><label>Payload AN</label><input id="wm_on" placeholder="z. B. 1 oder ON"></div>
      <div class="fld"><label>Payload AUS</label><input id="wm_off" placeholder="z. B. 0 oder OFF"></div>
    </div>
    <div id="wm_sliderFields" class="field-grid">
      <div class="fld narrow"><label>Minimum</label><input id="wm_min" value="0"></div>
      <div class="fld narrow"><label>Maximum</label><input id="wm_max" value="100"></div>
      <div class="fld narrow"><label>Schritt</label><input id="wm_step" value="1"></div>
    </div>
    <div id="wm_displayFields" class="field-grid">
      <div class="fld narrow"><label>Nachkommastellen</label>
        <select id="wm_dec"><option value="">auto</option><option>0</option><option>1</option><option>2</option><option>3</option></select></div>
      <div class="fld"><label>Wert f&uuml;r &bdquo;aktiv&ldquo; (optional)</label><input id="wm_active" placeholder="z. B. ON - f&auml;rbt die Kachel ein"></div>
    </div>
    <div class="field-grid">
      <div class="fld narrow"><label>Einheit</label><input id="wm_unit" placeholder="z. B. %"></div>
    </div>
    <label class="checkbox-row" id="wm_retainRow"><input type="checkbox" id="wm_retain"> Nachrichten mit Retain-Flag senden</label>
    <div class="modal-actions">
      <button class="btn btn-ghost" onclick="closeModal('widgetModal')">Abbrechen</button>
      <button class="btn" onclick="submitWidgetModal()">Speichern</button>
    </div>
  </div>
</div>

<!-- Modal: Virtuelles Topic anlegen/bearbeiten -->
<div class="modal-backdrop" id="virtualModal">
  <div class="modal">
    <h2 id="virtualModalTitle">Virtuelles Topic hinzuf&uuml;gen</h2>
    <div class="error-msg" id="virtualModalError"></div>
    <label>Name (Topic)</label>
    <input id="vm_name" placeholder="z. B. virtual/differenz" style="width:100%; margin-bottom:14px;">
    <div class="field-label">Quell-Topics</div>
    <div id="vm_sources"></div>
    <button class="btn-mini" onclick="addVirtualSource('')" style="margin-bottom:12px;">+ Quell-Topic hinzuf&uuml;gen</button>
    <div class="discover">
      <input id="vm_filter" placeholder="Empfangene Topics filtern ..." oninput="renderDiscover('vm')">
      <div class="discover-list" id="vm_discover"></div>
    </div>
    <div class="field-grid">
      <div class="fld"><label>Formel</label><input id="vm_formula" placeholder="z. B. a - b"></div>
      <div class="fld narrow"><label>Einheit</label><input id="vm_unit" placeholder="z. B. W"></div>
    </div>
    <div class="hint-text">
      Erlaubt: <code>+ - * / // % **</code>, Vergleiche, <code>x if bedingung else y</code> sowie
      <code>abs min max round pow sqrt log log10 exp floor ceil sin cos tan pi</code>.
    </div>
    <div class="status-line" id="vm_testResult" style="margin:-6px 0 12px;"></div>
    <div class="modal-actions">
      <button class="btn btn-ghost" onclick="testVirtual()">Testen</button>
      <button class="btn btn-ghost" onclick="closeModal('virtualModal')">Abbrechen</button>
      <button class="btn" onclick="submitVirtualModal()">Speichern</button>
    </div>
  </div>
</div>

<datalist id="topicDatalist"></datalist>
<div class="toast-container" id="toastContainer"></div>
<script>
/* ======================================================================
   MQTT Dashboard v2 - Frontend
   Bewusst ES5 (var/function/XMLHttpRequest, keine Arrow-Functions,
   keine Template-Strings, kein fetch): laeuft wie v1.9 auch auf alten
   iPads (iOS 9.3+) als Wandanzeige.
   Diagramme: eigener, kleiner Canvas-Renderer statt Chart.js/moment -
   dadurch KEINE Abhaengigkeit von CDN/Internet mehr.
   ====================================================================== */

var APP = {
  cfg: null,
  states: {},          // topic -> {value, numeric, ts, source}
  data: {},            // topic -> {x:[ms], y:[wert]}
  offset: 0,           // Serverzeit - Browserzeit
  lastSince: 0,
  fetchedRangeMs: 0,
  rangeH: 24,
  cols: 1,
  settingsMode: false,
  pollTimer: null,
  statusTimer: null,
  pollSeq: 0,
  topics: [],          // fuer die Topic-Auswahl in den Dialogen
  hover: null,         // {cid, x}
  sliderBusy: {},      // widget-id -> Zeitpunkt der letzten Bedienung
  sliderTimers: {},
  geo: {}              // chart-id -> Geometrie fuer Tooltip
};

var RANGE_CHOICES = [1, 6, 12, 24, 48, 72];

var DEVICES = {
  lamp:        { icon: "&#128161;", color: "#f5c518", label: "Lampe" },
  fan:         { icon: "&#127744;", color: "#18a8f5", label: "L&uuml;fter" },
  camera:      { icon: "&#128247;", color: "#f5603c", label: "Kamera" },
  shutter:     { icon: "&#9776;",   color: "#78b5f5", label: "Rollladen" },
  motion:      { icon: "&#128065;", color: "#f5d018", label: "Bewegungsmelder" },
  plug:        { icon: "&#128268;", color: "#3ddc97", label: "Steckdose" },
  heating:     { icon: "&#128293;", color: "#ff9142", label: "Heizung" },
  ac:          { icon: "&#10052;",  color: "#2ed3d3", label: "Klimaanlage" },
  lock:        { icon: "&#128274;", color: "#b38cff", label: "Schloss" },
  speaker:     { icon: "&#128266;", color: "#18f5e1", label: "Lautsprecher" },
  sensor:      { icon: "&#128202;", color: "#ff7ac6", label: "Sensor" },
  temperature: { icon: "&#127777;", color: "#ff5d5d", label: "Temperatur" },
  power:       { icon: "&#9889;",   color: "#e8b23d", label: "Strom/Leistung" },
  solar:       { icon: "&#9728;",   color: "#ffc93c", label: "Solaranlage" },
  water:       { icon: "&#128167;", color: "#4aa3ff", label: "Wasser/Feuchte" },
  door:        { icon: "&#128682;", color: "#c49a6c", label: "T&uuml;r/Fenster" },
  washer:      { icon: "&#129530;", color: "#5b8cff", label: "Waschmaschine" },
  server:      { icon: "&#128421;", color: "#9aa5b1", label: "Server/PC" },
  generic:     { icon: "&#9881;",   color: "#7bd88f", label: "Ger&auml;t" }
};
var DEVICE_ORDER = ["lamp","plug","heating","ac","fan","shutter","lock","door","motion","camera",
                    "speaker","temperature","water","power","solar","washer","server","sensor","generic"];

var GROUP_COLORS = [
  ["#ff9142","Orange"],["#3ddc97","Gr&uuml;n"],["#4aa3ff","Blau"],["#ff5d5d","Rot"],
  ["#e8b23d","Gelb"],["#b38cff","Lila"],["#2ed3d3","T&uuml;rkis"],["#ff7ac6","Pink"],
  ["#9aa5b1","Grau"],["#7bd88f","Hellgr&uuml;n"],["#c49a6c","Braun"],["#5b8cff","Indigo"]
];
var SERIES_COLORS = ["#ff9142","#3ddc97","#4aa3ff","#ff5d5d","#e8b23d","#b38cff","#2ed3d3","#ff7ac6","#9aa5b1","#7bd88f","#c49a6c","#5b8cff"];
var MONO = "Consolas, 'SFMono-Regular', Menlo, monospace";

/* ---------------------------------------------------------------- Helfer */
function $(id){ return document.getElementById(id); }
function esc(s){
  return String(s === null || s === undefined ? "" : s)
    .replace(/&/g,"&amp;").replace(/</g,"&lt;").replace(/>/g,"&gt;")
    .replace(/"/g,"&quot;").replace(/'/g,"&#39;");
}
function api(method, url, body, cb){
  var x = new XMLHttpRequest();
  x.open(method, url, true);
  x.setRequestHeader("Content-Type", "application/json");
  x.timeout = 15000;
  x.onreadystatechange = function(){
    if(x.readyState !== 4) return;
    var d = null;
    try { d = JSON.parse(x.responseText); } catch(e) {}
    if(x.status >= 200 && x.status < 300){ if(cb) cb(null, d); }
    else if(cb){
      cb((d && d.error) || (x.status === 0 ? "Server nicht erreichbar." : "Fehler " + x.status), d);
    }
  };
  x.send(body ? JSON.stringify(body) : null);
}
function showToast(msg, kind){
  var c = $("toastContainer");
  var el = document.createElement("div");
  el.className = "toast " + (kind === "err" ? "err" : "ok");
  el.textContent = msg;
  c.appendChild(el);
  setTimeout(function(){ if(el.parentNode) el.parentNode.removeChild(el); }, 6000);
}
function lsGet(k, def){ try { var v = localStorage.getItem(k); return v === null ? def : v; } catch(e){ return def; } }
function lsSet(k, v){ try { localStorage.setItem(k, v); } catch(e){} }
function byOrder(a, b){ return (a.order || 0) - (b.order || 0); }
function serverNow(){ return Date.now() + APP.offset; }
function pad2(n){ return n < 10 ? "0" + n : "" + n; }
function fmtClock(ms, sec){
  var d = new Date(ms);
  return pad2(d.getHours()) + ":" + pad2(d.getMinutes()) + (sec ? ":" + pad2(d.getSeconds()) : "");
}
function fmtDay(ms){ var d = new Date(ms); return pad2(d.getDate()) + "." + pad2(d.getMonth() + 1) + "."; }
function fmtNum(v, decimals){
  if(v === null || v === undefined || isNaN(v)) return "–";
  var s;
  if(decimals !== null && decimals !== undefined && decimals !== ""){
    s = Number(v).toFixed(parseInt(decimals, 10));
  } else {
    var a = Math.abs(v);
    var dec = a >= 1000 ? 0 : (a >= 100 ? 1 : (a >= 1 ? 2 : 3));
    s = String(parseFloat(Number(v).toFixed(dec)));
  }
  return s.replace(".", ",");
}
function hexToRgba(hex, a){
  var h = (hex || "#888888").replace("#", "");
  if(h.length !== 6) h = "888888";
  return "rgba(" + parseInt(h.substr(0,2),16) + "," + parseInt(h.substr(2,2),16) + "," + parseInt(h.substr(4,2),16) + "," + a + ")";
}
function findById(list, id){ for(var i = 0; i < list.length; i++){ if(list[i].id === id) return list[i]; } return null; }
function uniq(arr){ var seen = {}, out = []; for(var i = 0; i < arr.length; i++){ if(arr[i] && !seen[arr[i]]){ seen[arr[i]] = 1; out.push(arr[i]); } } return out; }
function bisect(xs, t){ var lo = 0, hi = xs.length; while(lo < hi){ var m = (lo + hi) >>> 1; if(xs[m] < t) lo = m + 1; else hi = m; } return lo; }
function seriesColor(s, i){ return s.color || SERIES_COLORS[i % SERIES_COLORS.length]; }
function groupName(gid){
  var g = gid ? findById(APP.cfg.groups, gid) : null;
  return g ? g.name : "Ohne Gruppe";
}

/* ---------------------------------------------------------- Titel/Header */
function applyTitle(){
  var t = (APP.cfg && APP.cfg.title) || "MQTT Dashboard";
  var parts = t.split(" ");
  var html = parts.length > 1
    ? esc(parts.slice(0, -1).join(" ")) + "<span>" + esc(parts[parts.length - 1]) + "</span>"
    : "<span>" + esc(t) + "</span>";
  $("appTitle").innerHTML = html + ' <span class="ver-badge" id="verBadge">v' + esc(APP.cfg.version) + "</span>";
  document.title = t;
  var am = document.querySelector('meta[name="apple-mobile-web-app-title"]');
  if(am) am.setAttribute("content", t);
}
function buildRangeSwitch(){
  var h = "";
  for(var i = 0; i < RANGE_CHOICES.length; i++){
    var r = RANGE_CHOICES[i];
    h += '<button type="button" class="layout-btn' + (r === APP.rangeH ? " active" : "") + '" onclick="setRange(' + r + ')">' + r + "h</button>";
  }
  $("rangeSwitch").innerHTML = h;
}
function setRange(h){
  APP.rangeH = h;
  lsSet("mqttDashRangeH", String(h));
  buildRangeSwitch();
  if(maxRangeMs() > APP.fetchedRangeMs) loadHistory(); else drawAllCharts();
}
function getLayoutCols(){ var v = parseInt(lsGet("mqttDashLayoutCols", "1"), 10); return (v >= 1 && v <= 4) ? v : 1; }
function setLayoutCols(cols){
  APP.cols = cols;
  var root = $("viewRoot");
  root.className = cols > 1 ? "cols-" + cols : "";
  var btns = $("colSwitch").getElementsByTagName("button");
  for(var i = 0; i < btns.length; i++){
    var on = parseInt(btns[i].getAttribute("data-cols"), 10) === cols;
    btns[i].className = "layout-btn" + (on ? " active" : "");
  }
  lsSet("mqttDashLayoutCols", String(cols));
  drawAllCharts();
}
function setConn(ok, broker, err){
  $("connDot").className = "status-dot" + (ok ? " online" : "");
  var txt;
  if(err) txt = err;
  else if(!broker || !broker.host) txt = "kein Broker";
  else txt = (ok ? "" : "getrennt · ") + broker.host + (broker.port && broker.port !== 1883 ? ":" + broker.port : "");
  $("connText").textContent = txt;
  $("connPill").title = (broker && broker.error) ? broker.error : "Verbindung zum MQTT-Broker";
}

/* -------------------------------------------------------- Konfiguration */
function loadConfig(cb){
  api("GET", "/api/config", null, function(err, d){
    if(err){ showToast("Konfiguration konnte nicht geladen werden: " + err, "err"); setTimeout(function(){ loadConfig(cb); }, 4000); return; }
    APP.cfg = d;
    applyTitle();
    if(cb) cb();
  });
}
function sortedGroups(){ return APP.cfg.groups.slice().sort(byOrder); }
function chartTopics(){
  var t = [];
  var cs = APP.cfg.charts;
  for(var i = 0; i < cs.length; i++) for(var j = 0; j < cs[i].series.length; j++) t.push(cs[i].series[j].topic);
  return uniq(t);
}
function viewTopics(){
  var t = chartTopics();
  var ws = APP.cfg.widgets;
  for(var i = 0; i < ws.length; i++) t.push(ws[i].topic);
  return uniq(t);
}
function maxRangeMs(){
  var h = APP.rangeH;
  var cs = APP.cfg ? APP.cfg.charts : [];
  for(var i = 0; i < cs.length; i++) if(cs[i].range_h && cs[i].range_h > h) h = cs[i].range_h;
  return h * 3600000;
}

/* ============================================================== ANSICHT */
function itemGroup(item, known){ return (item.group_id && known[item.group_id]) ? item.group_id : null; }

function renderView(){
  var cfg = APP.cfg, root = $("viewRoot");
  var groups = sortedGroups();
  var charts = cfg.charts.slice().sort(byOrder);
  var widgets = cfg.widgets.slice().sort(byOrder);
  APP.geo = {};
  if(!charts.length && !widgets.length){
    root.innerHTML = '<div class="empty-state"><h2>Noch nichts angelegt</h2>' +
      '<div>' + (cfg.broker.host ? "Diagramme, Schalter und Anzeigen werden in den Einstellungen angelegt."
                                 : "Zuerst in den Einstellungen den MQTT-Broker eintragen, danach Diagramme, Schalter und Anzeigen anlegen.") + '</div>' +
      '<button class="btn" onclick="enterSettingsMode()">&#9881; Zu den Einstellungen</button></div>';
    return;
  }
  var known = {};
  for(var g = 0; g < groups.length; g++) known[groups[g].id] = 1;
  var sections = [];
  for(g = 0; g < groups.length; g++) sections.push({ id: groups[g].id, name: groups[g].name, color: groups[g].color });
  sections.push({ id: null, name: "Ohne Gruppe", color: "#3a4250" });

  var html = "";
  for(var s = 0; s < sections.length; s++){
    var sec = sections[s], ws = [], cs = [], i;
    for(i = 0; i < widgets.length; i++) if(itemGroup(widgets[i], known) === sec.id) ws.push(widgets[i]);
    for(i = 0; i < charts.length; i++) if(itemGroup(charts[i], known) === sec.id) cs.push(charts[i]);
    if(!ws.length && !cs.length) continue;
    var key = sec.id || "none";
    var collapsed = groups.length && lsGet("mqttDashCollapsed_" + key, "0") === "1";
    html += '<section class="grp' + (collapsed ? " collapsed" : "") + '" id="sec_' + key + '">';
    if(groups.length){
      var cnt = [];
      if(ws.length) cnt.push(ws.length + (ws.length === 1 ? " Element" : " Elemente"));
      if(cs.length) cnt.push(cs.length + (cs.length === 1 ? " Diagramm" : " Diagramme"));
      html += '<div class="room-header" onclick="toggleGroup(\'' + key + '\')"><span class="grp-caret">&#9660;</span>' +
        '<span class="grp-dot" style="background:' + esc(sec.color) + '"></span>' + esc(sec.name) +
        '<span class="grp-count">' + cnt.join(" · ") + "</span></div>";
    }
    html += '<div class="grp-body">';
    if(ws.length){
      html += '<div class="tiles">';
      for(i = 0; i < ws.length; i++) html += tileHtml(ws[i]);
      html += "</div>";
    }
    if(cs.length){
      html += '<div class="charts">';
      for(i = 0; i < cs.length; i++) html += chartCardHtml(cs[i]);
      html += "</div>";
    }
    html += "</div></section>";
  }
  root.innerHTML = html;
  bindChartEvents();
  updateTiles();
  updateLegends();
  drawAllCharts();
}

function toggleGroup(key){
  var el = $("sec_" + key);
  if(!el) return;
  var collapsed = el.className.indexOf("collapsed") < 0;
  el.className = "grp" + (collapsed ? " collapsed" : "");
  lsSet("mqttDashCollapsed_" + key, collapsed ? "1" : "0");
  if(!collapsed) drawAllCharts();
}

/* ------------------------------------------------------------- Kacheln */
function tileHtml(w){
  var dev = DEVICES[w.device] || DEVICES.generic;
  var h = '<div class="tile tile-' + w.type + '" id="tile_' + w.id + '"' +
    (w.type === "switch" ? ' onclick="toggleSwitch(\'' + w.id + '\')"' : "") + ">";
  if(w.type === "switch") h += '<span class="tile-badge" id="tb_' + w.id + '">&ndash;</span>';
  h += '<div class="tile-icon">' + dev.icon + '</div><div class="tile-name">' + esc(w.name) + "</div>";
  h += '<div class="tile-value" id="tv_' + w.id + '">&ndash;</div>';
  if(w.type === "slider"){
    h += '<input type="range" class="tile-range" id="ts_' + w.id + '" min="' + w.min + '" max="' + w.max + '" step="' + w.step +
      '" value="' + w.min + '" oninput="sliderInput(\'' + w.id + '\', this)" onchange="sliderCommit(\'' + w.id + '\', this)">';
  }
  h += '<div class="tile-src" id="tsrc_' + w.id + '"></div></div>';
  return h;
}
function widgetIsOn(w, st){
  if(!st) return false;
  if(w.type === "switch") return st.value === w.payload_on;
  if(w.type === "display") return !!w.payload_on && st.value === w.payload_on;
  return false;
}
function updateTiles(){
  var ws = APP.cfg.widgets;
  for(var i = 0; i < ws.length; i++){
    var w = ws[i], tile = $("tile_" + w.id);
    if(!tile) continue;
    var st = APP.states[w.topic], dev = DEVICES[w.device] || DEVICES.generic;
    var on = widgetIsOn(w, st);
    tile.className = "tile tile-" + w.type + (on ? " on" : "");
    tile.style.borderColor = on ? dev.color : "";
    tile.style.backgroundColor = on ? hexToRgba(dev.color, 0.16) : "";
    var val = "–", unit = w.unit ? " " + w.unit : "";
    if(st){
      if(w.type === "switch"){
        val = st.value === w.payload_on ? "AN" : (st.value === w.payload_off ? "AUS" : st.value);
      } else if(w.type === "display"){
        val = st.numeric !== null && st.numeric !== undefined ? fmtNum(st.numeric, w.decimals) : st.value;
      } else {
        val = st.numeric !== null && st.numeric !== undefined ? fmtNum(st.numeric, null) : st.value;
      }
    }
    var tv = $("tv_" + w.id);
    if(w.type === "display" && st && unit) tv.innerHTML = esc(val) + "<small>" + esc(w.unit) + "</small>";
    else tv.textContent = val + (st && w.type !== "switch" ? unit : "");
    var tb = $("tb_" + w.id);
    if(tb){ tb.textContent = on ? "an" : "aus"; tb.style.backgroundColor = on ? dev.color : ""; }
    var src = $("tsrc_" + w.id);
    src.textContent = !st ? "" : (st.source === "self" ? "● eigen" : (st.source === "virtual" ? "◆ virtuell" : (st.source === "internet" ? "◆ Internet" : "○ extern")));
    if(w.type === "slider" && st && st.numeric !== null && st.numeric !== undefined){
      var busy = APP.sliderBusy[w.id] && (Date.now() - APP.sliderBusy[w.id] < 2500);
      if(!busy) $("ts_" + w.id).value = st.numeric;
    }
  }
}
function publish(topic, payload, retain){
  api("POST", "/api/publish", { topic: topic, payload: payload, retain: !!retain }, function(err){
    if(err) showToast(err, "err");
  });
}
function toggleSwitch(id){
  var w = findById(APP.cfg.widgets, id);
  if(!w) return;
  var on = widgetIsOn(w, APP.states[w.topic]);
  publish(w.command_topic || w.topic, on ? w.payload_off : w.payload_on, w.retain);
}
function sliderInput(id, el){
  var w = findById(APP.cfg.widgets, id);
  if(!w) return;
  APP.sliderBusy[id] = Date.now();
  $("tv_" + id).textContent = fmtNum(parseFloat(el.value), null) + (w.unit ? " " + w.unit : "");
  clearTimeout(APP.sliderTimers[id]);
  APP.sliderTimers[id] = setTimeout(function(){ publish(w.command_topic || w.topic, el.value, w.retain); }, 250);
}
function sliderCommit(id, el){
  var w = findById(APP.cfg.widgets, id);
  if(!w) return;
  APP.sliderBusy[id] = Date.now();
  clearTimeout(APP.sliderTimers[id]);
  publish(w.command_topic || w.topic, el.value, w.retain);
}

/* ---------------------------------------------------------- Diagramme */
/* v2.2.0: Einheit je Topic. Wirksame Einheit = eigene Einheit des Topics,
   sonst die Standard-Einheit des Diagramms. Achse "auto": gleiche Einheit wie
   das erste Topic -> links, andere Einheit -> rechts (eigene Skala). */
function seriesUnit(c, s){ return (s && s.unit) || c.unit || ""; }
function seriesAxes(c){
  var first = c.series.length ? seriesUnit(c, c.series[0]) : "", out = [], anyL = false, i;
  for(i = 0; i < c.series.length; i++){
    var s = c.series[i], ax = s.axis === "right" ? "R" : (s.axis === "left" ? "L" : (seriesUnit(c, s) === first ? "L" : "R"));
    if(ax === "L") anyL = true;
    out.push(ax);
  }
  if(!anyL) for(i = 0; i < out.length; i++) out[i] = "L";   /* alles rechts -> eine Achse links */
  return out;
}
function axisUnits(c, axes, which){
  var u = [];
  for(var i = 0; i < c.series.length; i++) if(axes[i] === which) u.push(seriesUnit(c, c.series[i]));
  return uniq(u);
}
function chartCardHtml(c){
  var h = '<div class="chart-card" id="cc_' + c.id + '"><div class="card-head"><div><span class="name">' + esc(c.name) + "</span>";
  var units = [];
  for(var u = 0; u < c.series.length; u++) units.push(seriesUnit(c, c.series[u]));
  units = uniq(units);
  if(units.length) h += '<span class="type-badge">' + esc(units.join(" \u00b7 ")) + "</span>";
  if(c.range_h) h += '<span class="type-badge">' + c.range_h + " h</span>";
  h += '</div></div><div class="legend">';
  for(var i = 0; i < c.series.length; i++){
    var s = c.series[i];
    h += '<span class="legend-chip" title="' + esc(s.topic) + '"><i style="background:' + esc(seriesColor(s, i)) + '"></i>' +
      '<span class="lg-label">' + esc(s.label || s.topic) + '</span><b id="lv_' + c.id + "_" + i + '">&ndash;</b></span>';
  }
  h += '</div><div class="chart-box h-' + (c.height || "m") + '"><canvas id="cv_' + c.id + '"></canvas>' +
    '<div class="chart-empty" id="ce_' + c.id + '">Keine Daten im Zeitraum</div></div></div>';
  return h;
}
function updateLegends(){
  var cs = APP.cfg.charts;
  for(var i = 0; i < cs.length; i++){
    for(var j = 0; j < cs[i].series.length; j++){
      var el = $("lv_" + cs[i].id + "_" + j);
      if(!el) continue;
      var st = APP.states[cs[i].series[j].topic], un = seriesUnit(cs[i], cs[i].series[j]);
      el.textContent = st ? (st.numeric !== null && st.numeric !== undefined ? fmtNum(st.numeric, null) + (un ? " " + un : "") : st.value) : "\u2013";
    }
  }
}
function bindChartEvents(){
  var cs = APP.cfg.charts;
  for(var i = 0; i < cs.length; i++){
    var cv = $("cv_" + cs[i].id);
    if(!cv) continue;
    (function(cid, canvas){
      function at(ev){
        var r = canvas.getBoundingClientRect();
        var p = ev.touches && ev.touches.length ? ev.touches[0] : ev;
        APP.hover = { cid: cid, x: p.clientX - r.left };
        drawChartById(cid);
      }
      function leave(){ if(APP.hover && APP.hover.cid === cid){ APP.hover = null; drawChartById(cid); } }
      canvas.addEventListener("mousemove", at);
      canvas.addEventListener("mouseleave", leave);
      canvas.addEventListener("touchstart", at);
      canvas.addEventListener("touchmove", at);
      canvas.addEventListener("touchend", function(){ setTimeout(leave, 2500); });
    })(cs[i].id, cv);
  }
}
function drawAllCharts(){
  if(!APP.cfg || APP.settingsMode) return;
  for(var i = 0; i < APP.cfg.charts.length; i++) drawChart(APP.cfg.charts[i]);
}
function drawChartById(cid){ var c = findById(APP.cfg.charts, cid); if(c) drawChart(c); }

function niceStep(raw){
  if(raw <= 0 || !isFinite(raw)) return 1;
  var p = Math.pow(10, Math.floor(Math.log(raw) / Math.LN10)), f = raw / p;
  return (f <= 1 ? 1 : f <= 2 ? 2 : f <= 2.5 ? 2.5 : f <= 5 ? 5 : 10) * p;
}
var TIME_STEPS = [60000, 300000, 600000, 900000, 1800000, 3600000, 7200000, 10800000, 21600000, 43200000, 86400000];

/* Pixelweise min/max-Reduktion: haelt Spitzen sichtbar, egal wie viele Punkte */
function pathIndices(d, from, end, X){
  var out = [], col = null, mn = 0, mx = 0, first = 0, last = 0;
  function flush(){
    if(col === null) return;
    var idx = [first, mn, mx, last].sort(function(a, b){ return a - b; });
    for(var q = 0; q < idx.length; q++) if(!out.length || out[out.length - 1] !== idx[q]) out.push(idx[q]);
  }
  for(var k = from; k < end; k++){
    var c = Math.floor(X(d.x[k]));
    if(c !== col){ flush(); col = c; mn = mx = first = last = k; }
    else { if(d.y[k] < d.y[mn]) mn = k; if(d.y[k] > d.y[mx]) mx = k; last = k; }
  }
  flush();
  return out;
}

function makeAxis(mn, mx, any, fMin, fMax, h){
  var fixedMin = fMin !== null && fMin !== undefined, fixedMax = fMax !== null && fMax !== undefined;
  if(!any){ mn = 0; mx = 1; }
  if(mx - mn < 1e-9){ mn -= 1; mx += 1; }
  else { var pad = (mx - mn) * 0.08; if(!fixedMin) mn -= pad; if(!fixedMax) mx += pad; }
  if(fixedMin) mn = fMin;
  if(fixedMax) mx = fMax;
  if(mx <= mn) mx = mn + 1;
  var step = niceStep((mx - mn) / (h < 200 ? 3 : 5)), ticks = [], v = Math.ceil(mn / step - 1e-9) * step;
  for(; v <= mx + 1e-9 && ticks.length < 20; v += step) ticks.push(Math.abs(v) < step * 1e-9 ? 0 : v);
  return { min: mn, max: mx, ticks: ticks };
}
function drawChart(c){
  var cv = $("cv_" + c.id);
  if(!cv || !cv.getContext) return;
  var box = cv.parentNode, w = box.clientWidth, h = box.clientHeight;
  if(!w || !h) return;
  var dpr = window.devicePixelRatio || 1;
  if(cv.width !== Math.round(w * dpr) || cv.height !== Math.round(h * dpr)){
    cv.width = Math.round(w * dpr); cv.height = Math.round(h * dpr);
  }
  var ctx = cv.getContext("2d");
  ctx.setTransform(dpr, 0, 0, dpr, 0, 0);
  ctx.clearRect(0, 0, w, h);

  var rangeMs = (c.range_h || APP.rangeH) * 3600000;
  var t1 = serverNow(), t0 = t1 - rangeMs;
  var axes = seriesAxes(c), ser = [], i, k, anyAll = false;
  var rng = { L: { min: Infinity, max: -Infinity, any: false, n: 0 }, R: { min: Infinity, max: -Infinity, any: false, n: 0 } };
  for(i = 0; i < c.series.length; i++){
    var s = c.series[i], d = APP.data[s.topic], col = seriesColor(s, i), ax = axes[i], r = rng[ax];
    r.n++;
    if(!d || !d.x.length){ ser.push({ s: s, col: col, d: null, ax: ax, unit: seriesUnit(c, s) }); continue; }
    var st = bisect(d.x, t0), en = d.x.length;
    for(k = st; k < en; k++){ var v = d.y[k]; if(v < r.min) r.min = v; if(v > r.max) r.max = v; r.any = true; }
    var from = st;
    if(st > 0){
      from = st - 1;
      if(c.stepped || st < en){ var pv = d.y[st - 1]; if(pv < r.min) r.min = pv; if(pv > r.max) r.max = pv; r.any = true; }
    }
    if(r.any) anyAll = true;
    ser.push({ s: s, col: col, d: d, from: from, end: en, st: st, ax: ax, unit: seriesUnit(c, s) });
  }
  $("ce_" + c.id).style.display = anyAll ? "none" : "block";
  var hasR = rng.R.n > 0;
  var A = { L: makeAxis(rng.L.min, rng.L.max, rng.L.any, c.y_min, c.y_max, h) };
  if(hasR) A.R = makeAxis(rng.R.min, rng.R.max, rng.R.any, c.y2_min, c.y2_max, h);
  var uL = axisUnits(c, axes, "L").join(" / "), uR = hasR ? axisUnits(c, axes, "R").join(" / ") : "";

  ctx.font = "10px " + MONO;
  function labW(ax){ var m = 0; for(var q = 0; q < ax.ticks.length; q++){ var lw = ctx.measureText(fmtNum(ax.ticks[q], null)).width; if(lw > m) m = lw; } return m; }
  var showUnits = !!(uL || uR);
  var padL = Math.ceil(Math.max(labW(A.L), uL ? ctx.measureText(uL).width - 4 : 0)) + 12;
  var padR = hasR ? Math.ceil(Math.max(labW(A.R), uR ? ctx.measureText(uR).width - 4 : 0)) + 12 : 10;
  var padT = showUnits ? 18 : 8, padB = 20;
  var pw = Math.max(10, w - padL - padR), ph = Math.max(10, h - padT - padB);
  function X(t){ return padL + (t - t0) / rangeMs * pw; }
  function mkY(ax){ return function(v){ return padT + (ax.max - v) / (ax.max - ax.min) * ph; }; }
  var Y = { L: mkY(A.L) };
  if(hasR) Y.R = mkY(A.R);

  /* Raster (linke Achse) + Beschriftung beider Achsen */
  ctx.strokeStyle = "#242a33"; ctx.lineWidth = 1; ctx.fillStyle = "#8891a0";
  ctx.textAlign = "right"; ctx.textBaseline = "middle";
  for(i = 0; i < A.L.ticks.length; i++){
    var yy = Math.round(Y.L(A.L.ticks[i])) + 0.5;
    ctx.beginPath(); ctx.moveTo(padL, yy); ctx.lineTo(padL + pw, yy); ctx.stroke();
    ctx.fillText(fmtNum(A.L.ticks[i], null), padL - 6, yy);
  }
  if(hasR){
    ctx.textAlign = "left";
    for(i = 0; i < A.R.ticks.length; i++){
      var yr = Math.round(Y.R(A.R.ticks[i])) + 0.5;
      ctx.beginPath(); ctx.moveTo(padL + pw, yr); ctx.lineTo(padL + pw + 4, yr); ctx.stroke();
      ctx.fillText(fmtNum(A.R.ticks[i], null), padL + pw + 6, yr);
    }
  }
  /* Einheiten ueber den Achsen; bei zwei Achsen in der Farbe des ersten Topics der Achse */
  if(showUnits){
    ctx.textBaseline = "top";
    var colL = "#8891a0", colR = "#8891a0";
    if(hasR){ for(i = 0; i < ser.length; i++){ if(ser[i].ax === "L" && colL === "#8891a0") colL = ser[i].col; if(ser[i].ax === "R" && colR === "#8891a0") colR = ser[i].col; } }
    if(uL){ ctx.textAlign = "left"; ctx.fillStyle = colL; ctx.fillText(uL, 2, 1); }
    if(uR){ ctx.textAlign = "right"; ctx.fillStyle = colR; ctx.fillText(uR, w - 2, 1); }
    ctx.fillStyle = "#8891a0";
  }
  /* Zeitachse (in lokaler Zeit ausgerichtet) */
  var maxTicks = Math.max(2, Math.floor(pw / 72)), xStep = TIME_STEPS[TIME_STEPS.length - 1];
  for(i = 0; i < TIME_STEPS.length; i++){ if(rangeMs / TIME_STEPS[i] <= maxTicks){ xStep = TIME_STEPS[i]; break; } }
  var tz = -new Date(t0).getTimezoneOffset() * 60000;
  ctx.textAlign = "center"; ctx.textBaseline = "top";
  for(var tt = Math.ceil((t0 + tz) / xStep) * xStep - tz; tt <= t1; tt += xStep){
    var xx = Math.round(X(tt)) + 0.5;
    ctx.beginPath(); ctx.moveTo(xx, padT); ctx.lineTo(xx, padT + ph); ctx.stroke();
    var dt = new Date(tt);
    var lbl = (xStep >= 86400000 || (dt.getHours() === 0 && dt.getMinutes() === 0 && rangeMs > 6 * 3600000)) ? fmtDay(tt) : fmtClock(tt);
    ctx.fillText(lbl, Math.min(Math.max(xx, padL + 14), padL + pw - 14), padT + ph + 5);
  }

  /* Linien */
  ctx.save();
  ctx.beginPath(); ctx.rect(padL, padT - 1, pw + 1, ph + 2); ctx.clip();
  ctx.lineJoin = "round"; ctx.lineCap = "round";
  for(i = 0; i < ser.length; i++){
    var sr = ser[i];
    sr.Y = Y[sr.ax];
    if(!sr.d) continue;
    var idx = pathIndices(sr.d, sr.from, sr.end, X);
    if(!idx.length) continue;
    var dd = sr.d, firstX = null, lastX = null, lastY = null, YY = sr.Y, ax0 = A[sr.ax];
    ctx.beginPath();
    for(k = 0; k < idx.length; k++){
      var px = X(dd.x[idx[k]]), py = YY(dd.y[idx[k]]);
      if(firstX === null){ ctx.moveTo(px, py); firstX = px; }
      else if(c.stepped){ ctx.lineTo(px, lastY); ctx.lineTo(px, py); }
      else ctx.lineTo(px, py);
      lastX = px; lastY = py;
    }
    if(c.stepped){ ctx.lineTo(padL + pw, lastY); lastX = padL + pw; }
    if(idx.length === 1 && !c.stepped){ ctx.arc(lastX, lastY, 1.5, 0, Math.PI * 2); }
    ctx.strokeStyle = sr.col; ctx.lineWidth = 1.8; ctx.stroke();
    if(c.fill){
      var base = YY(Math.max(ax0.min, Math.min(ax0.max, 0 >= ax0.min && 0 <= ax0.max ? 0 : ax0.min)));
      ctx.lineTo(lastX, base); ctx.lineTo(firstX, base); ctx.closePath();
      ctx.fillStyle = hexToRgba(sr.col, 0.12); ctx.fill();
    }
  }
  ctx.restore();

  APP.geo[c.id] = { t0: t0, rangeMs: rangeMs, padL: padL, pw: pw, padT: padT, ph: ph, ser: ser };
  if(APP.hover && APP.hover.cid === c.id) drawTooltip(c, ctx, w, h);
}

function drawTooltip(c, ctx, w, h){
  var g = APP.geo[c.id], hx = APP.hover.x;
  if(!g || hx < g.padL || hx > g.padL + g.pw) return;
  var t = g.t0 + (hx - g.padL) / g.pw * g.rangeMs;
  ctx.strokeStyle = "rgba(229,232,236,.35)"; ctx.lineWidth = 1;
  ctx.beginPath(); ctx.moveTo(Math.round(hx) + 0.5, g.padT); ctx.lineTo(Math.round(hx) + 0.5, g.padT + g.ph); ctx.stroke();
  var lines = [], i, tShown = null;
  for(i = 0; i < g.ser.length; i++){
    var sr = g.ser[i];
    if(!sr.d) continue;
    var d = sr.d, k = bisect(d.x, t), best = -1;
    if(c.stepped){ best = k < d.x.length && d.x[k] === t ? k : k - 1; }
    else {
      if(k < d.x.length) best = k;
      if(k > 0 && (best < 0 || Math.abs(d.x[k - 1] - t) < Math.abs(d.x[best] - t))) best = k - 1;
    }
    if(best < 0 || best >= d.x.length || d.x[best] < g.t0 - g.rangeMs * 0.02 && !c.stepped) continue;
    if(!c.stepped && Math.abs(d.x[best] - t) > g.rangeMs / 12) continue;
    var py = sr.Y(d.y[best]);
    var px = c.stepped ? hx : g.padL + (d.x[best] - g.t0) / g.rangeMs * g.pw;
    if(!c.stepped && tShown === null) tShown = d.x[best];
    ctx.fillStyle = sr.col; ctx.beginPath(); ctx.arc(px, py, 3.5, 0, Math.PI * 2); ctx.fill();
    lines.push({ col: sr.col, txt: (sr.s.label || sr.s.topic) + ": " + fmtNum(d.y[best], null) + (sr.unit ? " " + sr.unit : "") });
  }
  if(!lines.length) return;
  var tsTxt = fmtDay(tShown || t) + " " + fmtClock(tShown || t, true);
  ctx.font = "11px " + MONO;
  var bw = ctx.measureText(tsTxt).width;
  for(i = 0; i < lines.length; i++){ if(lines[i].txt.length > 48) lines[i].txt = lines[i].txt.substr(0, 46) + "…"; bw = Math.max(bw, ctx.measureText(lines[i].txt).width + 16); }
  bw += 16;
  var bh = 22 + lines.length * 16, bx = hx + 12, by = g.padT + 6;
  if(bx + bw > w - 4) bx = hx - 12 - bw;
  if(bx < 2) bx = 2;
  ctx.fillStyle = "rgba(18,21,26,.95)"; ctx.strokeStyle = "#3a4250";
  ctx.beginPath(); ctx.rect(bx, by, bw, bh); ctx.fill(); ctx.stroke();
  ctx.textAlign = "left"; ctx.textBaseline = "top"; ctx.fillStyle = "#8891a0";
  ctx.fillText(tsTxt, bx + 8, by + 6);
  for(i = 0; i < lines.length; i++){
    ctx.fillStyle = lines[i].col; ctx.fillRect(bx + 8, by + 25 + i * 16, 8, 8);
    ctx.fillStyle = "#e5e8ec"; ctx.fillText(lines[i].txt, bx + 22, by + 22 + i * 16);
  }
}

/* --------------------------------------------------------- Datenabruf */
function loadHistory(){
  var range = maxRangeMs(), seq = ++APP.pollSeq;
  clearTimeout(APP.pollTimer);
  api("POST", "/api/history", { topics: viewTopics(), chart_topics: chartTopics(), range_ms: range, max_points: 1500 }, function(err, d){
    if(seq !== APP.pollSeq) return;
    if(err){ setConn(false, null, err); APP.pollTimer = setTimeout(loadHistory, 4000); return; }
    APP.offset = d.now - Date.now();
    APP.lastSince = d.now;
    APP.fetchedRangeMs = range;
    APP.data = {};
    for(var t in d.points){
      if(!d.points.hasOwnProperty(t)) continue;
      var xs = [], ys = [], pts = d.points[t];
      for(var i = 0; i < pts.length; i++){ xs.push(pts[i][0]); ys.push(pts[i][1]); }
      APP.data[t] = { x: xs, y: ys };
    }
    mergeStates(d.states);
    updateTiles(); updateLegends(); drawAllCharts();
    APP.pollTimer = setTimeout(poll, 2000);
  });
}
function mergeStates(states){ for(var t in states){ if(states.hasOwnProperty(t)) APP.states[t] = states[t]; } }
/* v2.0.3: Ausduennen im Browser zeitbasiert (min/max je Zeitabschnitt) statt
   wie bisher wiederholt jede zweite aeltere Messung zu verwerfen - das hat
   bei lange offenen Seiten die aelteren Abschnitte immer weiter ausgeduennt.
   Das Verfahren ist stabil: bereits verdichtete Abschnitte bleiben gleich. */
function compactSeries(d, olderThan, bucketMs){
  var cut = bisect(d.x, olderThan);
  if(cut < 2) return;
  var nx = [], ny = [], cur = null, mn = -1, mx = -1;
  function flush(){
    if(mn < 0) return;
    var a = Math.min(mn, mx), b = Math.max(mn, mx);
    nx.push(d.x[a]); ny.push(d.y[a]);
    if(b !== a && d.y[b] !== d.y[a]){ nx.push(d.x[b]); ny.push(d.y[b]); }
  }
  for(var i = 0; i < cut; i++){
    var bk = Math.floor(d.x[i] / bucketMs);
    if(bk !== cur){ flush(); cur = bk; mn = mx = i; }
    else { if(d.y[i] < d.y[mn]) mn = i; if(d.y[i] > d.y[mx]) mx = i; }
  }
  flush();
  d.x = nx.concat(d.x.slice(cut)); d.y = ny.concat(d.y.slice(cut));
}
function trimData(){
  var now = serverNow(), cutoff = now - APP.fetchedRangeMs - 60000;
  var bucketMs = Math.max(15000, Math.round(APP.fetchedRangeMs / 2000));
  for(var t in APP.data){
    if(!APP.data.hasOwnProperty(t)) continue;
    var d = APP.data[t], k = bisect(d.x, cutoff);
    if(k > 1){ d.x = d.x.slice(k - 1); d.y = d.y.slice(k - 1); }
    if(d.x.length > 6000) compactSeries(d, now - 3600000, bucketMs);
  }
}
function poll(){
  clearTimeout(APP.pollTimer);
  if(APP.settingsMode) return;
  var seq = ++APP.pollSeq;
  api("POST", "/api/live", { since: APP.lastSince, topics: viewTopics(), chart_topics: chartTopics() }, function(err, d){
    if(seq !== APP.pollSeq || APP.settingsMode) return;
    if(err){ setConn(false, null, err); APP.pollTimer = setTimeout(poll, 4000); return; }
    APP.offset = d.now - Date.now();
    APP.lastSince = d.now;
    setConn(d.connected, d.broker);
    mergeStates(d.states);
    for(var t in d.points){
      if(!d.points.hasOwnProperty(t)) continue;
      var arr = APP.data[t] || (APP.data[t] = { x: [], y: [] }), pts = d.points[t];
      for(var i = 0; i < pts.length; i++){
        if(arr.x.length && pts[i][0] <= arr.x[arr.x.length - 1]) continue;
        arr.x.push(pts[i][0]); arr.y.push(pts[i][1]);
      }
    }
    trimData();
    updateTiles(); updateLegends(); drawAllCharts();
    APP.pollTimer = setTimeout(poll, 2000);
  });
}

/* ========================================================= EINSTELLUNGEN */
function enterSettingsMode(){
  APP.settingsMode = true;
  APP.pollSeq++;
  clearTimeout(APP.pollTimer);
  $("operatorControls").style.display = "none";
  $("settingsModeControls").style.display = "";
  $("viewRoot").style.display = "none";
  $("settingsPanel").style.display = "block";
  window.scrollTo(0, 0);
  loadConfig(function(){
    fillBrokerForm();
    fillGeneralForm();
    fillInternetForm();
    refreshSettingsLists();
    $("migrationNotice").style.display = APP.cfg.migrated_from_legacy ? "block" : "none";
  });
  loadTopics();
  pollStatus();
}
function exitSettingsMode(){
  APP.settingsMode = false;
  clearTimeout(APP.statusTimer);
  $("operatorControls").style.display = "";
  $("settingsModeControls").style.display = "none";
  $("settingsPanel").style.display = "none";
  $("viewRoot").style.display = "";
  window.scrollTo(0, 0);
  loadConfig(function(){ renderView(); loadHistory(); });
}
function reloadConfigAndLists(){ loadConfig(refreshSettingsLists); }
function refreshSettingsLists(){
  renderGroupsList(); renderChartsList(); renderWidgetsList(); renderVirtualList();
}
function pollStatus(){
  clearTimeout(APP.statusTimer);
  if(!APP.settingsMode) return;
  api("GET", "/api/status", null, function(err, d){
    if(!APP.settingsMode) return;
    var el = $("brokerStatus");
    if(err){ el.className = "status-line err"; el.textContent = err; }
    else {
      var b = d.broker;
      if(!b.host){ el.className = "status-line"; el.textContent = "Kein Broker eingetragen."; }
      else if(b.connected){ el.className = "status-line ok"; el.textContent = "● Verbunden mit " + b.host + ":" + b.port + " · " + d.topic_count + " Topics empfangen"; }
      else { el.className = "status-line err"; el.textContent = "○ Nicht verbunden mit " + b.host + ":" + b.port + (b.error ? " – " + b.error : ""); }
      APP.vstatus = d.virtual;
      updateInternetStatus(d.internet);
      updateVirtualStatus();
    }
    APP.statusTimer = setTimeout(pollStatus, 3000);
  });
}

/* ------------------------------------------------- Allgemein & Broker */
function updateDownloadLink(){
  $("dl_link").href = "/api/config/download" + ($("dl_pw").checked ? "?password=1" : "");
}
/* ------------------------------------------------ Internet-Topics */
var WEATHER_META = [["temperature", "Temperatur"], ["apparent", "Gef\u00fchlte Temperatur"],
                    ["humidity", "Luftfeuchte"], ["wind", "Windgeschwindigkeit"],
                    ["radiation", "Sonneneinstrahlung (Globalstrahlung)"]];
var PRICE_META = [["current", "Aktueller Preis"], ["min", "Heute Minimum"], ["max", "Heute Maximum"],
                  ["avg", "Heute Mittelwert"], ["total", "Endpreis (Aufschlag + MwSt)"]];
var INET = { loc: null };
function inetRowsHtml(prefix, meta, values){
  var h = "";
  for(var i = 0; i < meta.length; i++){
    var k = meta[i][0], v = values[k] || { enabled: false, topic: "" };
    h += '<div class="inet-row"><label class="checkbox-row"><input type="checkbox" id="' + prefix + '_en_' + k + '"' + (v.enabled ? " checked" : "") +
      ' onchange="updateInetPreview()"> ' + meta[i][1] + "</label>" +
      '<input class="inet-topic" id="' + prefix + '_tp_' + k + '" value="' + esc(v.topic) + '" oninput="updateInetPreview()" placeholder="Unter-Topic">' +
      '<span class="inet-val" id="' + prefix + '_val_' + k + '">&ndash;</span>' +
      '<span class="inet-full" id="' + prefix + '_full_' + k + '"></span></div>';
  }
  return h;
}
function fillInternetForm(){
  var c = APP.cfg.internet, i, h;
  $("in_base").value = c.base_topic;
  $("in_publish").checked = !!c.publish;
  $("in_retain").checked = !!c.retain;
  $("iw_enabled").checked = !!c.weather.enabled;
  $("iw_query").value = "";
  $("iw_results").style.display = "none";
  INET.loc = c.weather.latitude !== null && c.weather.latitude !== undefined
    ? { label: c.weather.location, latitude: c.weather.latitude, longitude: c.weather.longitude } : null;
  showSelectedLocation();
  h = "";
  var ivs = APP.cfg.weather_intervals || [5, 10, 15, 30, 60];
  for(i = 0; i < ivs.length; i++) h += '<option value="' + ivs[i] + '"' + (ivs[i] === c.weather.interval_min ? " selected" : "") + ">alle " + ivs[i] + " min</option>";
  $("iw_interval").innerHTML = h;
  $("iw_rows").innerHTML = inetRowsHtml("iw", WEATHER_META, c.weather.values);
  $("ip_enabled").checked = !!c.price.enabled;
  h = "";
  var zs = APP.cfg.price_zones || [["DE-LU", "Deutschland / Luxemburg"]];
  for(i = 0; i < zs.length; i++) h += '<option value="' + esc(zs[i][0]) + '"' + (zs[i][0] === c.price.zone ? " selected" : "") + ">" + esc(zs[i][1]) + " (" + esc(zs[i][0]) + ")</option>";
  $("ip_zone").innerHTML = h;
  $("ip_unit").value = c.price.unit;
  $("ip_surcharge").value = String(c.price.surcharge_ct).replace(".", ",");
  $("ip_vat").value = String(c.price.vat_pct).replace(".", ",");
  $("ip_rows").innerHTML = inetRowsHtml("ip", PRICE_META, c.price.values);
  updateInetPreview();
}
function showSelectedLocation(){
  var el = $("iw_selected");
  if(INET.loc){
    el.className = "status-line ok";
    el.textContent = "Ort: " + (INET.loc.label || "") + " (" + fmtNum(INET.loc.latitude, 2) + "\u00b0, " + fmtNum(INET.loc.longitude, 2) + "\u00b0)";
  } else { el.className = "status-line"; el.textContent = "Noch kein Ort gew\u00e4hlt."; }
}
function inetFullTopic(sub){
  var base = $("in_base").value.replace(/^\/+|\/+$/g, "");
  sub = (sub || "").replace(/^\/+|\/+$/g, "");
  return base ? base + "/" + sub : sub;
}
function updateInetPreview(){
  var groups = [["iw", WEATHER_META], ["ip", PRICE_META]];
  for(var g = 0; g < groups.length; g++){
    for(var i = 0; i < groups[g][1].length; i++){
      var k = groups[g][1][i][0], p = groups[g][0];
      var en = $(p + "_en_" + k), full = $(p + "_full_" + k);
      if(!en || !full) continue;
      full.textContent = en.checked ? "\u2192 " + inetFullTopic($(p + "_tp_" + k).value) : "";
      full.style.display = en.checked ? "" : "none";
    }
  }
}
function searchLocation(){
  var q = $("iw_query").value.replace(/^\s+|\s+$/g, ""), box = $("iw_results");
  if(q.length < 2){ showToast("Bitte einen Ort oder eine PLZ eingeben.", "err"); return; }
  box.style.display = "block";
  box.innerHTML = '<div class="discover-empty">Suche \u2026</div>';
  api("GET", "/api/internet/geocode?name=" + encodeURIComponent(q), null, function(err, d){
    if(err){ box.innerHTML = '<div class="discover-empty" style="color:var(--danger)">' + esc(err) + "</div>"; return; }
    INET.results = d.results;
    if(!d.results.length){ box.innerHTML = '<div class="discover-empty">Kein Ort gefunden.</div>'; return; }
    var h = "";
    for(var i = 0; i < d.results.length; i++){
      var r = d.results[i];
      h += '<div class="discover-row" onclick="pickLocation(' + i + ')"><span class="dv-t">' + esc(r.label) + '</span><span class="dv-v">' +
        fmtNum(r.latitude, 2) + "\u00b0, " + fmtNum(r.longitude, 2) + "\u00b0</span></div>";
    }
    box.innerHTML = h;
  });
}
function pickLocation(i){
  var r = INET.results[i];
  INET.loc = { label: r.label, latitude: r.latitude, longitude: r.longitude };
  $("iw_results").style.display = "none";
  $("iw_enabled").checked = true;
  showSelectedLocation();
}
function collectInetValues(prefix, meta){
  var out = {};
  for(var i = 0; i < meta.length; i++){
    var k = meta[i][0];
    out[k] = { enabled: $(prefix + "_en_" + k).checked, topic: $(prefix + "_tp_" + k).value };
  }
  return out;
}
function saveInternet(){
  var payload = {
    base_topic: $("in_base").value, publish: $("in_publish").checked, retain: $("in_retain").checked,
    weather: { enabled: $("iw_enabled").checked, location: INET.loc ? INET.loc.label : "",
               latitude: INET.loc ? INET.loc.latitude : null, longitude: INET.loc ? INET.loc.longitude : null,
               interval_min: parseInt($("iw_interval").value, 10), values: collectInetValues("iw", WEATHER_META) },
    price: { enabled: $("ip_enabled").checked, zone: $("ip_zone").value, unit: $("ip_unit").value,
             surcharge_ct: $("ip_surcharge").value, vat_pct: $("ip_vat").value, values: collectInetValues("ip", PRICE_META) }
  };
  api("PUT", "/api/internet", payload, function(err){
    if(err){ showToast(err, "err"); return; }
    showToast("Internet-Topics gespeichert \u2013 Werte werden abgerufen \u2026");
    loadConfig(function(){ fillInternetForm(); });
    setTimeout(pollStatus, 2500);
    setTimeout(pollStatus, 6000);
  });
}
function refreshInternet(){
  api("POST", "/api/internet/refresh", null, function(err){
    if(err){ showToast(err, "err"); return; }
    showToast("Abruf gestartet \u2026");
    setTimeout(pollStatus, 2500);
  });
}
function fmtAgo(ms){
  if(!ms) return "";
  var d = new Date(ms);
  return fmtDay(ms) + " " + fmtClock(ms);
}
function updateInternetStatus(st){
  if(!st || !$("iw_status")) return;
  var parts = [["iw", "weather", WEATHER_META], ["ip", "price", PRICE_META]];
  for(var p = 0; p < parts.length; p++){
    var pre = parts[p][0], s = st[parts[p][1]], meta = parts[p][2], el = $(pre + "_status");
    for(var i = 0; i < meta.length; i++){
      var v = s.values[meta[i][0]], ve = $(pre + "_val_" + meta[i][0]);
      if(ve) ve.textContent = v ? v.text.replace(".", ",") + " " + v.unit : "\u2013";
    }
    if(!s.enabled){ el.className = "status-line"; el.textContent = "Ausgeschaltet."; }
    else if(s.error){ el.className = "status-line err"; el.textContent = "\u25cb " + s.error + (s.last_ok ? " (letzter Erfolg: " + fmtAgo(s.last_ok) + ")" : ""); }
    else if(s.last_ok){
      el.className = "status-line ok";
      el.textContent = "\u25cf Zuletzt abgerufen: " + fmtAgo(s.last_ok) +
        (s.source ? " \u00b7 Quelle: " + s.source : "") + (s.interval_min ? " \u00b7 Preisraster " + s.interval_min + " min" : "") +
        (parts[p][1] === "price" && !s.stats_ok ? " \u00b7 Min/Max/Mittel nur mit Energy-Charts" : "");
    }
    else { el.className = "status-line"; el.textContent = "Noch nicht abgerufen \u2013 erster Abruf l\u00e4uft \u2026"; }
  }
}

function uploadSummaryText(d){
  var sm = d.summary, parts = [];
  parts.push(sm.groups + (sm.groups === 1 ? " Gruppe" : " Gruppen"));
  parts.push(sm.charts + (sm.charts === 1 ? " Diagramm" : " Diagramme"));
  parts.push(sm.widgets + (sm.widgets === 1 ? " Schalter/Slider/Anzeige" : " Schalter/Slider/Anzeigen"));
  parts.push(sm.virtual_topics + (sm.virtual_topics === 1 ? " virtuelles Topic" : " virtuelle Topics"));
  return parts.join(", ");
}
function uploadConfigFile(inp){
  var f = inp.files && inp.files[0];
  if(!f) return;
  var out = $("ul_result");
  out.className = "status-line"; out.textContent = "";
  var reader = new FileReader();
  reader.onerror = function(){ showToast("Datei konnte nicht gelesen werden.", "err"); inp.value = ""; };
  reader.onload = function(){
    var data;
    try { data = JSON.parse(String(reader.result).replace(/^\uFEFF/, "")); }
    catch(e){ showToast("Die Datei ist keine g\u00fcltige JSON-Datei.", "err"); inp.value = ""; return; }
    api("POST", "/api/config/upload", { config: data, dry_run: true }, function(err, d){
      if(err){ showToast(err, "err"); out.className = "status-line err"; out.textContent = err; inp.value = ""; return; }
      var msg = "Konfiguration aus \u201e" + f.name + "\u201c \u00fcbernehmen?\n\n" +
        "Titel: " + d.title + "\nBroker: " + (d.broker_host || "(keiner)") + "\n" + uploadSummaryText(d) + "\n";
      if(d.legacy) msg += "\nDatei im v1.x-Format \u2013 wird umgewandelt.";
      if(d.internet_kept) msg += "\nDie Datei enth\u00e4lt keine Internet-Topics \u2013 die aktuellen bleiben erhalten.";
      if(d.password_kept) msg += "\nDas gespeicherte Broker-Passwort bleibt erhalten.";
      if(d.restart_required) msg += "\nNeuer Webserver-Port " + d.port + " gilt erst nach einem Neustart.";
      if(d.warnings.length){
        msg += "\n\n" + d.warnings.length + (d.warnings.length === 1 ? " Hinweis:" : " Hinweise:") + "\n- " + d.warnings.slice(0, 8).join("\n- ");
        if(d.warnings.length > 8) msg += "\n- \u2026";
      }
      msg += "\n\nDie aktuelle Konfiguration wird ersetzt (eine Sicherung wird automatisch angelegt).";
      if(!window.confirm(msg)){ inp.value = ""; return; }
      api("POST", "/api/config/upload", { config: data }, function(err2, r){
        inp.value = "";
        if(err2){ showToast(err2, "err"); out.className = "status-line err"; out.textContent = err2; return; }
        out.className = "status-line ok";
        out.textContent = "\u25cf \u00dcbernommen: " + uploadSummaryText(r) + ". Sicherung der vorherigen Konfiguration: " + r.backup +
          (r.warnings.length ? " \u00b7 " + r.warnings.length + (r.warnings.length === 1 ? " Eintrag" : " Eintr\u00e4ge") + " \u00fcbersprungen" : "");
        showToast("Konfiguration \u00fcbernommen." + (r.restart_required ? " Neuer Port gilt nach einem Neustart." : ""));
        APP.data = {}; APP.states = {};
        loadConfig(function(){
          fillBrokerForm(); fillGeneralForm(); fillInternetForm(); refreshSettingsLists();
          $("migrationNotice").style.display = "none";
        });
        setTimeout(pollStatus, 1200);
        setTimeout(loadTopics, 3000);
      });
    });
  };
  reader.readAsText(f);
}
function fillGeneralForm(){
  $("gen_title").value = APP.cfg.title || "";
  $("gen_port").value = APP.cfg.server.port;
  var h = "";
  for(var i = 0; i < RANGE_CHOICES.length; i++) h += '<option value="' + RANGE_CHOICES[i] + '"' + (RANGE_CHOICES[i] === APP.cfg.default_range_h ? " selected" : "") + ">" + RANGE_CHOICES[i] + (RANGE_CHOICES[i] === 1 ? " Stunde" : " Stunden") + "</option>";
  $("gen_range").innerHTML = h;
  $("dl_pw").checked = false;
  $("dl_pw_row").style.display = APP.cfg.broker.password_set ? "" : "none";
  updateDownloadLink();
}
function saveGeneralSettings(){
  api("PUT", "/api/settings", { title: $("gen_title").value, port: $("gen_port").value, default_range_h: parseInt($("gen_range").value, 10) }, function(err, d){
    if(err){ showToast(err, "err"); return; }
    showToast(d.restart_required ? "Gespeichert. Der neue Port " + d.port + " gilt nach einem Neustart des Programms." : "Einstellungen gespeichert.");
    loadConfig(null);
  });
}
function fillBrokerForm(){
  var b = APP.cfg.broker;
  $("bk_host").value = b.host || "";
  $("bk_port").value = b.port || 1883;
  $("bk_user").value = b.username || "";
  $("bk_pass").value = "";
  $("bk_pass").placeholder = b.password_set ? "(gespeichert)" : "";
  $("bk_cid").value = b.client_id || "";
  $("bk_clear").checked = false;
  $("bk_clear_row").style.display = b.password_set ? "" : "none";
}
function saveBroker(){
  api("PUT", "/api/broker", {
    host: $("bk_host").value, port: $("bk_port").value, username: $("bk_user").value,
    password: $("bk_pass").value, client_id: $("bk_cid").value, clear_password: $("bk_clear").checked
  }, function(err){
    if(err){ showToast(err, "err"); return; }
    showToast("Broker-Einstellungen gespeichert - verbinde neu ...");
    loadConfig(fillBrokerForm);
    setTimeout(pollStatus, 1200);
    setTimeout(loadTopics, 3000);
  });
}

/* ---------------------------------------------------- Sortieren/Zuweisen */
function moveItem(coll, id, dir){
  var ids = APP.cfg[coll].slice().sort(byOrder).map(function(it){ return it.id; });
  var i = ids.indexOf(id), j = i + dir;
  if(i < 0 || j < 0 || j >= ids.length) return;
  var tmp = ids[i]; ids[i] = ids[j]; ids[j] = tmp;
  api("POST", "/api/" + coll + "/reorder", { order: ids }, function(err){
    if(err) showToast(err, "err");
    reloadConfigAndLists();
  });
}
function assignGroup(coll, id, gid){
  var it = findById(APP.cfg[coll], id);
  if(!it) return;
  var copy = JSON.parse(JSON.stringify(it));
  copy.group_id = gid || null;
  api("PUT", "/api/" + coll + "/" + id, copy, function(err){
    if(err) showToast(err, "err");
    reloadConfigAndLists();
  });
}
function deleteItem(coll, id, label){
  if(!window.confirm("„" + label + "“ wirklich entfernen?")) return;
  api("DELETE", "/api/" + coll + "/" + id, null, function(err){
    if(err) showToast(err, "err"); else showToast("Entfernt.");
    reloadConfigAndLists();
  });
}
function orderBtns(coll, id, i, n){
  return '<div class="order-btns">' +
    '<button class="btn-mini" ' + (i === 0 ? "disabled " : "") + 'title="Nach oben" onclick="moveItem(\'' + coll + "','" + id + '\',-1)">&uarr;</button>' +
    '<button class="btn-mini" ' + (i === n - 1 ? "disabled " : "") + 'title="Nach unten" onclick="moveItem(\'' + coll + "','" + id + '\',1)">&darr;</button></div>';
}
function groupOptions(selected){
  var h = '<option value="">Ohne Gruppe</option>', gs = sortedGroups();
  for(var i = 0; i < gs.length; i++) h += '<option value="' + gs[i].id + '"' + (gs[i].id === selected ? " selected" : "") + ">" + esc(gs[i].name) + "</option>";
  return h;
}
function groupSelect(coll, it){
  if(!APP.cfg.groups.length) return "";
  return '<select title="Gruppe" onchange="assignGroup(\'' + coll + "','" + it.id + '\', this.value)">' + groupOptions(it.group_id) + "</select>";
}
function colorOptions(selected){
  var h = "", found = false;
  for(var i = 0; i < GROUP_COLORS.length; i++){
    var on = GROUP_COLORS[i][0] === selected; if(on) found = true;
    h += '<option value="' + GROUP_COLORS[i][0] + '"' + (on ? " selected" : "") + ' style="color:' + GROUP_COLORS[i][0] + '">&#9632; ' + GROUP_COLORS[i][1] + "</option>";
  }
  if(selected && !found) h += '<option value="' + esc(selected) + '" selected>&#9632; eigene Farbe</option>';
  return h;
}

/* ------------------------------------------------------------ Gruppen */
function renderGroupsList(){
  var el = $("groupsManageList"), gs = sortedGroups();
  if(!$("newGroupColor").innerHTML) $("newGroupColor").innerHTML = colorOptions(GROUP_COLORS[gs.length % GROUP_COLORS.length][0]);
  if(!gs.length){ el.innerHTML = '<div class="hint-text">Noch keine Gruppen angelegt.</div>'; return; }
  var h = "";
  for(var i = 0; i < gs.length; i++){
    var g = gs[i], n = 0, j;
    for(j = 0; j < APP.cfg.charts.length; j++) if(APP.cfg.charts[j].group_id === g.id) n++;
    for(j = 0; j < APP.cfg.widgets.length; j++) if(APP.cfg.widgets[j].group_id === g.id) n++;
    h += '<div class="manage-row">' + orderBtns("groups", g.id, i, gs.length) +
      '<div class="manage-info"><span class="swatch" style="background:' + esc(g.color) + '"></span>' + esc(g.name) +
      '<div class="manage-sub">' + n + (n === 1 ? " Eintrag" : " Einträge") + "</div></div>" +
      '<div class="manage-actions"><button class="btn-mini" onclick="openGroupModal(\'' + g.id + '\')">Bearbeiten</button>' +
      '<button class="btn-mini btn-delete" title="Entfernen" onclick="deleteItem(\'groups\',\'' + g.id + '\', ' + esc(JSON.stringify(g.name)) + ')">&times;</button></div></div>';
  }
  el.innerHTML = h;
}
function createGroup(){
  var name = $("newGroupName").value.replace(/^\s+|\s+$/g, "");
  if(!name){ showToast("Bitte einen Namen für die Gruppe eingeben.", "err"); return; }
  api("POST", "/api/groups", { name: name, color: $("newGroupColor").value }, function(err){
    if(err){ showToast(err, "err"); return; }
    $("newGroupName").value = "";
    $("newGroupColor").innerHTML = "";
    showToast("Gruppe angelegt.");
    reloadConfigAndLists();
  });
}
var editGroupId = null;
function openGroupModal(id){
  var g = findById(APP.cfg.groups, id);
  if(!g) return;
  editGroupId = id;
  $("gm_name").value = g.name;
  $("gm_color").innerHTML = colorOptions(g.color);
  hideError("groupModalError");
  openModal("groupModal");
}
function submitGroupModal(){
  api("PUT", "/api/groups/" + editGroupId, { name: $("gm_name").value, color: $("gm_color").value }, function(err){
    if(err){ showError("groupModalError", err); return; }
    closeModal("groupModal"); showToast("Gruppe gespeichert."); reloadConfigAndLists();
  });
}

/* ------------------------------------------------------------- Modals */
function openModal(id){ $(id).className = "modal-backdrop show"; $(id).scrollTop = 0; }
function closeModal(id){ $(id).className = "modal-backdrop"; }
function showError(id, msg){ var e = $(id); e.textContent = msg; e.style.display = "block"; }
function hideError(id){ $(id).style.display = "none"; }
function fillGroupSelect(id, selected){ $(id).innerHTML = groupOptions(selected); }

/* Topic-Auswahl (empfangene Topics) - funktioniert auch ohne <datalist>-Unterstuetzung */
function loadTopics(cb){
  api("GET", "/api/topics", null, function(err, d){
    if(err) return;
    APP.topics = d || [];
    var h = "";
    for(var i = 0; i < APP.topics.length && i < 1500; i++) h += '<option value="' + esc(APP.topics[i].topic) + '">';
    $("topicDatalist").innerHTML = h;
    renderDiscover("cm"); renderDiscover("wm"); renderDiscover("vm");
    if(cb) cb();
  });
}
var DISCOVER_PICK = { cm: "pickChartTopic", wm: "pickWidgetTopic", vm: "pickVirtualTopic" };
function renderDiscover(prefix){
  var list = $(prefix + "_discover");
  if(!list) return;
  var f = ($(prefix + "_filter").value || "").toLowerCase(), h = "", n = 0;
  var numericOnly = prefix !== "wm";
  for(var i = 0; i < APP.topics.length && n < 250; i++){
    var t = APP.topics[i];
    if(numericOnly && !t.numeric) continue;
    if(f && t.topic.toLowerCase().indexOf(f) < 0) continue;
    n++;
    h += '<div class="discover-row" data-t="' + esc(t.topic) + '" onclick="' + DISCOVER_PICK[prefix] + '(this.getAttribute(\'data-t\'))">' +
      '<span class="dv-t">' + esc(t.topic) + (t.source === "virtual" ? " ◆" : (t.source === "internet" ? " \u25c6 Internet" : "")) + '</span><span class="dv-v">' + esc(t.value) + "</span></div>";
  }
  list.innerHTML = h || '<div class="discover-empty">' + (APP.topics.length ? "Keine passenden Topics." : "Noch keine Topics empfangen - Broker verbunden?") + "</div>";
}

/* ---------------------------------------------------------- Diagramme */
function renderChartsList(){
  var el = $("chartsManageList"), cs = APP.cfg.charts.slice().sort(byOrder);
  if(!cs.length){ el.innerHTML = '<div class="hint-text">Noch keine Diagramme angelegt.</div>'; return; }
  var h = "";
  for(var i = 0; i < cs.length; i++){
    var c = cs[i], names = [];
    var axs = seriesAxes(c), units = [];
    for(var j = 0; j < c.series.length; j++){
      var su = seriesUnit(c, c.series[j]);
      units.push(su);
      names.push('<span class="swatch" style="background:' + esc(seriesColor(c.series[j], j)) + ';margin-right:4px;"></span>' + esc(c.series[j].label || c.series[j].topic) +
        (su ? " [" + esc(su) + (axs[j] === "R" ? ", rechts" : "") + "]" : (axs[j] === "R" ? " [rechts]" : "")));
    }
    var meta = [];
    units = uniq(units);
    if(units.length) meta.push(esc(units.join(" \u00b7 ")));
    if(c.range_h) meta.push(c.range_h + " h");
    if(c.stepped) meta.push("Stufen");
    h += '<div class="manage-row">' + orderBtns("charts", c.id, i, cs.length) +
      '<div class="manage-info">' + esc(c.name) + (meta.length ? ' <span class="type-badge">' + meta.join(" · ") + "</span>" : "") +
      '<div class="manage-sub">' + names.join(" &nbsp; ") + "</div></div>" +
      '<div class="manage-actions">' + groupSelect("charts", c) +
      '<button class="btn-mini" onclick="openChartModal(\'' + c.id + '\')">Bearbeiten</button>' +
      '<button class="btn-mini" onclick="duplicateItem(\'charts\',\'' + c.id + '\')">Kopieren</button>' +
      '<button class="btn-mini btn-delete" title="Entfernen" onclick="deleteItem(\'charts\',\'' + c.id + '\', ' + esc(JSON.stringify(c.name)) + ')">&times;</button></div></div>';
  }
  el.innerHTML = h;
}
function duplicateItem(coll, id){
  var it = findById(APP.cfg[coll], id);
  if(!it) return;
  var copy = JSON.parse(JSON.stringify(it));
  delete copy.id; delete copy.order;
  copy.name = (copy.name || "") + " (Kopie)";
  api("POST", "/api/" + coll, copy, function(err){
    if(err){ showToast(err, "err"); return; }
    showToast("Kopie angelegt."); reloadConfigAndLists();
  });
}
var chartEdit = { id: null, series: [] };
function openChartModal(id){
  var c = id ? findById(APP.cfg.charts, id) : null;
  chartEdit.id = c ? c.id : null;
  chartEdit.series = c ? JSON.parse(JSON.stringify(c.series)) : [{ topic: "", label: "", color: SERIES_COLORS[0], unit: "", axis: "auto" }];
  $("chartModalTitle").textContent = c ? "Diagramm bearbeiten" : "Diagramm hinzufügen";
  $("cm_name").value = c ? c.name : "";
  fillGroupSelect("cm_group", c ? c.group_id : null);
  $("cm_unit").value = c ? (c.unit || "") : "";
  function numField(v){ return v === null || v === undefined || v === "" ? "" : String(v).replace(".", ","); }
  $("cm_ymin").value = c ? numField(c.y_min) : "";
  $("cm_ymax").value = c ? numField(c.y_max) : "";
  $("cm_y2min").value = c ? numField(c.y2_min) : "";
  $("cm_y2max").value = c ? numField(c.y2_max) : "";
  $("cm_height").value = c ? (c.height || "m") : "m";
  $("cm_stepped").value = c && c.stepped ? "1" : "0";
  $("cm_fill").checked = !!(c && c.fill);
  var rh = '<option value="">wie Ansicht (Umschalter oben)</option>';
  for(var i = 0; i < RANGE_CHOICES.length; i++) rh += '<option value="' + RANGE_CHOICES[i] + '"' + (c && c.range_h === RANGE_CHOICES[i] ? " selected" : "") + ">immer " + RANGE_CHOICES[i] + (RANGE_CHOICES[i] === 1 ? " Stunde" : " Stunden") + "</option>";
  $("cm_range").innerHTML = rh;
  $("cm_filter").value = "";
  hideError("chartModalError");
  renderSeriesRows();
  renderDiscover("cm");
  openModal("chartModal");
  loadTopics();
}
function renderSeriesRows(){
  var h = "", def = $("cm_unit").value;
  for(var i = 0; i < chartEdit.series.length; i++){
    var s = chartEdit.series[i], ax = s.axis || "auto";
    h += '<div class="series-row"><span class="sr-idx">' + (i + 1) + "</span>" +
      '<input class="sr-topic" list="topicDatalist" placeholder="Topic" value="' + esc(s.topic) + '">' +
      '<input class="sr-label" placeholder="Bezeichnung (optional)" value="' + esc(s.label) + '">' +
      '<input class="sr-unit" placeholder="' + esc(def || "Einheit") + '" title="Einheit dieses Topics (leer = Standard-Einheit)" value="' + esc(s.unit || "") + '">' +
      '<select class="sr-axis" title="Y-Achse: auto = gleiche Einheit wie das erste Topic links, andere Einheit rechts">' +
        '<option value="auto"' + (ax === "auto" ? " selected" : "") + ">auto</option>" +
        '<option value="left"' + (ax === "left" ? " selected" : "") + ">links</option>" +
        '<option value="right"' + (ax === "right" ? " selected" : "") + ">rechts</option></select>" +
      '<input class="sr-color" type="color" value="' + esc(seriesColor(s, i)) + '">' +
      '<button class="btn-mini btn-delete" title="Topic entfernen" onclick="removeSeries(' + i + ')">&times;</button></div>';
  }
  $("cm_series").innerHTML = h || '<div class="hint-text">Noch kein Topic gew\u00e4hlt.</div>';
}
function syncSeries(){
  var rows = $("cm_series").getElementsByClassName("series-row"), out = [];
  function val(row, cls){ return row.getElementsByClassName(cls)[0].value.replace(/^\s+|\s+$/g, ""); }
  for(var i = 0; i < rows.length; i++){
    out.push({
      topic: val(rows[i], "sr-topic"), label: val(rows[i], "sr-label"), unit: val(rows[i], "sr-unit"),
      axis: rows[i].getElementsByClassName("sr-axis")[0].value,
      color: rows[i].getElementsByClassName("sr-color")[0].value
    });
  }
  chartEdit.series = out;
}
function updateSeriesUnitHints(){
  var def = $("cm_unit").value || "Einheit", els = $("cm_series").getElementsByClassName("sr-unit");
  for(var i = 0; i < els.length; i++) els[i].placeholder = def;
}
function nextSeriesColor(){
  var used = {};
  for(var i = 0; i < chartEdit.series.length; i++) used[(chartEdit.series[i].color || "").toLowerCase()] = 1;
  for(i = 0; i < SERIES_COLORS.length; i++) if(!used[SERIES_COLORS[i]]) return SERIES_COLORS[i];
  return SERIES_COLORS[chartEdit.series.length % SERIES_COLORS.length];
}
function addSeries(topic){
  syncSeries();
  var last = chartEdit.series[chartEdit.series.length - 1];
  if(topic && last && !last.topic) last.topic = topic;
  else chartEdit.series.push({ topic: topic || "", label: "", color: nextSeriesColor(), unit: "", axis: "auto" });
  renderSeriesRows();
}
function pickChartTopic(t){
  syncSeries();
  for(var i = 0; i < chartEdit.series.length; i++) if(chartEdit.series[i].topic === t){ showToast("Topic ist bereits im Diagramm.", "err"); return; }
  addSeries(t);
  if(!$("cm_name").value) $("cm_name").value = t;
}
function removeSeries(i){ syncSeries(); chartEdit.series.splice(i, 1); renderSeriesRows(); }
function submitChartModal(){
  syncSeries();
  var payload = {
    name: $("cm_name").value, group_id: $("cm_group").value || null, series: chartEdit.series,
    unit: $("cm_unit").value, y_min: $("cm_ymin").value, y_max: $("cm_ymax").value,
    y2_min: $("cm_y2min").value, y2_max: $("cm_y2max").value,
    height: $("cm_height").value, stepped: $("cm_stepped").value === "1", fill: $("cm_fill").checked,
    range_h: $("cm_range").value ? parseInt($("cm_range").value, 10) : null
  };
  var url = chartEdit.id ? "/api/charts/" + chartEdit.id : "/api/charts";
  api(chartEdit.id ? "PUT" : "POST", url, payload, function(err){
    if(err){ showError("chartModalError", err); $("chartModal").scrollTop = 0; return; }
    closeModal("chartModal");
    showToast(chartEdit.id ? "Diagramm gespeichert." : "Diagramm angelegt.");
    reloadConfigAndLists();
  });
}

/* ------------------------------------------------ Schalter/Anzeigen */
var WTYPE_LABEL = { "switch": "Schalter", "slider": "Slider", "display": "Anzeige" };
function renderWidgetsList(){
  var el = $("widgetsManageList"), ws = APP.cfg.widgets.slice().sort(byOrder);
  if(!ws.length){ el.innerHTML = '<div class="hint-text">Noch keine Schalter, Slider oder Anzeigen angelegt.</div>'; return; }
  var h = "";
  for(var i = 0; i < ws.length; i++){
    var w = ws[i], dev = DEVICES[w.device] || DEVICES.generic, sub = esc(w.topic);
    if(w.command_topic) sub += " → " + esc(w.command_topic);
    if(w.type === "switch") sub += " · AN=" + esc(w.payload_on) + " / AUS=" + esc(w.payload_off);
    if(w.type === "slider") sub += " · " + fmtNum(w.min) + " … " + fmtNum(w.max) + (w.unit ? " " + esc(w.unit) : "");
    h += '<div class="manage-row">' + orderBtns("widgets", w.id, i, ws.length) +
      '<span class="emoji-ico">' + dev.icon + "</span>" +
      '<div class="manage-info">' + esc(w.name) + ' <span class="type-badge">' + WTYPE_LABEL[w.type] + "</span>" +
      '<div class="manage-sub">' + sub + "</div></div>" +
      '<div class="manage-actions">' + groupSelect("widgets", w) +
      '<button class="btn-mini" onclick="openWidgetModal(\'' + w.id + '\')">Bearbeiten</button>' +
      '<button class="btn-mini" onclick="duplicateItem(\'widgets\',\'' + w.id + '\')">Kopieren</button>' +
      '<button class="btn-mini btn-delete" title="Entfernen" onclick="deleteItem(\'widgets\',\'' + w.id + '\', ' + esc(JSON.stringify(w.name)) + ')">&times;</button></div></div>';
  }
  el.innerHTML = h;
}
var widgetEditId = null;
function openWidgetModal(id){
  var w = id ? findById(APP.cfg.widgets, id) : null;
  widgetEditId = w ? w.id : null;
  $("widgetModalTitle").textContent = w ? "Element bearbeiten" : "Element hinzufügen";
  var dh = "";
  for(var i = 0; i < DEVICE_ORDER.length; i++){
    var k = DEVICE_ORDER[i];
    dh += '<option value="' + k + '"' + ((w ? w.device : "lamp") === k ? " selected" : "") + ">" + DEVICES[k].icon + " " + DEVICES[k].label + "</option>";
  }
  $("wm_device").innerHTML = dh;
  $("wm_type").value = w ? w.type : "switch";
  $("wm_name").value = w ? w.name : "";
  fillGroupSelect("wm_group", w ? w.group_id : null);
  $("wm_topic").value = w ? w.topic : "";
  $("wm_cmd").value = w && w.command_topic ? w.command_topic : "";
  $("wm_on").value = w && w.type === "switch" ? w.payload_on : "";
  $("wm_off").value = w && w.type === "switch" ? w.payload_off : "";
  $("wm_min").value = w && w.type === "slider" ? w.min : 0;
  $("wm_max").value = w && w.type === "slider" ? w.max : 100;
  $("wm_step").value = w && w.type === "slider" ? w.step : 1;
  $("wm_dec").value = w && w.type === "display" && w.decimals !== null && w.decimals !== undefined ? String(w.decimals) : "";
  $("wm_active").value = w && w.type === "display" ? (w.payload_on || "") : "";
  $("wm_unit").value = w ? (w.unit || "") : "";
  $("wm_retain").checked = !!(w && w.retain);
  $("wm_filter").value = "";
  hideError("widgetModalError");
  updateWidgetTypeFields();
  renderDiscover("wm");
  openModal("widgetModal");
  loadTopics();
}
function updateWidgetTypeFields(){
  var t = $("wm_type").value;
  $("wm_cmdFields").style.display = t === "display" ? "none" : "";
  $("wm_retainRow").style.display = t === "display" ? "none" : "";
  $("wm_switchFields").style.display = t === "switch" ? "" : "none";
  $("wm_sliderFields").style.display = t === "slider" ? "" : "none";
  $("wm_displayFields").style.display = t === "display" ? "" : "none";
}
function pickWidgetTopic(t){
  $("wm_topic").value = t;
  if(!$("wm_name").value){ var p = t.split("/"); $("wm_name").value = p[p.length - 1]; }
}
function submitWidgetModal(){
  var t = $("wm_type").value;
  var payload = {
    type: t, name: $("wm_name").value, topic: $("wm_topic").value, device: $("wm_device").value,
    group_id: $("wm_group").value || null, unit: $("wm_unit").value,
    command_topic: $("wm_cmd").value, retain: $("wm_retain").checked
  };
  if(t === "switch"){ payload.payload_on = $("wm_on").value; payload.payload_off = $("wm_off").value; }
  if(t === "slider"){ payload.min = $("wm_min").value; payload.max = $("wm_max").value; payload.step = $("wm_step").value; }
  if(t === "display"){ payload.decimals = $("wm_dec").value; payload.payload_on = $("wm_active").value; }
  api(widgetEditId ? "PUT" : "POST", widgetEditId ? "/api/widgets/" + widgetEditId : "/api/widgets", payload, function(err){
    if(err){ showError("widgetModalError", err); $("widgetModal").scrollTop = 0; return; }
    closeModal("widgetModal");
    showToast(widgetEditId ? "Element gespeichert." : "Element angelegt.");
    reloadConfigAndLists();
  });
}

/* --------------------------------------------------- Virtuelle Topics */
function renderVirtualList(){
  var el = $("virtualManageList"), vs = APP.cfg.virtual_topics.slice().sort(byOrder);
  if(!vs.length){ el.innerHTML = '<div class="hint-text">Noch keine virtuellen Topics angelegt.</div>'; return; }
  var h = "";
  for(var i = 0; i < vs.length; i++){
    var v = vs[i], src = [];
    for(var j = 0; j < v.sources.length; j++) src.push("abcdefgh".charAt(j) + " = " + esc(v.sources[j]));
    h += '<div class="manage-row"><div class="manage-info">' + esc(v.name) +
      ' <span class="type-badge" id="vtv_' + v.id + '">&ndash;</span>' +
      '<div class="manage-sub">' + src.join(", ") + " &nbsp;⇒&nbsp; " + esc(v.formula) + "</div>" +
      '<div class="manage-sub err" id="vte_' + v.id + '" style="display:none;"></div></div>' +
      '<div class="manage-actions"><button class="btn-mini" onclick="openVirtualModal(\'' + v.id + '\')">Bearbeiten</button>' +
      '<button class="btn-mini btn-delete" title="Entfernen" onclick="deleteItem(\'virtual_topics\',\'' + v.id + '\', ' + esc(JSON.stringify(v.name)) + ')">&times;</button></div></div>';
  }
  el.innerHTML = h;
  updateVirtualStatus();
}
function updateVirtualStatus(){
  if(!APP.vstatus || !APP.cfg) return;
  var vs = APP.cfg.virtual_topics;
  for(var i = 0; i < vs.length; i++){
    var st = APP.vstatus[vs[i].id], b = $("vtv_" + vs[i].id), e = $("vte_" + vs[i].id);
    if(!b || !st) continue;
    b.textContent = st.value !== null && st.value !== undefined ? st.value.replace(".", ",") + (vs[i].unit ? " " + vs[i].unit : "") : "noch kein Wert";
    e.style.display = st.error ? "" : "none";
    e.textContent = st.error || "";
  }
}
var virtualEdit = { id: null, sources: [] };
function openVirtualModal(id){
  var v = id ? findById(APP.cfg.virtual_topics, id) : null;
  virtualEdit.id = v ? v.id : null;
  virtualEdit.sources = v ? v.sources.slice() : [""];
  $("virtualModalTitle").textContent = v ? "Virtuelles Topic bearbeiten" : "Virtuelles Topic hinzufügen";
  $("vm_name").value = v ? v.name : "";
  $("vm_formula").value = v ? v.formula : "";
  $("vm_unit").value = v ? (v.unit || "") : "";
  $("vm_filter").value = "";
  $("vm_testResult").textContent = "";
  hideError("virtualModalError");
  renderVirtualSources();
  renderDiscover("vm");
  openModal("virtualModal");
  loadTopics();
}
function renderVirtualSources(){
  var h = "";
  for(var i = 0; i < virtualEdit.sources.length; i++){
    h += '<div class="series-row"><span class="vt-letter">' + "abcdefgh".charAt(i) + "</span>" +
      '<input class="sr-topic vm-src" list="topicDatalist" placeholder="Quell-Topic" value="' + esc(virtualEdit.sources[i]) + '">' +
      '<button class="btn-mini btn-delete" title="Entfernen" onclick="removeVirtualSource(' + i + ')">&times;</button></div>';
  }
  $("vm_sources").innerHTML = h;
}
function syncVirtualSources(){
  var els = $("vm_sources").getElementsByClassName("vm-src"), out = [];
  for(var i = 0; i < els.length; i++) out.push(els[i].value.replace(/^\s+|\s+$/g, ""));
  virtualEdit.sources = out;
}
function addVirtualSource(t){
  syncVirtualSources();
  if(virtualEdit.sources.length >= 8 && !(t && !virtualEdit.sources[virtualEdit.sources.length - 1])){ showToast("Maximal 8 Quell-Topics (a–h).", "err"); return; }
  var last = virtualEdit.sources.length - 1;
  if(t && last >= 0 && !virtualEdit.sources[last]) virtualEdit.sources[last] = t;
  else virtualEdit.sources.push(t || "");
  renderVirtualSources();
}
function pickVirtualTopic(t){ addVirtualSource(t); }
function removeVirtualSource(i){ syncVirtualSources(); virtualEdit.sources.splice(i, 1); renderVirtualSources(); }
function testVirtual(){
  syncVirtualSources();
  var out = $("vm_testResult");
  api("POST", "/api/virtual_topics/test", { sources: virtualEdit.sources, formula: $("vm_formula").value }, function(err, d){
    if(err){ out.className = "status-line err"; out.textContent = err; return; }
    var inp = [];
    for(var k in d.inputs) if(d.inputs.hasOwnProperty(k)) inp.push(k + "=" + fmtNum(d.inputs[k], null));
    out.className = "status-line ok";
    out.textContent = "Ergebnis mit aktuellen Werten (" + inp.join(", ") + "): " + fmtNum(d.value, null) + ($("vm_unit").value ? " " + $("vm_unit").value : "");
  });
}
function submitVirtualModal(){
  syncVirtualSources();
  var payload = { name: $("vm_name").value, sources: virtualEdit.sources, formula: $("vm_formula").value, unit: $("vm_unit").value };
  api(virtualEdit.id ? "PUT" : "POST", virtualEdit.id ? "/api/virtual_topics/" + virtualEdit.id : "/api/virtual_topics", payload, function(err){
    if(err){ showError("virtualModalError", err); $("virtualModal").scrollTop = 0; return; }
    closeModal("virtualModal");
    showToast(virtualEdit.id ? "Virtuelles Topic gespeichert." : "Virtuelles Topic angelegt.");
    reloadConfigAndLists();
    setTimeout(pollStatus, 500);
  });
}

/* ================================================================ Start */
(function markStandalone(){
  /* Web-App-Modus (iOS: navigator.standalone, andere: display-mode) */
  var sa = window.navigator.standalone === true;
  try { sa = sa || window.matchMedia("(display-mode: standalone)").matches; } catch(e) {}
  if(sa) document.documentElement.className += " standalone";
})();
(function init(){
  var resizeT = null;
  window.addEventListener("resize", function(){ clearTimeout(resizeT); resizeT = setTimeout(drawAllCharts, 150); });
  document.addEventListener("keydown", function(e){
    if(e.keyCode !== 27) return;
    var ms = ["chartModal", "widgetModal", "virtualModal", "groupModal"];
    for(var i = 0; i < ms.length; i++) closeModal(ms[i]);
  });
  APP.cols = getLayoutCols();
  loadConfig(function(){
    var stored = parseInt(lsGet("mqttDashRangeH", ""), 10);
    APP.rangeH = RANGE_CHOICES.indexOf(stored) >= 0 ? stored : (APP.cfg.default_range_h || 24);
    buildRangeSwitch();
    setLayoutCols(APP.cols);
    setConn(false, APP.cfg.broker);
    renderView();
    loadHistory();
    if(!APP.cfg.broker.host && !APP.cfg.charts.length && !APP.cfg.widgets.length) enterSettingsMode();
  });
})();
</script>
</body>
</html>
"""


# ----------------------------------------------------------------------
# Start
# ----------------------------------------------------------------------
def _lan_ip() -> str:
    """Beste Schaetzung der eigenen LAN-IP (nur fuer die Startmeldung)."""
    s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    try:
        s.connect(("10.255.255.255", 1))
        return s.getsockname()[0]
    except Exception:
        return "127.0.0.1"
    finally:
        s.close()


def main():
    cfg = config.snapshot()
    host = cfg["server"].get("host", "0.0.0.0")
    port = int(cfg["server"].get("port", 5001))
    virtual.rebuild(cfg)
    internet.configure(cfg["internet"])
    internet.start()

    def _compactor():
        while True:
            time.sleep(60)
            try:
                store.compact_all()
            except Exception as e:
                print("[Verlauf] Fehler beim Verdichten:", e)

    threading.Thread(target=_compactor, name="verlauf-verdichten", daemon=True).start()
    mqtt_manager.start(cfg["broker"])
    print("MQTT Dashboard v%s" % APP_VERSION)
    print("Konfiguration: %s" % CONFIG_PATH)
    print("Dashboard laeuft auf http://%s:%d  (im lokalen Netz: http://%s:%d)" % (host, port, _lan_ip(), port))
    try:
        app.run(host=host, port=port, debug=False, threaded=True, use_reloader=False)
    except OSError as e:
        print("[Start] Port %d kann nicht geoeffnet werden: %s" % (port, e))
        print("[Start] Anderen Port in config.json unter server.port eintragen und neu starten.")
        if getattr(sys, "frozen", False):
            input("Enter zum Beenden ...")
        sys.exit(1)
    finally:
        mqtt_manager.stop()


if __name__ == "__main__":
    main()
