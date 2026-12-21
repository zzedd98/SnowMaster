# SnowMaster (fusion GUI + runner) - version avec Flask pour heartbeats
import sys
import os


# ==================== REDIRECTION STDOUT/STDERR POUR .EXE ====================
# Quand packagé en .exe sans console (mode windowed), sys.stdout/stderr sont None.
# Les appels à print() sur None peuvent causer des crashs après quelques minutes.
# On redirige vers os.devnull pour éviter ce problème.
class _NullWriter:
    """Faux stream en écriture pour éviter tout crash si devnull indisponible."""

    def write(self, s): ...
    def flush(self): ...


if getattr(sys, "frozen", False):
    # Mode .exe packagé (PyInstaller)
    try:
        if sys.stdout is None or not hasattr(sys.stdout, "write"):
            try:
                sys.stdout = open(os.devnull, "w", encoding="utf-8")
            except Exception:
                sys.stdout = _NullWriter()
        if sys.stderr is None or not hasattr(sys.stderr, "write"):
            try:
                sys.stderr = open(os.devnull, "w", encoding="utf-8")
            except Exception:
                sys.stderr = _NullWriter()
    except Exception:
        if sys.stdout is None:
            sys.stdout = _NullWriter()
        if sys.stderr is None:
            sys.stderr = _NullWriter()

import threading
import time
import json
import tempfile
import subprocess
import ctypes
from collections import deque
from datetime import datetime, timedelta
from typing import Dict, Deque, Optional, List, Tuple
import shlex
import logging
from concurrent.futures import ThreadPoolExecutor
import traceback


# ==================== CRASH HANDLER GLOBAL ====================
# Écrit les exceptions non capturées dans un fichier crash.log
# pour faciliter le debug dans un .exe
def _get_crash_log_path():
    if getattr(sys, "frozen", False):
        # En .exe : écrire dans ANKADIR (même dossier que logs) pour cohérence
        try:
            return os.path.join(ANKADIR, "crash.log")
        except Exception:
            base = os.path.dirname(sys.executable)
            return os.path.join(base, "crash.log")
    base = os.path.dirname(os.path.abspath(__file__))
    return os.path.join(base, "crash.log")


def _crash_handler(exc_type, exc_value, exc_tb):
    """Handler global pour les exceptions non capturées."""
    crash_log = _get_crash_log_path()
    try:
        with open(crash_log, "a", encoding="utf-8") as f:
            f.write(f"\n{'='*60}\n")
            f.write(f"CRASH @ {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}\n")
            f.write(f"{'='*60}\n")
            f.write("".join(traceback.format_exception(exc_type, exc_value, exc_tb)))
            f.write("\n")
    except Exception:
        pass
    # Appeler le handler par défaut
    sys.__excepthook__(exc_type, exc_value, exc_tb)


sys.excepthook = _crash_handler

# Handler pour les threads (les exceptions dans les threads ne passent pas par sys.excepthook)
_original_threading_excepthook = threading.excepthook


def _thread_crash_handler(args):
    """Handler pour les exceptions non capturées dans les threads."""
    crash_log = _get_crash_log_path()
    try:
        with open(crash_log, "a", encoding="utf-8") as f:
            f.write(f"\n{'='*60}\n")
            f.write(f"THREAD CRASH @ {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}\n")
            f.write(f"Thread: {args.thread.name if args.thread else 'Unknown'}\n")
            f.write(f"{'='*60}\n")
            if args.exc_type and args.exc_value and args.exc_traceback:
                f.write(
                    "".join(
                        traceback.format_exception(
                            args.exc_type, args.exc_value, args.exc_traceback
                        )
                    )
                )
            f.write("\n")
    except Exception:
        pass
    # Appeler le handler par défaut
    _original_threading_excepthook(args)


threading.excepthook = _thread_crash_handler

from ctypes import wintypes

import struct, time
import win32gui, win32api, win32con

# Flask pour recevoir heartbeats / locks
from flask import Flask, request, jsonify

# GUI libs
from PySide6.QtCore import (
    Qt,
    QTimer,
    Signal,
    QObject,
    QSize,
    QEvent,
    QItemSelectionModel,
    QCoreApplication,
    QMetaObject,
    QPoint,
)
from PySide6.QtWidgets import (
    QApplication,
    QWidget,
    QHBoxLayout,
    QVBoxLayout,
    QListWidget,
    QListWidgetItem,
    QLabel,
    QPushButton,
    QFileDialog,
    QSplitter,
    QGroupBox,
    QFormLayout,
    QInputDialog,
    QAbstractItemView,
    QListView,
    QMessageBox,
    QSizePolicy,
    QGridLayout,
    QCheckBox,
    QSpinBox,
    QDialog,
    QGraphicsOpacityEffect,
    QGraphicsDropShadowEffect,
    QSystemTrayIcon,
    QTextEdit,
    QLineEdit,
    QProgressBar,
    QFrame,
    QComboBox,
    QTabWidget,
    QTabBar,
    QScrollArea,
    QMenu,
)
from PySide6.QtGui import (
    QIcon,
    QColor,
    QAction,
    QGuiApplication,
    QKeySequence,
    QShortcut,
    QTextCursor,
    QPixmap,
)
from PySide6.QtWidgets import QStyledItemDelegate
from PySide6.QtGui import QPainter, QPainterPath, QPen, QBrush
from PySide6.QtWidgets import QStyle, QStyleOptionTab, QStyleOptionViewItem
from PySide6.QtGui import QIcon, QMouseEvent


from PySide6.QtWidgets import QLineEdit
from PySide6.QtGui import QIntValidator

from PySide6.QtCore import QPropertyAnimation, QEasingCurve
from PySide6.QtWidgets import QGraphicsOpacityEffect


# system libs used by runner
import psutil
import win32gui, win32process, win32con, win32api


# networking helper
import urllib.error
import urllib.request

import re

# add at top of file:
from playwright.sync_api import sync_playwright, TimeoutError as PWTimeoutError

# Bot Discord pour effacer les messages
# import discord
# from discord.ext import commands
import asyncio

# ========================= CONFIG =========================
if getattr(sys, "frozen", False):
    # quand PyInstaller packagé : le répertoire utile est celui de l'exécutable
    _BOT_ROOT_DEFAULT = os.path.dirname(sys.executable)
else:
    # en dev : le répertoire du script (dossier SnowMaster)
    _BOT_ROOT_DEFAULT = os.path.dirname(os.path.abspath(__file__))

# Dossier de l'application (configs, images, autopilot) = dossier courant du script / exécutable
ANKADIR = _BOT_ROOT_DEFAULT
# Fichier de préférences : Settings.json (créé s'il n'existe pas au premier chargement)
SETTINGS_BASENAME = "settings.json"
IMAGES_DIR = os.path.join(ANKADIR, "images")
CONFIGS_DIR = os.path.join(ANKADIR, "configs")
AUTOPILOT_DIR = os.path.join(ANKADIR, "autopilot")
PREFS_FILE = os.path.join(CONFIGS_DIR, SETTINGS_BASENAME)
INSTANCES_FILE = os.path.join(CONFIGS_DIR, "instances.json")
HOLDINGS_STATE_PATH = os.path.join(CONFIGS_DIR, "holdings.json")

# -------------------- Logging fichier --------------------
# S'assurer que le dossier existe AVANT de créer les handlers
try:
    os.makedirs(ANKADIR, exist_ok=True)
    os.makedirs(IMAGES_DIR, exist_ok=True)
    os.makedirs(CONFIGS_DIR, exist_ok=True)
except Exception as e:
    # Log dans crash.log si le dossier ne peut pas être créé
    try:
        with open(_get_crash_log_path(), "a", encoding="utf-8") as f:
            f.write(f"[WARN] Impossible de créer ANKADIR: {ANKADIR} - {e}\n")
    except Exception:
        pass

logger = logging.getLogger("SnowMaster")
logger.setLevel(logging.DEBUG)

scan_pids_logger = logging.getLogger("ScanPIDs")
scan_pids_logger.setLevel(logging.DEBUG)

# ----- logs.txt (horodatage précis, thread-safe) -----
LOGS_FILE = os.path.join(ANKADIR, "logs.txt")
_log_file_lock = threading.Lock()
_flow_log_tls = threading.local()


class _MsFormatter(logging.Formatter):
    """Formatter avec horodatage à la milliseconde."""

    def formatTime(self, record, datefmt=None):
        return datetime.fromtimestamp(record.created).strftime("%Y-%m-%d %H:%M:%S.%f")[
            :-3
        ]


def _ensure_file_logging() -> None:
    """Attache un FileHandler unique vers logs.txt (idempotent)."""
    fmt = _MsFormatter("[%(asctime)s] %(levelname)s %(name)s: %(message)s")
    for lg in (logger, scan_pids_logger):
        if any(
            isinstance(h, logging.FileHandler)
            and os.path.abspath(getattr(h, "baseFilename", ""))
            == os.path.abspath(LOGS_FILE)
            for h in lg.handlers
        ):
            continue
        # Retirer les NullHandler seuls pour laisser passer le fichier
        lg.handlers = [h for h in lg.handlers if not isinstance(h, logging.NullHandler)]
        try:
            fh = logging.FileHandler(LOGS_FILE, encoding="utf-8")
            fh.setLevel(logging.DEBUG)
            fh.setFormatter(fmt)
            lg.addHandler(fh)
        except Exception:
            if not lg.handlers:
                lg.addHandler(logging.NullHandler())


def write_app_log(msg: str) -> None:
    """Écrit une ligne dans logs.txt : [YYYY-MM-DD HH:MM:SS.mmm] message."""
    try:
        ts = datetime.now().strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]
        line = f"[{ts}] {msg}"
        with _log_file_lock:
            with open(LOGS_FILE, "a", encoding="utf-8") as f:
                f.write(line + "\n")
    except Exception:
        pass


_ensure_file_logging()


def set_flow_log_context(title: Optional[str] = None, pid=None) -> None:
    """Définit le préfixe des logs de lancement pour le thread courant."""
    if title is not None:
        _flow_log_tls.title = str(title)
    if pid is not None:
        try:
            _flow_log_tls.pid = int(pid)
        except Exception:
            _flow_log_tls.pid = pid


def clear_flow_log_context() -> None:
    _flow_log_tls.title = None
    _flow_log_tls.pid = None


def flow_log(msg: str) -> None:
    """Log clair de lancement : [PID - Titre] message → logs.txt."""
    title = getattr(_flow_log_tls, "title", None) or "?"
    pid = getattr(_flow_log_tls, "pid", None)
    prefix = f"[{pid} - {title}]" if pid is not None else f"[? - {title}]"
    write_app_log(f"{prefix} {msg}")


def scan_log(msg):
    """Log du scan des PIDs → logs.txt."""
    try:
        write_app_log(str(msg))
    except Exception:
        pass


def app_log_debug(msg, *args, **kwargs):
    try:
        logger.debug(msg, *args, **kwargs)
    except Exception:
        pass


def app_log_info(msg, *args, **kwargs):
    try:
        logger.info(msg, *args, **kwargs)
    except Exception:
        pass


def app_log_warn(msg, *args, **kwargs):
    try:
        logger.warning(msg, *args, **kwargs)
    except Exception:
        pass


def app_log_error(msg, *args, **kwargs):
    try:
        logger.error(msg, *args, **kwargs)
    except Exception:
        pass


# Valeurs par défaut (utilisées seulement si absentes du JSON)
# Dossier d'images par défaut : sous-répertoire "images" du dossier courant (SnowMaster).
RESOURCES = IMAGES_DIR
# Exécutable client par défaut (en pratique surchargé par prefs['exe'])
EXE = "Nvidia.exe"

API_HOST = "127.0.0.1"
API_PORT = 8787
HEARTBEAT_RED_S = 480  # Délai par défaut avant qu'un voyant passe au rouge (8 minutes)

# Fichier panic.txt (toggle Panic TS) — chemin dans settings.json → "panic_file"
PANIC_FILE_PATH = ""
MAX_LOGS_PER_INSTANCE = 1000
MAX_HEARTBEAT_HISTORY = 1000  # buffer RAM par widget (deque)
HEARTBEAT_HISTORY_DEDUP_S = 8  # ignore HB identiques rapprochés
HEARTBEAT_HISTORY_DISPLAY_DEFAULT = 500  # lignes affichées par défaut dans la popup
DEFAULT_CARD_HEIGHT = 62
MIN_CARD_HEIGHT = 46  # Deux lignes de texte, les bordures et l'écart entre cartes.
MAX_CARD_HEIGHT = 100
CARD_WIDTH = 320
CARD_WIDTH_COMPACT = 160  # mode compact (sans boutons d'action)
INSTANCES_H_SCROLL_WHEEL_STEP = 36  # px par cran molette (scroll horizontal fluide)

# ===== Persistence des holdings (kamas) =====


# Couleurs voyants
CLR_GREEN = "#10b981"
CLR_YELLOW = "#f59e0b"
CLR_RED = "#ef4444"
CLR_GREY = "#6b7280"
CLR_PURPLE = "#8b5cf6"  # violet pour instances restaurées récemment

CLR_BLUE = "#3b82f6"  #  bleu pour les instances "vides" lancées manuellement ---
CLR_TURQUOISE = "#713f12"  # file d'attente "Lancer tout" (jaune très sombre)

# ===== PRICES SCRAPING SCOPE =====
ALLOWED_SERVERS_DISPLAY = [
    "Mikhal",
    "Dakal",
    "Kourial",
    "Rafal",
    "Salar",
    "Brial",
    "Imagiro",
    "Orukam",
    "Draconiros",
    "Hell Mina",
    "Tylezia",
    "Ombre",
    "Tal Kasha",
]

# Mapping “nom à afficher” -> “nom tel qu’il apparaît sur le site”
SERVER_SCRAPE_NAME = {
    "Hell Mina": "HellMina",
    "Ombre": "Ombre(Shadow)",
    "Tal Kasha": "TalKasha",
}

# ======== AUTO RELAUNCH CONFIG ========
AUTO_RELAUNCH_DEFAULT = True  # relance crash toujours active (plus de case à cocher)
AUTO_RELAUNCH_COOLDOWN_S = 10  # anti-spam par instance
AUTO_REDDOT_RELAUNCH_DEFAULT = False
AUTO_REDDOT_RELAUNCH_DELAY_DEFAULT = 300  # secondes en reddot avant reset
REDDOT_SECOND_RESET_COOLDOWN_S = 30 * 60  # pas de 2e reset auto avant 30 min
REDDOT_LOG_BASENAME = "reddot.log"
REDDOT_LOG_LINE_RE = re.compile(r"^(.+):(\d{2}/\d{2}/\d{4}) (\d{2})h(\d{2})$")
# Attente max de la grande fenêtre au lancement / reset
MAIN_WINDOW_LAUNCH_TIMEOUT_S = 180.0  # 3 minutes

# ======== SERVER DISPLAY ORDER ========
SERVER_KAMAS_DISPLAY_ORDER = [
    "Mikhal",
    "Kourial",
    "Dakal",
    "Draconiros",
    "Rafal",
    "Salar",
    "Brial",
    "Hell Mina",
    "Orukam",
    "Imagiro",
    "Tylezia",
    "Ombre",
]


def iter_servers_in_display_order(keys_iterable):
    keys = list(keys_iterable) if keys_iterable else []
    seen = set()
    for name in SERVER_KAMAS_DISPLAY_ORDER:
        if name in keys and name not in seen:
            seen.add(name)
            yield name
    for name in keys:
        if name not in seen:
            seen.add(name)
            yield name


# ======== PREFS / AUTOPILOT / DISCORD ========
DEFAULT_PREFS = {
    # Chemin du répertoire de l'instance (ex. .../SnowbotInstances/1/). Vide = déduit du script/exe.
    "bot_root": "",
    # Client orchestré : "snowbot" (app = SnowMaster) ou "ankabot" (app = AnkaMaster)
    # Valeurs supportées : "snowbot" | "ankabot"
    "appVariant": "snowbot",
    "autoRelaunch": True,  # conservé pour compat ; relance crash toujours active dans le code
    "autoReddotRelaunch": False,
    "reddotRelaunchDelay": 300,  # secondes en reddot avant reset automatique
    "hb_history_enabled": True,  # stocker l'historique heartbeats en RAM
    "autopilot": {"enabled": False, "mode": "load_only", "schedules": []},
    "instances": {
        "launch_delay": 1,  # délai par défaut en secondes entre les relances
        "mode": "load_and_launch",  # comportement par défaut lors du chargement d'une config
        "overwrite_on_load": True,  # si True -> écrase les instances existantes lors du chargement d'une config
        "scan_pid_interval_ms": 30000,  # scan léger PID/HWND (ms)
        "scan_pid_full_every": 4,  # 1 scan complet (doublons) tous les N scans légers
    },
    # Configuration pour Discord : envoi de hook quand le voyant global passe au rouge
    "discord": {
        "enabled": False,  # si True : envoi des hooks Discord activé
        "webhook": "",  # URL du webhook Discord à renseigner dans Settings.json
        "silent_notifications": False,  # si True : les messages Discord n'envoient PAS de notifications (pas de petite bulle blanche)
        "webhookstate": "",  # webhook horaire : total € + reddots
    },
    # Configuration pour le bot Discord qui efface les messages au passage au vert
    "discord_bot": {
        "enabled": False,  # si True : bot Discord activé
        "token": "",  # Token du bot Discord (à renseigner dans Settings.json)
        "channel_id": 0,  # ID du channel Discord où effacer les messages
        "clear_limit": 100,  # Nombre maximum de messages à effacer/rechercher (par défaut 100)
        "recovery_mode": "edit_and_notify",  # Mode : "edit" (éditer sans notif) | "edit_and_notify" (éditer + notif résolution) | "delete" (supprimer)
    },
    # Délai avant qu'un voyant passe au rouge (en secondes)
    "reddot": 480,  # Heartbeat timeout par défaut : 8 minutes
    # Écran pour "mettre au premier plan" : 1 = tout à gauche, 2 = suivant à droite, etc.
    "screen_to_use": 1,
    # Fichier panic.txt pour le bouton Panic TS (chemin complet)
    "panic_file": "",
    # Icônes UI : noms de fichiers sous SnowMaster/images/ (ex: "play.png") ou chemin absolu
    "icons": {
        "play": "play.png",
        "focus": "show.png",
        "stop": "stop.png",
        "trash": "poubelle.png",
    },
    "ui": {
        # Animations pulsées (ombre) sur les cartes d'instance ; si False : bordure QSS statique seulement
        "card_animations_enabled": True,
        "static_shadows_enabled": True,  # ombres fixes (panneau €, etc.)
        "euro_counter_visible": True,  # afficher le bouton vert € (header)
        "config_panel_visible": True,  # panneau central Configs / Boutons
        "right_panel_visible": True,  # panneau droite Sous-contrôleurs / détails
        "compact_instances": False,  # cartes instances sans boutons (plus étroites)
        "card_height": DEFAULT_CARD_HEIGHT,
        "always_on_top": False,  # garder SnowMaster au-dessus des autres fenêtres
        "refresh_interval_active_ms": 5000,
        "refresh_interval_inactive_ms": 5000,  # fenêtre inactive / minimisée
        "bus_coalesce_ms": 300,  # regroupement des heartbeats avant refresh UI
        # Géométrie fenêtre principale (restaurée au démarrage)
        "window": {
            "x": None,
            "y": None,
            "w": 1440,
            "h": 850,
            "maximized": False,
        },
        # Largeurs du splitter horizontal [instances, config, détails]
        "splitter_sizes": [1200, 260, 320],
    },
}


def card_animations_enabled() -> bool:
    """Préférence UI (settings.json → ui.card_animations_enabled) : ombre animée sur les cartes."""
    try:
        return bool(_prefs.get("ui", {}).get("card_animations_enabled", True))
    except Exception:
        return True


def static_shadows_enabled() -> bool:
    """Préférence UI (settings.json → ui.static_shadows_enabled) : ombres fixes panneau €."""
    try:
        return bool(_prefs.get("ui", {}).get("static_shadows_enabled", True))
    except Exception:
        return True


def euro_counter_visible() -> bool:
    """Préférence UI (settings.json → ui.euro_counter_visible) : bouton vert € du dock config."""
    try:
        return bool(_prefs.get("ui", {}).get("euro_counter_visible", True))
    except Exception:
        return True


def instance_card_height() -> int:
    try:
        height = int(_prefs["ui"].get("card_height", DEFAULT_CARD_HEIGHT))
    except (KeyError, TypeError, ValueError, OverflowError):
        return DEFAULT_CARD_HEIGHT
    return max(MIN_CARD_HEIGHT, min(height, MAX_CARD_HEIGHT))


def screen_to_use() -> int:
    """Écran des lancements et du premier plan, numéroté depuis la gauche."""
    try:
        return max(1, int(_prefs.get("screen_to_use", 1)))
    except Exception:
        return 1


def hb_history_storage_enabled() -> bool:
    """Préférence : enregistrer l'historique heartbeats en RAM."""
    try:
        return bool(_prefs.get("hb_history_enabled", True))
    except Exception:
        return True


_reddot_log_lock = threading.Lock()


def reddot_log_path() -> str:
    return os.path.join(ANKADIR, REDDOT_LOG_BASENAME)


def _parse_reddot_log_line(line: str) -> Optional[Tuple[str, float]]:
    line = (line or "").strip()
    if not line:
        return None
    m = REDDOT_LOG_LINE_RE.match(line)
    if not m:
        return None
    title = m.group(1).strip()
    date_str = f"{m.group(2)} {m.group(3)}h{m.group(4)}"
    try:
        dt = datetime.strptime(date_str, "%d/%m/%Y %Hh%M")
        return title, dt.timestamp()
    except ValueError:
        return None


def load_reddot_log_entries() -> Dict[str, float]:
    """Charge reddot.log en mémoire (title -> timestamp unix du dernier reset reddot)."""
    entries: Dict[str, float] = {}
    path = reddot_log_path()
    if not os.path.exists(path):
        return entries
    try:
        with open(path, "r", encoding="utf-8") as f:
            for line in f:
                parsed = _parse_reddot_log_line(line)
                if not parsed:
                    continue
                title, ts = parsed
                entries[title] = max(entries.get(title, 0.0), ts)
    except Exception as e:
        app_log_warn(f"Impossible de lire {REDDOT_LOG_BASENAME}: {e}")
    return entries


def save_reddot_log_entries(entries: Dict[str, float]) -> None:
    """Réécrit reddot.log depuis le cache mémoire."""
    path = reddot_log_path()
    try:
        lines = []
        for title in sorted(entries.keys()):
            ts = entries[title]
            dt_str = datetime.fromtimestamp(ts).strftime("%d/%m/%Y %Hh%M")
            lines.append(f"{title}:{dt_str}")
        content = "\n".join(lines)
        if content:
            content += "\n"
        with _reddot_log_lock:
            tmp = path + ".tmp"
            with open(tmp, "w", encoding="utf-8") as f:
                f.write(content)
            os.replace(tmp, path)
    except Exception as e:
        app_log_error(f"Impossible d'écrire {REDDOT_LOG_BASENAME}: {e}")


def record_reddot_reset_in_log(
    entries_cache: Dict[str, float], title: str, when: Optional[float] = None
) -> float:
    """Enregistre un reset reddot dans le cache + reddot.log."""
    when = float(when or time.time())
    entries_cache[title] = when
    save_reddot_log_entries(entries_cache)
    return when


def _sub_map_fingerprint(sub_map: dict) -> str:
    """Empreinte structurelle (clés + alias) — le ts est rafraîchi via update_live."""
    if not sub_map:
        return ""
    parts: List[str] = []
    for sid in sorted(sub_map.keys(), key=lambda k: str(k).lower()):
        info = sub_map[sid]
        try:
            if isinstance(info, dict):
                parts.append(f"{sid}|{info.get('alias', '')}")
            else:
                parts.append(str(sid))
        except Exception:
            parts.append(str(sid))
    return ";".join(parts)


_save_prefs_lock = threading.Lock()
_save_prefs_timer: Optional[threading.Timer] = None
_save_prefs_pending: Optional[dict] = None
SAVE_PREFS_DEBOUNCE_S = 0.4


def _write_prefs_file(prefs: dict) -> None:
    try:
        with open(PREFS_FILE, "w", encoding="utf-8") as f:
            json.dump(prefs, f, ensure_ascii=False, indent=2)
    except Exception as e:
        print("WARN save_prefs:", e)


def flush_save_prefs() -> None:
    """Écrit immédiatement les préférences en attente (fermeture app, etc.)."""
    global _save_prefs_timer, _save_prefs_pending
    with _save_prefs_lock:
        if _save_prefs_timer is not None:
            try:
                _save_prefs_timer.cancel()
            except Exception:
                pass
            _save_prefs_timer = None
        prefs = _save_prefs_pending
        _save_prefs_pending = None
    if prefs is not None:
        _write_prefs_file(prefs)


##################################### BOT DISCORD POUR EFFACEMENT DES MESSAGES
##################################### BOT DISCORD POUR EFFACEMENT DES MESSAGES


class DiscordClearBot:
    """
    Bot Discord simple qui efface les messages dans un channel spécifique
    quand le voyant global de l'application passe au vert.
    Avec reconnexion automatique en cas de déconnexion.
    """

    def __init__(self):
        self.bot = None
        self.loop = None
        self.thread = None
        self.is_running = False
        self.should_run = False  # Flag pour savoir si le bot doit tourner
        self.token = None
        self.channel_id = None
        self.last_heartbeat = 0  # Timestamp du dernier signe de vie

    def start(self, token: str, channel_id: int):
        """Démarre le bot dans un thread séparé avec reconnexion automatique."""
        if self.should_run:
            app_log_warn("Bot Discord déjà démarré (ou en cours de reconnexion)")
            return

        self.token = token
        self.channel_id = channel_id
        self.should_run = True

        # Créer un nouveau thread pour le bot Discord
        self.thread = threading.Thread(target=self._run_bot_with_reconnect, daemon=True)
        self.thread.start()
        app_log_info(f"Bot Discord démarré pour le channel {channel_id}")

    def _run_bot_with_reconnect(self):
        """Boucle de reconnexion automatique."""
        while self.should_run:
            try:
                app_log_info("Bot Discord : tentative de connexion...")
                self._run_bot()
            except Exception as e:
                app_log_error(f"Bot Discord déconnecté: {e}")
                self.is_running = False

            # Si should_run est toujours True, on attend 10 secondes et on reconnecte
            if self.should_run:
                app_log_info("Bot Discord : reconnexion dans 10 secondes...")
                time.sleep(10)

    def _run_bot(self):
        """Exécute le bot dans son propre event loop."""
        # Créer un nouveau event loop pour ce thread
        self.loop = asyncio.new_event_loop()
        asyncio.set_event_loop(self.loop)

        # Créer le bot avec les intents nécessaires
        intents = discord.Intents.default()
        intents.message_content = True
        intents.messages = True
        intents.guilds = True  # Nécessaire pour lire l'historique des messages

        self.bot = discord.Client(intents=intents)

        @self.bot.event
        async def on_ready():
            app_log_info(f"Bot Discord connecté : {self.bot.user}")
            self.is_running = True
            self.last_heartbeat = time.time()

        @self.bot.event
        async def on_disconnect():
            app_log_warn("Bot Discord déconnecté de Discord")
            self.is_running = False

        # Démarrer le bot (bloquant jusqu'à déconnexion)
        self.loop.run_until_complete(self.bot.start(self.token))

    def clear_messages(self, limit: int = 100):
        """
        Efface les messages dans le channel configuré.
        Utilise asyncio pour exécuter la coroutine dans le loop du bot.
        """
        if not self.is_running or not self.bot or not self.loop:
            app_log_warn("Bot Discord non disponible pour effacer les messages")
            return

        # Exécuter l'effacement dans le loop du bot
        asyncio.run_coroutine_threadsafe(self._clear_messages_async(limit), self.loop)

    async def _clear_messages_async(self, limit: int):
        """Coroutine qui efface les messages dans le channel."""
        try:
            channel = self.bot.get_channel(self.channel_id)
            if not channel:
                app_log_error(f"Channel {self.channel_id} non trouvé")
                return

            # Effacer les messages
            deleted = 0
            async for message in channel.history(limit=limit):
                try:
                    await message.delete()
                    deleted += 1
                    await asyncio.sleep(0.5)  # Éviter le rate limit
                except discord.errors.Forbidden:
                    app_log_error("Permission insuffisante pour effacer les messages")
                    break
                except Exception as e:
                    app_log_warn(f"Erreur lors de l'effacement d'un message: {e}")

            app_log_info(f"✅ {deleted} message(s) effacé(s) dans le channel Discord")

        except Exception as e:
            app_log_error(f"Erreur lors de l'effacement des messages: {e}")

    def edit_last_message(self, limit: int = 50):
        """
        Édite le dernier message d'alerte pour indiquer qu'il est résolu.
        Utilise asyncio pour exécuter la coroutine dans le loop du bot.
        """
        if not self.is_running or not self.bot or not self.loop:
            app_log_warn("Bot Discord non disponible pour éditer les messages")
            return

        # Exécuter l'édition dans le loop du bot
        asyncio.run_coroutine_threadsafe(
            self._edit_last_message_async(limit), self.loop
        )

    async def _edit_last_message_async(self, limit: int):
        """Coroutine qui édite le dernier message d'alerte dans le channel."""
        try:
            channel = self.bot.get_channel(self.channel_id)
            if not channel:
                app_log_error(f"Channel {self.channel_id} non trouvé")
                return

            # Chercher le dernier message contenant le token d'alerte (selon appVariant)
            last_alert_message = None
            async for message in channel.history(limit=limit):
                # Vérifier si c'est un message d'alerte (avec embed)
                if message.embeds:
                    for embed in message.embeds:
                        if embed.title and DISCORD_ALERT_SEARCH_TOKEN in embed.title:
                            last_alert_message = message
                            break
                    if last_alert_message:
                        break

            if not last_alert_message:
                app_log_info("Aucun message d'alerte à éditer trouvé")
                return

            # Créer le nouvel embed "RÉSOLU"
            from datetime import datetime

            now_ts = datetime.now().strftime("%d/%m/%Y %H:%M:%S")

            resolved_embed = discord.Embed(
                title="✅ PROBLÈME RÉSOLU",
                description="Le voyant global est revenu au **VERT** ! Toutes les instances fonctionnent normalement.",
                color=0x10B981,  # Vert
            )
            resolved_embed.add_field(name="📅 Résolu le", value=now_ts, inline=True)
            resolved_embed.set_thumbnail(
                url="https://cdn-icons-png.flaticon.com/512/5610/5610944.png"
            )
            resolved_embed.set_footer(text=DISCORD_ALERT_SYSTEM_FOOTER)

            # Éditer le message
            try:
                await last_alert_message.edit(embed=resolved_embed)
                app_log_info(
                    f"✅ Message d'alerte édité en 'RÉSOLU' (ID: {last_alert_message.id})"
                )
            except discord.errors.Forbidden:
                app_log_error("Permission insuffisante pour éditer les messages")
            except Exception as e:
                app_log_error(f"Erreur lors de l'édition du message: {e}")

        except Exception as e:
            app_log_error(f"Erreur lors de la recherche/édition du message: {e}")

    def edit_and_notify(self, limit: int = 50):
        """
        Édite le dernier message d'alerte ET envoie un nouveau message de notification.
        Mode hybride : garde l'historique propre + vous notifie de la résolution.
        """
        if not self.is_running or not self.bot or not self.loop:
            app_log_warn("Bot Discord non disponible pour éditer/notifier")
            return

        # Exécuter dans le loop du bot
        asyncio.run_coroutine_threadsafe(self._edit_and_notify_async(limit), self.loop)

    async def _edit_and_notify_async(self, limit: int):
        """Coroutine qui édite le message d'alerte ET envoie une notification de résolution."""
        try:
            channel = self.bot.get_channel(self.channel_id)
            if not channel:
                app_log_error(f"Channel {self.channel_id} non trouvé")
                return

            # 1) Chercher et éditer le dernier message d'alerte
            last_alert_message = None
            async for message in channel.history(limit=limit):
                if message.embeds:
                    for embed in message.embeds:
                        if embed.title and DISCORD_ALERT_SEARCH_TOKEN in embed.title:
                            last_alert_message = message
                            break
                    if last_alert_message:
                        break

            from datetime import datetime

            now_ts = datetime.now().strftime("%d/%m/%Y %H:%M:%S")

            # Éditer le message d'alerte si trouvé
            if last_alert_message:
                resolved_embed = discord.Embed(
                    title="✅ PROBLÈME RÉSOLU",
                    description="Le voyant global est revenu au **VERT** ! Toutes les instances fonctionnent normalement.",
                    color=0x10B981,  # Vert
                )
                resolved_embed.add_field(name="📅 Résolu le", value=now_ts, inline=True)
                resolved_embed.set_thumbnail(
                    url="https://cdn-icons-png.flaticon.com/512/5610/5610944.png"
                )
                resolved_embed.set_footer(text=DISCORD_ALERT_SYSTEM_FOOTER)

                try:
                    await last_alert_message.edit(embed=resolved_embed)
                    app_log_info(
                        f"✅ Message d'alerte édité en 'RÉSOLU' (ID: {last_alert_message.id})"
                    )
                except Exception as e:
                    app_log_error(f"Erreur lors de l'édition du message: {e}")

                # 2a) Envoyer une notification courte (sera supprimée après 30s)
                try:
                    notification_message = await channel.send(
                        "🟢 **Tout est revenu au VERT !** Le problème a été résolu."
                    )
                    app_log_info(
                        f"🔔 Message de notification envoyé (ID: {notification_message.id})"
                    )

                    # Supprimer le message de notification après 30 secondes
                    await asyncio.sleep(30)
                    try:
                        await notification_message.delete()
                        app_log_info(
                            f"🗑️ Message de notification auto-supprimé après 30s"
                        )
                    except Exception:
                        pass

                except discord.errors.Forbidden:
                    app_log_error("Permission insuffisante pour envoyer des messages")
                except Exception as e:
                    app_log_error(f"Erreur lors de l'envoi de la notification: {e}")

            else:
                # 2b) Aucun message d'alerte trouvé → Créer un nouveau message complet
                app_log_info(
                    "⚠️ Aucun message d'alerte à éditer trouvé (peut-être supprimé manuellement)"
                )
                app_log_info("📤 Création d'un nouveau message de résolution complet")

                try:
                    # Créer un embed complet de résolution
                    recovery_embed = discord.Embed(
                        title="✅ TOUT EST AU VERT",
                        description=f"Le voyant global {APP_DISPLAY_NAME} est revenu au **VERT** ! Toutes les instances fonctionnent normalement.",
                        color=0x10B981,  # Vert
                    )
                    recovery_embed.add_field(
                        name="📅 Statut mis à jour le", value=now_ts, inline=True
                    )
                    recovery_embed.add_field(
                        name="ℹ️ Info",
                        value="Le message d'alerte précédent n'a pas été trouvé.",
                        inline=False,
                    )
                    recovery_embed.set_thumbnail(
                        url="https://cdn-icons-png.flaticon.com/512/5610/5610944.png"
                    )
                    recovery_embed.set_footer(text=DISCORD_ALERT_SYSTEM_FOOTER)

                    recovery_message = await channel.send(embed=recovery_embed)
                    app_log_info(
                        f"✅ Nouveau message de résolution créé (ID: {recovery_message.id})"
                    )

                except discord.errors.Forbidden:
                    app_log_error("Permission insuffisante pour envoyer des messages")
                except Exception as e:
                    app_log_error(
                        f"Erreur lors de la création du message de résolution: {e}"
                    )

        except Exception as e:
            app_log_error(f"Erreur lors de l'édition et notification: {e}")

    def check_and_resolve_alert(self, recovery_mode: str, limit: int):
        """
        Vérifie d'abord si le dernier message Discord est une alerte rouge.
        N'agit QUE si c'est le cas (évite les notifications inutiles).
        VERSION SIMPLIFIÉE : envoie juste un nouveau message (pas d'édition).
        """
        if not self.is_running or not self.bot or not self.loop:
            app_log_warn("Bot Discord non disponible pour vérifier les alertes")
            return

        # Exécuter la vérification dans le loop du bot
        asyncio.run_coroutine_threadsafe(
            self._check_and_resolve_alert_async(), self.loop
        )

    async def _check_and_resolve_alert_async(self):
        """Coroutine qui vérifie le dernier message et envoie un message de résolution si nécessaire."""
        try:
            app_log_info("🔍 Vérification du dernier message Discord...")

            channel = self.bot.get_channel(self.channel_id)
            if not channel:
                app_log_error(f"❌ Channel {self.channel_id} non trouvé")
                return

            app_log_info(f"✅ Channel trouvé : {channel.name}")

            # 1) Vérifier le dernier message du channel
            last_message = None
            try:
                async for message in channel.history(limit=1):
                    last_message = message
                    break
            except discord.errors.Forbidden:
                app_log_error(
                    "❌ Permission insuffisante pour lire l'historique des messages"
                )
                app_log_error(
                    "   Vérifiez que le bot a les permissions 'Read Message History' sur le serveur Discord"
                )
                return
            except Exception as e:
                app_log_error(f"❌ Erreur lors de la lecture de l'historique : {e}")
                return

            if not last_message:
                app_log_info("ℹ️ Aucun message dans le channel Discord")
                return

            app_log_info(
                f"📨 Dernier message trouvé (ID: {last_message.id}, Auteur: {last_message.author.name})"
            )

            # 2) Vérifier si c'est une alerte rouge
            is_red_alert = False
            if last_message.embeds:
                app_log_info(
                    f"   Le message contient {len(last_message.embeds)} embed(s)"
                )
                for embed in last_message.embeds:
                    app_log_info(f"   Embed title: {embed.title}")
                    if embed.title and DISCORD_ALERT_SEARCH_TOKEN in embed.title:
                        is_red_alert = True
                        app_log_info(
                            f"✅ Dernier message est une alerte rouge → Envoi du message de résolution"
                        )
                        break
            else:
                app_log_info("   Le message ne contient pas d'embed")

            if not is_red_alert:
                app_log_info(
                    f"ℹ️ Le dernier message n'est PAS une alerte rouge → Aucune action"
                )
                return

            # 3) Le dernier message est bien une alerte rouge → Envoyer un message de résolution
            try:
                # Embed simple et stylé
                resolution_embed = discord.Embed(
                    description="🟢 **Tout est revenu au VERT !** Le problème a été résolu.",
                    color=0x10B981,  # Vert
                )
                resolution_message = await channel.send(embed=resolution_embed)
                app_log_info(
                    f"✅ Message de résolution envoyé (ID: {resolution_message.id})"
                )
            except discord.errors.Forbidden:
                app_log_error("❌ Permission insuffisante pour envoyer des messages")
            except Exception as e:
                app_log_error(
                    f"❌ Erreur lors de l'envoi du message de résolution: {e}"
                )

        except Exception as e:
            app_log_error(f"❌ Erreur lors de la vérification: {e}")
            import traceback

            app_log_error(f"   Traceback: {traceback.format_exc()}")

    async def _edit_alert_message(self, alert_message, timestamp: str):
        """Édite un message d'alerte pour marquer 'RÉSOLU'."""
        try:
            resolved_embed = discord.Embed(
                title="✅ PROBLÈME RÉSOLU",
                description="Le voyant global est revenu au **VERT** ! Toutes les instances fonctionnent normalement.",
                color=0x10B981,  # Vert
            )
            resolved_embed.add_field(name="📅 Résolu le", value=timestamp, inline=True)
            resolved_embed.set_thumbnail(
                url="https://cdn-icons-png.flaticon.com/512/5610/5610944.png"
            )
            resolved_embed.set_footer(text=DISCORD_ALERT_SYSTEM_FOOTER)

            await alert_message.edit(embed=resolved_embed)
            app_log_info(
                f"✅ Message d'alerte édité en 'RÉSOLU' (ID: {alert_message.id})"
            )
        except discord.errors.Forbidden:
            app_log_error(
                "Permission insuffisante pour éditer les messages (le message n'a pas été envoyé par le bot)"
            )
        except Exception as e:
            app_log_error(f"Erreur lors de l'édition du message d'alerte: {e}")

    def send_red_alert(self, red_count: int, instances_list: str, timestamp: str):
        """
        Envoie une alerte rouge via le bot Discord (au lieu du webhook).
        Comme ça, le bot pourra éditer ce message plus tard.
        """
        if not self.is_running or not self.bot or not self.loop:
            app_log_warn("Bot Discord non disponible pour envoyer l'alerte")
            return

        # Exécuter l'envoi dans le loop du bot
        asyncio.run_coroutine_threadsafe(
            self._send_red_alert_async(red_count, instances_list, timestamp), self.loop
        )

    async def _send_red_alert_async(
        self, red_count: int, instances_list: str, timestamp: str
    ):
        """Coroutine qui envoie l'alerte rouge."""
        try:
            channel = self.bot.get_channel(self.channel_id)
            if not channel:
                app_log_error(f"Channel {self.channel_id} non trouvé")
                return

            # Créer l'embed d'alerte (même format que le webhook)
            alert_embed = discord.Embed(
                title=f"🔴 {DISCORD_ALERT_SEARCH_TOKEN}",
                description="Le voyant global est passé au **ROUGE** !",
                color=0xFF0000,  # Rouge
            )
            alert_embed.add_field(name="📅 Heure", value=timestamp, inline=True)
            alert_embed.add_field(
                name="📊 Instances en rouge", value=str(red_count), inline=True
            )
            alert_embed.add_field(
                name="📋 Liste des instances", value=instances_list, inline=False
            )
            alert_embed.set_thumbnail(
                url="https://cdn-icons-png.flaticon.com/512/8359/8359080.png"
            )
            alert_embed.set_footer(text=DISCORD_ALERT_SYSTEM_FOOTER)

            # Envoyer le message
            alert_message = await channel.send(embed=alert_embed)
            app_log_info(f"🔴 Alerte rouge envoyée via le bot (ID: {alert_message.id})")

        except discord.errors.Forbidden:
            app_log_error("Permission insuffisante pour envoyer des messages")
        except Exception as e:
            app_log_error(f"Erreur lors de l'envoi de l'alerte rouge: {e}")

    def stop(self):
        """Arrête le bot Discord (fermeture rapide sans attendre)."""
        if not self.should_run:
            return

        try:
            self.should_run = False  # Arrêter la boucle de reconnexion
            self.is_running = False
            if self.bot and self.loop:
                # Lancer la fermeture sans attendre (le thread daemon se terminera tout seul)
                asyncio.run_coroutine_threadsafe(self.bot.close(), self.loop)
            app_log_info("Bot Discord arrêté (fermeture rapide)")
        except Exception:
            pass  # On ignore les erreurs pour ne pas ralentir la fermeture


# Instance globale du bot Discord
_discord_bot = DiscordClearBot()

##################################### BAILS UTILES
##################################### BAILS UTILES
##################################### BAILS UTILES
##################################### BAILS UTILES
##################################### BAILS UTILES


_user32 = ctypes.windll.user32
_user32 = ctypes.windll.user32
SendMessageW = _user32.SendMessageW
PostMessageW = _user32.PostMessageW


class RECT(ctypes.Structure):
    _fields_ = [
        ("left", ctypes.c_long),
        ("top", ctypes.c_long),
        ("right", ctypes.c_long),
        ("bottom", ctypes.c_long),
    ]


try:
    UINT_PTR = wintypes.UINT_PTR
except AttributeError:
    UINT_PTR = ctypes.c_size_t


class NMHDR(ctypes.Structure):
    _fields_ = [
        ("hwndFrom", wintypes.HWND),
        ("idFrom", UINT_PTR),
        ("code", wintypes.UINT),
    ]


def click_connexion_button(
    hwnd, image_path=None, confidence=None, timeout=0.0, background: bool = False
):
    """
    Click 'Connexion' arrière-plan, sans encapsulation.
    - background=True : ne JAMAIS activer/focus avant le clic.
    Ordre :
      1) bouton WinForms 'Connexion' -> BM_CLICK
      2) sinon WM_COMMAND(BN_CLICKED) au parent
      3) fallback : clic client (WM_MOUSE*) sans activer
      4) ultime : VK_RETURN (si default), seulement si background=False
    """
    # 1) Bouton WinForms exact 'Connexion' => BM_CLICK (ne nécessite pas l'activation)
    try:
        btn = _find_winforms_button(
            hwnd, captions=("Connexion", "Connect", "OK", "Se connecter")
        )
        if btn:
            if _bm_click(btn):
                flow_log("Clic sur Connexion")
                return True
            else:
                if _send_bn_clicked_to_parent(btn):
                    flow_log("Clic sur Connexion")
                    return True
    except Exception:
        pass

    return False


def _find_winforms_button(
    hwnd_parent: int, captions=("Connexion", "Connect", "OK", "Se connecter")
) -> int | None:
    """
    Retourne le HWND du bouton WinForms dont la classe commence par 'WindowsForms10.BUTTON'
    et dont le texte (caption) correspond exactement à l’une des captions.
    Recherche en profondeur (descendants).
    """
    caps = [c.strip().lower() for c in captions]
    for h in _iter_children_recursive(hwnd_parent):
        cls = _safe_get_class(h)
        if not cls.startswith("WindowsForms10.BUTTON"):
            continue
        txt = _safe_get_text(h).strip().lower()
        if txt in caps:
            return h
    return None


def _safe_get_class(hwnd: int) -> str:
    try:
        return win32gui.GetClassName(hwnd) or ""
    except Exception:
        return ""


def _safe_get_text(hwnd: int) -> str:
    try:
        return win32gui.GetWindowText(hwnd) or ""
    except Exception:
        return ""


def _iter_children_recursive(parent_hwnd: int):
    res = []

    def enum_cb(h, _):
        res.append(h)
        # Descend récursivement
        win32gui.EnumChildWindows(h, enum_cb, None)

    try:
        win32gui.EnumChildWindows(parent_hwnd, enum_cb, None)
    except Exception:
        pass
    return res


def _bm_click(hwnd_button: int) -> bool:
    """
    Envoie un BM_CLICK sur un bouton (win32con.BM_CLICK).
    Si l’UI du client est standard (Win32/WinForms/WPF host de 'Button'), ça déclenche le click handler.
    """
    try:
        if not hwnd_button or not win32gui.IsWindow(hwnd_button):
            return False
        # Optionnel: s’assurer qu’il est activé/visible
        if not win32gui.IsWindowVisible(hwnd_button):
            # On peut tenter quand même ; certaines toolkits routent quand même.
            pass
        win32gui.SendMessage(hwnd_button, win32con.BM_CLICK, 0, 0)
        return True
    except Exception:
        return False
        return False


def _find_best_winforms_button_by_hint_substrings(
    hwnd_parent: int,
    hints: tuple[str, ...],
) -> int | None:
    """Meilleur bouton WinForms : score = longueur de la plus longue sous-chaîne dans le caption."""
    prepared = []
    for h in hints:
        s = (h or "").strip().lower()
        if s:
            prepared.append(s)
    if not prepared:
        return None
    prepared.sort(key=len, reverse=True)
    best_hwnd = None
    best_score = 0
    for hwnd in _iter_children_recursive(hwnd_parent):
        cls = _safe_get_class(hwnd)
        if not cls.startswith("WindowsForms10.BUTTON"):
            continue
        txt = _safe_get_text(hwnd).strip().lower()
        if not txt:
            continue
        score = 0
        for hint in prepared:
            if hint in txt:
                score = max(score, len(hint))
        if score > best_score:
            best_score = score
            best_hwnd = hwnd
    return best_hwnd


def click_ankabot_open_gestionnaire_toolbar_bg(main_hwnd: int) -> bool:
    """
    AnkaBot : ouvrir le gestionnaire de comptes via libellé WinForms (sans coordonnées).
    En complément du clic relatif (background_click_robust_by_relative).
    """
    hints = (
        "gestionnaire de comptes",
        "gestionnaire de compte",
        "gestionnaire",
        "mes comptes",
        "comptes",
        "accounts",
        "account manager",
    )
    btn = _find_best_winforms_button_by_hint_substrings(main_hwnd, hints)
    if not btn:
        return False
    if _bm_click(btn):
        flow_log("Ouverture gestionnaire de comptes V1")
        return True
    if _send_bn_clicked_to_parent(btn):
        flow_log("Ouverture gestionnaire de comptes V2")
        return True
    return False


# def _send_bn_clicked_to_parent(parent_hwnd: int, child_hwnd: int) -> bool:
#     """
#     Simule le 'click' d'un bouton via le message parent WM_COMMAND/BN_CLICKED.
#     Utile si SendMessage(BM_CLICK) sur le bouton n'a aucun effet.
#     """
#     try:
#         try:
#             ctrl_id = win32gui.GetDlgCtrlID(child_hwnd)
#         except Exception:
#             ctrl_id = 0

#         BN_CLICKED = 0               # notification BN_CLICKED
#         WM_COMMAND = win32con.WM_COMMAND

#         # WPARAM = (HIWORD = notif = BN_CLICKED) << 16 | (LOWORD = ctrl_id)
#         wparam = ((BN_CLICKED & 0xFFFF) << 16) | (ctrl_id & 0xFFFF)
#         lparam = child_hwnd          # HWND du contrôle

#         # Certains toolkits préfèrent SendMessage (synchrone) au parent
#         try:
#             win32gui.SendMessage(parent_hwnd, WM_COMMAND, wparam, lparam)
#             return True
#         except Exception:
#             # fallback asynchrone
#             win32api.PostMessage(parent_hwnd, WM_COMMAND, wparam, lparam)
#             return True
#     except Exception as e:
#         print(f"[WARN] _send_bn_clicked_to_parent failed: {e}")
#         return False


# --- version “par coordonnées relatives” sur le parent ---
def background_command_click_by_relative(
    parent_hwnd: int, rx: float, ry: float, dx: int = 0, dy: int = 0
) -> bool:
    try:
        l, t, r, b = win32gui.GetClientRect(parent_hwnd)
        W = max(1, r - l)
        H = max(1, b - t)
        x = int(max(0, min(1, rx)) * W) + int(dx)
        y = int(max(0, min(1, ry)) * H) + int(dy)
        CWP_ALL = 0x0001 | 0x0002 | 0x0004
        cwps = [CWP_ALL]
        if APP_VARIANT == "ankabot":
            cwps.append(0x0001)
        for fl in cwps:
            child = _deep_child_from_client_point(parent_hwnd, x, y, fl)
            if child and win32gui.IsWindow(child):
                if send_command_to_top_by_child(child):
                    return True
        return False
    except Exception as e:
        return False


# --- retrouver le deep child sous un point CLIENT du parent ---
def _deep_child_from_client_point(
    parent_hwnd: int,
    x_client: int,
    y_client: int,
    cwp_flags: int | None = None,
) -> int:
    CWP_SKIPINVISIBLE = 0x0001
    CWP_SKIPDISABLED = 0x0002
    CWP_SKIPTRANSPARENT = 0x0004
    if cwp_flags is None:
        cwp_flags = CWP_SKIPINVISIBLE | CWP_SKIPDISABLED | CWP_SKIPTRANSPARENT
    pt = (x_client, y_client)
    h = parent_hwnd
    last = h
    while True:
        try:
            child = win32gui.ChildWindowFromPointEx(h, pt, cwp_flags)
        except Exception:
            child = 0
        if not child or child == h:
            return last
        try:
            pt = win32gui.MapWindowPoints(h, child, pt)  # dispo sur certaines versions
        except AttributeError:
            pt = _map_client_to_client(h, child, pt[0], pt[1])
        last = child
        h = child


# --- envoi WM_COMMAND au top-level avec l’ID d’un child ---
def send_command_to_top_by_child(child_hwnd: int) -> bool:
    try:
        if not child_hwnd or not win32gui.IsWindow(child_hwnd):
            return False
        try:
            ctrl_id = win32gui.GetDlgCtrlID(child_hwnd)
        except Exception:
            ctrl_id = 0
        if ctrl_id == 0:
            # certains owner-draw placent id=0 : essaye le parent immédiat
            parent = win32gui.GetParent(child_hwnd) or 0
            if parent:
                try:
                    ctrl_id = win32gui.GetDlgCtrlID(parent)
                except Exception:
                    ctrl_id = 0
        top = _get_toplevel(child_hwnd)
        if ctrl_id == 0 or not top:
            return False
        # wParam = (HIWORD=notification=0, LOWORD=ID)
        wparam = (0 << 16) | (ctrl_id & 0xFFFF)
        # lParam = HWND du child (classique pour owner-draw)
        win32gui.SendMessage(top, win32con.WM_COMMAND, wparam, child_hwnd)
        return True
    except Exception as e:
        return False


class POINT(ctypes.Structure):
    _fields_ = [("x", wintypes.LONG), ("y", wintypes.LONG)]


def _client_to_screen(hwnd: int, x: int, y: int):
    pt = POINT(x, y)
    _user32.ClientToScreen(int(hwnd), ctypes.byref(pt))
    return pt.x, pt.y


def _screen_to_client(hwnd: int, x: int, y: int):
    pt = POINT(x, y)
    _user32.ScreenToClient(int(hwnd), ctypes.byref(pt))
    return pt.x, pt.y


def _map_client_to_client(src_hwnd: int, dst_hwnd: int, x: int, y: int):
    xs, ys = _client_to_screen(src_hwnd, x, y)
    return _screen_to_client(dst_hwnd, xs, ys)


# --- GA_ROOT pour remonter au top-level ---
def _get_toplevel(hwnd: int) -> int:
    try:
        return win32gui.GetAncestor(hwnd, win32con.GA_ROOT)
    except Exception:
        # fallback
        p = hwnd
        while True:
            n = win32gui.GetParent(p) or 0
            if not n:
                return p
            p = n


def find_dialog_for_instance(main_hwnd: int, title_substr: str, timeout: float = 5.0):
    """Cherche une fenêtre top-level du *même PID* dont le titre contient title_substr."""
    t0 = time.time()
    want = (title_substr or "").lower()
    pid = _get_pid(main_hwnd)

    while time.time() - t0 < timeout:
        found = []

        def enum_cb(h, _):
            if _is_toplevel_visible_of_pid(h, pid):
                title = win32gui.GetWindowText(h) or ""
                if want in title.lower():
                    found.append(h)

        win32gui.EnumWindows(enum_cb, None)

        if found:
            # Si plusieurs, on prend la plus récente (z-order) : dernière de EnumWindows ≈ plus “au dessus”
            return found[-1]
        time.sleep(0.05)
    return None


def _is_toplevel_visible_of_pid(hwnd: int, pid: int) -> bool:
    if not win32gui.IsWindow(hwnd) or not win32gui.IsWindowVisible(hwnd):
        return False
    return _get_pid(hwnd) == pid and (win32gui.GetParent(hwnd) == 0)


def _get_pid(hwnd: int) -> int:
    try:
        _, pid = win32gui.GetWindowThreadProcessId(hwnd)
        return int(pid or 0)
    except Exception:
        return 0


def _norm(s: str) -> str:
    # Normalisation simple pour ignorer accents/majuscules et ellipses
    if not s:
        return ""
    s = s.lower().replace("controleur", "contrôleur").replace("…", "...").strip()
    return s


def click_child_by_text(
    dialog_hwnd: int, targets: list[str], timeout: float = 2.0
) -> bool:
    """
    Cherche un enfant (ou petit-enfant…) dont le texte contient une des cibles,
    clique d’abord en BM_CLICK si c’est un BUTTON, sinon WM_COMMAND via son ID.
    """
    t0 = time.time()
    targets_n = [_norm(t) for t in targets]
    while time.time() - t0 < timeout:
        for h in _iter_children_recursive(dialog_hwnd):
            try:
                cls = win32gui.GetClassName(h) or ""
                txt = win32gui.GetWindowText(h) or ""
                if any(t in _norm(txt) for t in targets_n):
                    # 1) si vrai bouton WinForms/Win32
                    if cls.startswith("WindowsForms10.BUTTON") or cls == "Button":
                        if _bm_click(h):
                            flow_log(f"Clic sur « {txt.strip() or 'bouton'} »")
                            return True
                    # 2) fallback WM_COMMAND
                    # if _send_command_to_top_by_child(h):
                    if send_command_to_top_by_child(h):
                        flow_log(f"Clic sur « {txt.strip() or 'bouton'} »")
                        return True
            except Exception:
                pass
        time.sleep(0.05)
    return False


def close_gestionnaire_dialog(dlg_hwnd: int) -> bool:
    """
    Ferme la boîte soit en cliquant 'Charger' en bas (par WM_COMMAND via child sous position),
    soit en WM_CLOSE si échec. Background-safe.
    """
    # positions relatives testées pour le bouton 'Charger' (bas-centre)
    # on essaie 2-3 y pour couvrir les variations de layout
    tried = (
        (0.50, 0.86, 0, 0),
        (0.50, 0.88, 0, 0),
        (0.50, 0.84, 0, 0),
    )
    for rx, ry, dx, dy in tried:
        if background_command_click_by_relative(dlg_hwnd, rx, ry, dx, dy):
            # on laisse 200–400ms au form pour se fermer si c'est bien un 'OK'
            time.sleep(0.35)
            if not win32gui.IsWindow(dlg_hwnd):
                flow_log("Fermeture gestionnaire de comptes")
                return True
            # parfois le form reste ouvert (ex: validation non bloquante) -> on continue
    # fallback soft
    win32gui.SendMessage(dlg_hwnd, win32con.WM_CLOSE, 0, 0)
    time.sleep(0.2)
    closed = not win32gui.IsWindow(dlg_hwnd)
    if closed:
        flow_log("Fermeture gestionnaire de comptes")
    return closed


#################################################### jusque la tout est utilisé
#################################################### jusque la tout est utilisé
#################################################### jusque la tout est utilisé
#################################################### jusque la tout est utilisé

#######################   OUVRIR FICHIER   #######################
#######################   OUVRIR FICHIER   #######################
#######################   OUVRIR FICHIER   #######################
#######################   OUVRIR FICHIER   #######################
#######################   OUVRIR FICHIER   #######################
#######################   OUVRIR FICHIER   #######################
#######################   OUVRIR FICHIER   #######################
#######################   OUVRIR FICHIER   #######################
#######################   OUVRIR FICHIER   #######################
#######################   OUVRIR FICHIER   #######################
#######################   OUVRIR FICHIER   #######################
#######################   OUVRIR FICHIER   #######################
#######################   OUVRIR FICHIER   #######################
#######################   OUVRIR FICHIER   #######################
#######################   OUVRIR FICHIER   #######################
#######################   OUVRIR FICHIER   #######################
#######################   OUVRIR FICHIER   #######################
# ======================= OUVERTURE DE FICHIER (BG, ciblée instance) =======================
import os, time, ctypes
from ctypes import wintypes
import win32gui, win32con, win32api


# --- Utils de base ---
def _pid(hwnd: int) -> int:
    try:
        _, p = win32gui.GetWindowThreadProcessId(hwnd)
        return int(p or 0)
    except:
        return 0


def _class(hwnd: int) -> str:
    try:
        return win32gui.GetClassName(hwnd) or ""
    except:
        return ""


def _text(hwnd: int) -> str:
    try:
        return win32gui.GetWindowText(hwnd) or ""
    except:
        return ""


def _root_owner(hwnd: int) -> int:
    GA_ROOTOWNER = 3
    try:
        return win32gui.GetAncestor(hwnd, GA_ROOTOWNER)
    except:
        # fallback simple
        p = hwnd
        while True:
            par = win32gui.GetParent(p) or 0
            if not par:
                return p
            p = par


def _enum_children(hwnd: int):
    out = []

    def cb(h, _):
        out.append(h)
        try:
            win32gui.EnumChildWindows(h, cb, None)
        except:
            pass

    try:
        win32gui.EnumChildWindows(hwnd, cb, None)
    except:
        pass
    return out


# IDs “classiques” pour Common File Dialog (legacy)
IDOK = 1
EDT_FILENAME = 0x047C  # champ "Nom du fichier :"


# 1) Trouver UNIQUEMENT la boîte d’ "Ouvrir" liée à cette instance (PID + owner)
def find_open_dialog_for_instance(main_hwnd: int, timeout: float = 5.0) -> int | None:
    want_pid = _pid(main_hwnd)
    want_owner = _root_owner(main_hwnd)
    t0 = time.time()
    while time.time() - t0 < timeout:
        found = []

        def enum_cb(h, _):
            if not win32gui.IsWindowVisible(h):
                return
            if _pid(h) != want_pid:
                return
            if _root_owner(h) != want_owner:
                return  # même owner = modal de CETTE fenêtre
            cls = _class(h)
            tit = _text(h).lower()
            # heuristiques: vrai #32770 “Ouvrir”, ou shell intégré (CabinetWClass) avec titre contenant "ouvrir"
            if cls in ("#32770", "CabinetWClass") or "ouvrir" in tit or "open" in tit:
                found.append(h)

        win32gui.EnumWindows(enum_cb, None)
        if found:
            dlg = found[-1]  # la plus haute dans le z-order
            return dlg
        time.sleep(0.05)
    return None


# 2) Récupérer le champ "Nom du fichier"
def find_filename_edit(dlg: int) -> int | None:
    h = win32gui.GetDlgItem(dlg, EDT_FILENAME)
    if h and win32gui.IsWindow(h):
        return h
    # fallback: 1er Edit en bas de la boîte
    edits = [c for c in _enum_children(dlg) if _class(c) == "Edit"]
    if not edits:
        return None

    # on prend l’Edit avec la coordonnée 'top' la plus grande (le plus bas)
    def _top(hwnd):
        try:
            return win32gui.GetWindowRect(hwnd)[1]
        except:
            return 10**9

    edits.sort(key=_top)
    h = edits[-1]
    return h


# 3) Cliquer “Ouvrir” sans focus (IDOK)
def press_open_ok(dlg: int) -> bool:
    try:
        win32gui.SendMessage(dlg, win32con.WM_COMMAND, IDOK, 0)
        flow_log("Clic sur le bouton OK")
        return True
    except Exception:
        pass
        # fallback: bouton “Ouvrir”
        for c in _enum_children(dlg):
            if _class(c).startswith("Button") and _text(c).strip().lower() in (
                "ouvrir",
                "open",
                "&ouvrir",
                "&open",
            ):
                win32gui.SendMessage(c, win32con.BM_CLICK, 0, 0)
                flow_log("Clic sur le bouton OK")
                return True
    return False


# 4) Pipeline complet
def open_file_via_dialog_bg(main_hwnd: int, fullpath: str) -> bool:
    # normaliser → chemins Windows sans guillemets ni slashs
    want = os.path.normpath(fullpath.strip().strip('"')).replace("/", "\\")
    flow_log(f"Ouverture du script: {os.path.basename(want)}")

    dlg = find_open_dialog_for_instance(main_hwnd, timeout=4.0)
    if not dlg:
        flow_log("Dialogue Ouvrir introuvable")
        return False

    ed = find_filename_edit(dlg)
    if not ed:
        flow_log("Champ fichier introuvable")
        return False

    # WM_SETTEXT direct (pas de guillemets)
    try:
        win32gui.SendMessage(ed, win32con.WM_SETTEXT, 0, want)
    except Exception:
        flow_log("Échec saisie du chemin script")
        return False

    if not press_open_ok(dlg):
        flow_log("Échec validation dialogue Ouvrir")
        return False

    # laisser le temps de traiter
    time.sleep(0.25)
    flow_log("Script chargé")
    return True


# ======================= / OUVERTURE DE FICHIER =======================


#######################   FIN OUVRIR FICHIER   #######################
#######################   FIN OUVRIR FICHIER   #######################
#######################   FIN OUVRIR FICHIER   #######################
#######################   FIN OUVRIR FICHIER   #######################
#######################   FIN OUVRIR FICHIER   #######################
#######################   FIN OUVRIR FICHIER   #######################
#######################   FIN OUVRIR FICHIER   #######################
#######################   FIN OUVRIR FICHIER   #######################
#######################   FIN OUVRIR FICHIER   #######################
#######################   FIN OUVRIR FICHIER   #######################
#######################   FIN OUVRIR FICHIER   #######################
#######################   FIN OUVRIR FICHIER   #######################
#######################   FIN OUVRIR FICHIER   #######################
#######################   FIN OUVRIR FICHIER   #######################
#######################   FIN OUVRIR FICHIER   #######################
#######################   FIN OUVRIR FICHIER   #######################
#######################   FIN OUVRIR FICHIER   #######################
#######################   FIN OUVRIR FICHIER   #######################
#######################   FIN OUVRIR FICHIER   #######################
#######################   FIN OUVRIR FICHIER   #######################
#######################   FIN OUVRIR FICHIER   #######################
#######################   FIN OUVRIR FICHIER   #######################
#######################   FIN OUVRIR FICHIER   #######################
#######################   FIN OUVRIR FICHIER   #######################
#######################   FIN OUVRIR FICHIER   #######################
#######################   FIN OUVRIR FICHIER   #######################
#######################   FIN OUVRIR FICHIER   #######################
#######################   FIN OUVRIR FICHIER   #######################
#######################   FIN OUVRIR FICHIER   #######################
#######################   FIN OUVRIR FICHIER   #######################
#######################   FIN OUVRIR FICHIER   #######################
#######################   FIN OUVRIR FICHIER   #######################
#######################   FIN OUVRIR FICHIER   #######################


#######################   BOUTON CHARGER UN SCRIPT   #######################
#######################   BOUTON CHARGER UN SCRIPT   #######################
#######################   BOUTON CHARGER UN SCRIPT   #######################
#######################   BOUTON CHARGER UN SCRIPT   #######################


def click_script_loader_icon_async(
    main_hwnd, y_band=(40, 80), max_h=40, max_w=60, index_from_left=2
):
    """
    Identique à ta détection d’icônes, mais l'activation se fait en ASYNCHRONE:
    -> WM_COMMAND(BN_CLICKED) via PostMessage (donc pas de blocage).
    """

    def _child_rect_client(parent_hwnd, child_hwnd):
        try:
            L, T, R, B = win32gui.GetWindowRect(child_hwnd)
            (x1, y1) = win32gui.ScreenToClient(parent_hwnd, (L, T))
            (x2, y2) = win32gui.ScreenToClient(parent_hwnd, (R, B))
            return x1, y1, x2, y2
        except:
            return None

    ymin, ymax = y_band
    icons = []
    for h in _iter_all_descendants(main_hwnd):
        cls = _safe_class(h)
        if not cls.startswith("WindowsForms10.BUTTON"):
            continue
        if _safe_text(h).strip():  # icônes: caption vide
            continue
        rc = _child_rect_client(main_hwnd, h)
        if not rc:
            continue
        l, t, r, b = rc
        w, hgt = (r - l), (b - t)
        if hgt <= max_h and w <= max_w and ymin <= t <= ymax:
            icons.append((h, rc))
    if not icons:
        return False

    # tri gauche→droite
    icons.sort(key=lambda x: (x[1][0] + x[1][2]) // 2)
    idx = max(0, min(index_from_left, len(icons) - 1))
    h_btn, rc_btn = icons[idx]
    cid = safe_get_id(h_btn)
    parent = win32gui.GetParent(h_btn) or win32gui.GetAncestor(h_btn, win32con.GA_ROOT)
    if not parent or not _safe_is_window(parent):
        parent = main_hwnd

    # BN_CLICKED asynchrone
    BN_CLICKED = 0
    wparam = ((BN_CLICKED & 0xFFFF) << 16) | (cid & 0xFFFF)
    try:
        PostMessageW(parent, win32con.WM_COMMAND, wparam, h_btn)
        return True
    except Exception:
        return False


def _iter_all_descendants(root):
    res, stack, seen = [], [root], set()
    while stack:
        h = stack.pop()
        try:
            kids = []
            win32gui.EnumChildWindows(h, lambda c, _: kids.append(c), None)
        except:
            kids = []
        for c in kids:
            if c in seen:
                continue
            seen.add(c)
            res.append(c)
            stack.append(c)
    return res


#######################   FIN BOUTON CHARGER UN SCRIPT   #######################
#######################   FIN BOUTON CHARGER UN SCRIPT   #######################
#######################   FIN BOUTON CHARGER UN SCRIPT   #######################
#######################   FIN BOUTON CHARGER UN SCRIPT   #######################


#######################   HELPERS DE MERDE     #######################
#######################   HELPERS DE MERDE     #######################
#######################   HELPERS DE MERDE     #######################


def safe_get_id(hwnd):
    try:
        return win32gui.GetDlgCtrlID(hwnd)
    except Exception:
        return None


def _safe_class(hwnd: int) -> str:
    try:
        return win32gui.GetClassName(hwnd) or ""
    except:
        return ""


def _safe_text(hwnd: int) -> str:
    try:
        return win32gui.GetWindowText(hwnd) or ""
    except:
        return ""


def _client_rect(hwnd: int):
    l, t, r, b = win32gui.GetClientRect(hwnd)
    return l, t, r, b


def _client_to_screen(hwnd: int, x: int, y: int):
    class POINT(ctypes.Structure):
        _fields_ = [("x", ctypes.c_long), ("y", ctypes.c_long)]

    pt = POINT(x, y)
    _user32.ClientToScreen(int(hwnd), ctypes.byref(pt))
    return pt.x, pt.y


############### TEMPORAIRE ###############


def _try_bm_click(child: int) -> bool:
    try:
        win32gui.SendMessage(child, win32con.BM_CLICK, 0, 0)
        return True
    except Exception as e:
        return False


def _try_wm_command_bn_clicked(target_parent: int, child: int) -> bool:
    try:
        ctrl_id = win32gui.GetDlgCtrlID(child) or 0
    except Exception:
        ctrl_id = 0
    if not target_parent or ctrl_id == 0:
        return False
    BN_CLICKED = 0
    wparam = ((BN_CLICKED & 0xFFFF) << 16) | (ctrl_id & 0xFFFF)
    try:
        win32gui.SendMessage(target_parent, win32con.WM_COMMAND, wparam, child)
        return True
    except Exception as e:
        return False


def _try_wm_command_neutral(target_parent: int, child: int) -> bool:
    try:
        ctrl_id = win32gui.GetDlgCtrlID(child) or 0
    except Exception:
        ctrl_id = 0
    if not target_parent or ctrl_id == 0:
        return False
    wparam = (0 << 16) | (ctrl_id & 0xFFFF)
    try:
        win32gui.SendMessage(target_parent, win32con.WM_COMMAND, wparam, child)
        return True
    except Exception as e:
        return False


def background_click_robust_by_relative(
    parent_hwnd: int, rx: float, ry: float, dx: int = 0, dy: int = 0
) -> bool:
    """
    Vise le child SOUS le point (rx,ry) relatif au parent.
    Ordre d’essais:
      - si BUTTON -> BM_CLICK
      - sinon WM_COMMAND(BN_CLICKED) vers top-level
      - sinon WM_COMMAND(neutral) vers top-level
      - retry sur PARENT immédiat (certaines app gèrent au niveau parent)
    Mode AnkaBot : second passage hit-test (CWP_SKIPINVISIBLE seul) si la fenêtre
    n’est pas active — certains contrôles passent en « disabled »/transparent pour
    ChildWindowFromPointEx et ne sont vus qu’avec un filtre assoupli.
    """
    try:
        l, t, r, b = win32gui.GetClientRect(parent_hwnd)
        W = max(1, r - l)
        H = max(1, b - t)
        x = int(max(0, min(1, rx)) * W) + int(dx)
        y = int(max(0, min(1, ry)) * H) + int(dy)

        CWP_ALL = 0x0001 | 0x0002 | 0x0004
        cwps = [CWP_ALL]
        if APP_VARIANT == "ankabot":
            cwps.append(0x0001)

        for fl in cwps:
            child = _deep_child_from_client_point(parent_hwnd, x, y, fl)
            if not child or not win32gui.IsWindow(child):
                continue

            cls = _safe_class(child)
            txt = _safe_text(child)
            try:
                cid = win32gui.GetDlgCtrlID(child) or 0
            except:
                cid = 0

            top = win32gui.GetAncestor(child, win32con.GA_ROOT) or parent_hwnd
            par = win32gui.GetParent(child) or 0

            # 1) vrai bouton ?
            if cls.startswith("WindowsForms10.BUTTON") or cls == "Button":
                if _try_bm_click(child):
                    return True
                if _try_wm_command_bn_clicked(top, child):
                    return True
                if par and _try_wm_command_bn_clicked(par, child):
                    return True

            # 2) pas un bouton → owner-draw/menu/panel : on force BN_CLICKED via ID
            if _try_wm_command_bn_clicked(top, child):
                return True
            if _try_wm_command_neutral(top, child):
                return True
            if par and _try_wm_command_bn_clicked(par, child):
                return True
            if par and _try_wm_command_neutral(par, child):
                return True

        return False
    except Exception as e:
        return False


############### TEMPORAIRE ###############
############### TEMPORAIRE ###############
# ---------- helpers sûrs ----------
def _safe_is_window(h):
    try:
        return bool(h) and win32gui.IsWindow(h)
    except:
        return False


def _safe_get_toplevel(hwnd: int) -> int | None:
    """Toujours sûr même si hwnd est invalide."""
    try:
        if not _safe_is_window(hwnd):
            return None
        try:
            return win32gui.GetAncestor(hwnd, win32con.GA_ROOT)
        except Exception:
            p = hwnd
            for _ in range(32):
                if not _safe_is_window(p):
                    return None
                n = win32gui.GetParent(p) or 0
                if not n:
                    return p
                p = n
            return p
    except:
        return None


def _enum_children(parent: int):
    out = []

    def cb(h, _):
        out.append(h)

    try:
        win32gui.EnumChildWindows(parent, cb, None)
    except:
        pass
    return out


def _find_child_by_id(parent: int, ctrl_id: int) -> int | None:
    for h in _enum_children(parent):
        try:
            if win32gui.GetDlgCtrlID(h) == ctrl_id:
                return h
        except:
            pass
    return None


def _bm_click(hwnd_button: int) -> bool:
    try:
        if not _safe_is_window(hwnd_button):
            return False
        win32gui.SendMessage(hwnd_button, win32con.BM_CLICK, 0, 0)
        return True
    except:
        return False


def _send_bn_clicked_to_parent(child_hwnd: int) -> bool:
    try:
        if not _safe_is_window(child_hwnd):
            return False
        parent = win32gui.GetParent(child_hwnd) or _safe_get_toplevel(child_hwnd)
        if not _safe_is_window(parent):
            return False
        try:
            cid = win32gui.GetDlgCtrlID(child_hwnd)
        except:
            cid = 0
        wparam = ((0 & 0xFFFF) << 16) | (cid & 0xFFFF)  # notification=0, LOWORD=id
        win32gui.SendMessage(parent, win32con.WM_COMMAND, wparam, child_hwnd)
        return True
    except:
        return False


def click_child_by_id(parent_hwnd: int, ctrl_id: int) -> bool:
    """Re-trouve le bouton par ID puis tente BM_CLICK, sinon WM_COMMAND(BN_CLICKED)."""
    h = _find_child_by_id(parent_hwnd, ctrl_id)
    if not h:
        return False
    if _bm_click(h):
        return True
    if _send_bn_clicked_to_parent(h):
        return True
    return False


############### TEMPORAIRE ###############
############### TEMPORAIRE ###############

# ============ DUMPING UTILS ============


def _child_rect_client(parent_hwnd: int, child_hwnd: int):
    try:
        L, T, R, B = win32gui.GetWindowRect(child_hwnd)
        x1, y1 = _screen_to_client(parent_hwnd, L, T)
        x2, y2 = _screen_to_client(parent_hwnd, R, B)
        return x1, y1, x2, y2
    except Exception:
        return None


def dump_all_children_with_rects(parent_hwnd: int, only_buttons: bool = False):
    print(f"[DUMP-ALL] parent=0x{parent_hwnd:08X}")
    for h in _iter_children_recursive(parent_hwnd):
        cls = _safe_get_class(h)
        if only_buttons and not (
            cls.startswith("WindowsForms10.BUTTON") or cls == "Button"
        ):
            continue
        txt = _safe_get_text(h)
        rc = _child_rect_client(parent_hwnd, h)
        try:
            cid = win32gui.GetDlgCtrlID(h)
        except Exception:
            cid = None
        print(f"  hwnd=0x{h:08X} id={cid} class='{cls}' text='{txt}' rect={rc}")


def dump_near_point(
    parent_hwnd: int,
    rx: float,
    ry: float,
    radius_px: int = 40,
    only_buttons: bool = True,
):
    """Tri par distance depuis (rx, ry) en client du parent. Très utile pour identifier l’icône visée."""
    l, t, r, b = win32gui.GetClientRect(parent_hwnd)
    W, H = max(1, r - l), max(1, b - t)
    px = int(max(0, min(1, rx)) * W)
    py = int(max(0, min(1, ry)) * H)

    print(
        f"[DUMP-NEAR] parent=0x{parent_hwnd:08X} point=({px},{py}) radius={radius_px} only_buttons={only_buttons}"
    )
    rows = []
    for h in _iter_children_recursive(parent_hwnd):
        cls = _safe_get_class(h)
        if only_buttons and not (
            cls.startswith("WindowsForms10.BUTTON") or cls == "Button"
        ):
            continue
        rc = _child_rect_client(parent_hwnd, h)
        if not rc:
            continue
        x1, y1, x2, y2 = rc
        cx, cy = (x1 + x2) // 2, (y1 + y2) // 2
        dx, dy = cx - px, cy - py
        d2 = dx * dx + dy * dy
        if abs(dx) <= radius_px and abs(dy) <= radius_px:
            try:
                cid = win32gui.GetDlgCtrlID(h)
            except Exception:
                cid = None
            rows.append(
                (d2, h, cid, cls, _safe_get_text(h), (x1, y1, x2, y2), (cx, cy))
            )

    rows.sort(key=lambda z: z[0])
    if not rows:
        print("  (aucun contrôle dans le rayon)")
        return

    for d2, h, cid, cls, txt, rc, (cx, cy) in rows[:20]:
        print(
            f"  d2={d2:<6} hwnd=0x{h:08X} id={cid} class='{cls}' text='{txt}' rect={rc} center=({cx},{cy})"
        )


def dump_buttons(parent_hwnd: int):
    dump_all_children_with_rects(parent_hwnd, only_buttons=True)


#######################   FIN DES HELPERS DE MERDE     #######################
#######################   FIN DES HELPERS DE MERDE     #######################
#######################   FIN DES HELPERS DE MERDE     #######################

#######################   TREE ZEBI    #######################
#######################   TREE ZEBI    #######################
#######################   TREE ZEBI    #######################

TV_FIRST = 0x1100
TVM_GETNEXTITEM = TV_FIRST + 10
TVM_SELECTITEM = TV_FIRST + 11
TVM_ENSUREVISIBLE = TV_FIRST + 20
TVM_GETITEMRECT = TV_FIRST + 4

TVGN_ROOT = 0x0000
TVGN_NEXT = 0x0001
TVGN_CARET = 0x0009

WM_NOTIFY = 0x004E
NM_DBLCLK = -3


def _find_first_treeview(hwnd_parent: int) -> int | None:
    queue, seen = [hwnd_parent], set()
    while queue:
        h = queue.pop(0)
        if not h or h in seen:
            continue
        seen.add(h)
        try:
            cls = win32gui.GetClassName(h) or ""
            if "SysTreeView32" in cls:
                return h
        except Exception:
            pass
        try:
            kids = []
            win32gui.EnumChildWindows(h, lambda ch, _: kids.append(ch), None)
            queue.extend(kids)
        except Exception:
            pass
    return None


def _find_first_treeview(hwnd_parent: int) -> int | None:
    queue, seen = [hwnd_parent], set()
    while queue:
        h = queue.pop(0)
        if not h or h in seen:
            continue
        seen.add(h)
        try:
            cls = win32gui.GetClassName(h) or ""
            if "SysTreeView32" in cls:
                return h
        except Exception:
            pass
        try:
            kids = []
            win32gui.EnumChildWindows(h, lambda ch, _: kids.append(ch), None)
            queue.extend(kids)
        except Exception:
            pass
    return None


def _tv_select_by_index_safe(tv: int, index: int) -> int | None:
    try:
        if not tv or not win32gui.IsWindow(tv):
            return None
        h = win32gui.SendMessage(tv, TVM_GETNEXTITEM, TVGN_ROOT, 0)
        if not h:
            return None
        for _ in range(max(0, int(index))):
            nxt = win32gui.SendMessage(tv, TVM_GETNEXTITEM, TVGN_NEXT, h)
            if not nxt:
                break
            h = nxt
        win32gui.SendMessage(tv, TVM_ENSUREVISIBLE, 0, h)
        ok = win32gui.SendMessage(tv, TVM_SELECTITEM, TVGN_CARET, h)
        return h if ok else None
    except Exception:
        return None


def _tv_row_y_for_index(tv: int, index: int) -> int:
    try:
        l, t, r, b = win32gui.GetClientRect(tv)
        H = max(1, b - t)
    except Exception:
        H = 600
    row_h = max(16, min(24, H // 32 or 18))
    y = 8 + row_h * max(0, int(index))
    return max(4, min(max(5, H - 6), y))


def _notify_parent_nm_dblclk_safe(tv: int) -> bool:
    try:
        if not tv or not win32gui.IsWindow(tv):
            return False
        parent = win32gui.GetParent(tv) or win32gui.GetAncestor(tv, win32con.GA_PARENT)
        if not parent or not win32gui.IsWindow(parent):
            return False
        try:
            ctrl_id = win32gui.GetDlgCtrlID(tv) or 0
        except Exception:
            ctrl_id = 0
        nm = NMHDR()
        nm.hwndFrom = tv
        nm.idFrom = ctrl_id
        nm.code = ctypes.c_uint(NM_DBLCLK).value
        SendMessageW(parent, WM_NOTIFY, ctrl_id, ctypes.byref(nm))
        return True
    except Exception:
        return False


def _post_true_double_click(hwnd_target: int, x: int, y: int):
    try:
        lp = (y << 16) | (x & 0xFFFF)
        dct_ms = int(_user32.GetDoubleClickTime() or 500)
        PostMessageW(hwnd_target, win32con.WM_MOUSEMOVE, 0, lp)
        PostMessageW(hwnd_target, win32con.WM_LBUTTONDOWN, win32con.MK_LBUTTON, lp)
        PostMessageW(hwnd_target, win32con.WM_LBUTTONUP, 0, lp)
        time.sleep((dct_ms * 0.35) / 1000.0)
        PostMessageW(hwnd_target, win32con.WM_LBUTTONDOWN, win32con.MK_LBUTTON, lp)
        PostMessageW(hwnd_target, win32con.WM_LBUTTONDBLCLK, win32con.MK_LBUTTON, lp)
        PostMessageW(hwnd_target, win32con.WM_LBUTTONUP, 0, lp)
    except Exception:
        pass


def _tv_row_y_for_index(tv: int, index: int) -> int:
    """Heuristique : calcule un y plausible pour la ligne `index` (client coords)."""
    l, t, r, b = win32gui.GetClientRect(tv)
    H = max(1, b - t)
    # heuristique de hauteur de ligne (16–22px en général)
    row_h = max(16, min(24, H // 32 or 18))
    y = 8 + row_h * max(0, int(index))
    # clamp
    return max(4, min(H - 6, y))


def _post_true_double_click(hwnd_target: int, x: int, y: int):
    lp = (y << 16) | (x & 0xFFFF)
    dct_ms = int(_user32.GetDoubleClickTime() or 500)
    PostMessageW(hwnd_target, win32con.WM_MOUSEMOVE, 0, lp)
    PostMessageW(hwnd_target, win32con.WM_LBUTTONDOWN, win32con.MK_LBUTTON, lp)
    PostMessageW(hwnd_target, win32con.WM_LBUTTONUP, 0, lp)
    time.sleep((dct_ms * 0.35) / 1000.0)
    PostMessageW(hwnd_target, win32con.WM_LBUTTONDOWN, win32con.MK_LBUTTON, lp)
    PostMessageW(hwnd_target, win32con.WM_LBUTTONDBLCLK, win32con.MK_LBUTTON, lp)
    PostMessageW(hwnd_target, win32con.WM_LBUTTONUP, 0, lp)


def activate_controller_by_index_background_strong(
    main_hwnd: int, index: int = 0
) -> bool:
    """
    100% background, pas de foreground volé.
    - re-résout le TreeView à CHAQUE étape (jamais de handle périmé)
    - SELECT caret index
    - WM_SETFOCUS (focus logique interne au process, pas de vol de foreground)
    - Double-clic asynchrone sur plusieurs X plausibles à la ligne 'index'
    - WM_NOTIFY(NM_DBLCLK) au parent en backup
    """
    # 1) resolve tv vivant
    tv = _find_first_treeview(main_hwnd)
    if not tv or not win32gui.IsWindow(tv):
        flow_log("Liste des contrôleurs introuvable")
        return False

    # 2) sélection caret
    hitem = _tv_select_by_index_safe(tv, index)
    if not hitem:
        flow_log(f"Sélection contrôleur index {index} impossible")
        return False

    # 3) re-resolve une seconde fois pour contrer recréation async
    tv2 = _find_first_treeview(main_hwnd)
    if tv2 and tv2 != tv and win32gui.IsWindow(tv2):
        tv = tv2

    # 4) focus logique interne (pas de SetForegroundWindow)
    try:
        SendMessageW(tv, win32con.WM_SETFOCUS, 0, 0)
    except Exception:
        pass

    # 5) calcule une ligne Y plausible
    y = _tv_row_y_for_index(tv, index)
    # plusieurs X candidats (selon indentation/icone/texte)
    try:
        l, t, r, b = win32gui.GetClientRect(tv)
    except Exception:
        l, t, r, b = 0, 0, 600, 400
    xs = [28, 42, 64, max(80, (r - l) // 4)]

    # 6) envoi des dblclicks de fond
    for x in xs:
        _post_true_double_click(tv, int(x), int(y))
        time.sleep(0.08)

    # 7) bonus : notifie aussi le parent
    _notify_parent_nm_dblclk_safe(tv)

    flow_log("Activation du contrôleur")
    return True


#######################   FIN TREE ZEBI    #######################
#######################   FIN TREE ZEBI    #######################
#######################   FIN TREE ZEBI    #######################
#######################   FIN TREE ZEBI    #######################


def _persist_holdings_to_disk():
    """Sauvegarde holdings (TS/M) + timestamp dans HOLDINGS_STATE_PATH (écriture atomique)."""
    dirpath = os.path.dirname(HOLDINGS_STATE_PATH) or "."
    try:
        os.makedirs(dirpath, exist_ok=True)
    except Exception:
        pass

    with _revenue_lock:
        out = {
            "schema": 1,
            "last_player_update_ts": _revenue_data.get("last_player_update_ts", 0),
            "holdings": {
                "TS": dict((_revenue_data.get("holdings") or {}).get("TS", {})),
                "M": dict((_revenue_data.get("holdings") or {}).get("M", {})),
            },
        }

    tmp_fd, tmp_path = tempfile.mkstemp(prefix="holdings_", suffix=".json", dir=dirpath)
    try:
        with os.fdopen(tmp_fd, "w", encoding="utf-8") as f:
            json.dump(out, f, ensure_ascii=False, indent=2)
        os.replace(tmp_path, HOLDINGS_STATE_PATH)
    except Exception:
        try:
            os.remove(tmp_path)
        except Exception:
            pass


def _load_holdings_from_disk():
    """Charge holdings sauvegardés (TS/M). Accepte legacy 'Metier' et normalise vers 'M'."""
    try:
        if not os.path.exists(HOLDINGS_STATE_PATH):
            return False
        with open(HOLDINGS_STATE_PATH, "r", encoding="utf-8") as f:
            data = json.load(f)
        holds_in = data.get("holdings", {}) or {}
        last_ts = data.get("last_player_update_ts", 0)

        ts_map = holds_in.get("TS", {}) or {}
        m_map = holds_in.get("M", {}) or holds_in.get("Metier", {}) or {}

        with _revenue_lock:
            _revenue_data.setdefault("holdings", {"TS": {}, "M": {}})
            _revenue_data["holdings"].setdefault("TS", {})
            _revenue_data["holdings"].setdefault("M", {})
            for k, v in ts_map.items():
                try:
                    _revenue_data["holdings"]["TS"][k] = int(v)
                except Exception:
                    pass
            for k, v in m_map.items():
                try:
                    _revenue_data["holdings"]["M"][k] = int(v)
                except Exception:
                    pass
            if last_ts:
                _revenue_data["last_player_update_ts"] = last_ts
        return True
    except Exception:
        return False


def _holdings_snapshot():
    with _revenue_lock:
        holds = _revenue_data.get("holdings") or {"TS": {}, "M": {}}
        ts_map = holds.get("TS", {}) if isinstance(holds, dict) else {}
        m_map = holds.get("M", {}) if isinstance(holds, dict) else {}
        return {
            "holdings": {
                "TS": dict(ts_map) if isinstance(ts_map, dict) else {},
                "M": dict(m_map) if isinstance(m_map, dict) else {},
            },
            "last_player_update_ts": _revenue_data.get("last_player_update_ts", 0),
        }


def _normalize_holdings_payload(payload: dict) -> Dict[str, Dict[str, int]]:
    normalized = {"TS": {}, "M": {}}
    if not isinstance(payload, dict):
        return normalized

    alias_sets = {
        "TS": {"TS"},
        "M": {"M", "METIER", "MÉTIER", "METI"},
    }

    def add_entries(kind_key: str, entries):
        if not isinstance(entries, dict):
            return
        for server, value in entries.items():
            try:
                val_int = int(float(value))
            except Exception:
                continue
            normalized[kind_key][str(server)] = val_int

    for key, val in payload.items():
        if key is None:
            continue
        upper = str(key).strip().upper()
        for target_kind, aliases in alias_sets.items():
            if upper in aliases:
                add_entries(target_kind, val)
                break

    return normalized


def _apply_holdings_payload(payload: dict, last_ts=None) -> bool:
    normalized = _normalize_holdings_payload(payload)
    changed = False

    with _revenue_lock:
        holds = _revenue_data.setdefault("holdings", {"TS": {}, "M": {}})
        for kind in ("TS", "M"):
            if not normalized[kind]:
                continue
            kind_map = holds.setdefault(kind, {})
            for server, value in normalized[kind].items():
                if kind_map.get(server) != value:
                    kind_map[server] = value
                    changed = True
        if last_ts is not None:
            try:
                ts_val = float(last_ts)
                if _revenue_data.get("last_player_update_ts") != ts_val:
                    _revenue_data["last_player_update_ts"] = ts_val
                    changed = True
            except Exception:
                pass

    if changed:
        try:
            _persist_holdings_to_disk()
        except Exception:
            pass
        try:
            bus.revenue_updated.emit()
        except Exception:
            pass

    return changed


VALID_DAYS_KEYS = {"mon": 0, "tue": 1, "wed": 2, "thu": 3, "fri": 4, "sat": 5, "sun": 6}


def load_prefs() -> dict:
    try:
        if os.path.exists(PREFS_FILE):
            with open(PREFS_FILE, "r", encoding="utf-8") as f:
                data = json.load(f)

            def deep_merge(a, b):
                if isinstance(a, dict) and isinstance(b, dict):
                    out = dict(a)
                    for k, v in b.items():
                        if k in out:
                            out[k] = deep_merge(out[k], v)
                        else:
                            out[k] = v
                    return out
                return b if b is not None else a

            return deep_merge(DEFAULT_PREFS, data)
    except Exception:
        pass
    # Fichier absent : on le crée avec les valeurs par défaut
    default = json.loads(json.dumps(DEFAULT_PREFS))
    try:
        save_prefs(default, immediate=True)
    except Exception:
        pass
    return default


def save_prefs(prefs: dict, immediate: bool = False):
    """Sauvegarde settings.json (debounce 400 ms sauf immediate=True)."""
    global _save_prefs_timer, _save_prefs_pending
    with _save_prefs_lock:
        _save_prefs_pending = prefs
        if _save_prefs_timer is not None:
            try:
                _save_prefs_timer.cancel()
            except Exception:
                pass
            _save_prefs_timer = None
        if not immediate:

            def _flush():
                flush_save_prefs()

            _save_prefs_timer = threading.Timer(SAVE_PREFS_DEBOUNCE_S, _flush)
            _save_prefs_timer.daemon = True
            _save_prefs_timer.start()
            return
        _save_prefs_pending = None
    _write_prefs_file(prefs)


def get_bot_root(prefs: dict) -> str:
    """Retourne le chemin du répertoire bot (instance), normalisé. Utilise prefs['bot_root'] si présent."""
    raw = (prefs or {}).get("bot_root", "").strip()
    if raw:
        return os.path.normpath(os.path.abspath(raw))
    return os.path.normpath(_BOT_ROOT_DEFAULT)


def resolve_path_from_bot_root(
    prefs: dict, relative_path: str, default: str = ""
) -> str:
    """Si relative_path est relatif, le préfixe avec bot_root ; sinon retourne relative_path tel quel."""
    p = (relative_path or default).strip()
    if not p:
        return ""
    if os.path.isabs(p):
        return os.path.normpath(p)
    root = get_bot_root(prefs)
    return os.path.normpath(os.path.join(root, p))


def resolve_autopilot_config_path(prefs: dict, config_value: str) -> str:
    """Retourne le chemin complet du fichier config d'autopilot. Si relatif, sous SnowMaster/autopilot/."""
    if not (config_value or "").strip():
        return ""
    cv = config_value.strip()
    if os.path.isabs(cv):
        return os.path.normpath(cv)
    return os.path.normpath(os.path.join(AUTOPILOT_DIR, cv))


def get_autoload_instances_file(prefs: dict) -> str:
    """Fichier des instances à charger au démarrage : Instances.json dans SnowMaster, ou ancienne clé prefs."""
    if (prefs or {}).get("bot_root"):
        return INSTANCES_FILE
    return (prefs or {}).get("autoload_instances_file") or INSTANCES_FILE


def normalize_instance_record(data: dict) -> dict:
    """Normalise les clés controller/exe/images/ratio depuis un dict config."""
    controller = (
        data.get("controller")
        or data.get("controller_path")
        or data.get("script")
        or ""
    )
    exe = data.get("exe") or data.get("exe_path") or data.get("client_exe") or ""
    images = data.get("images") or data.get("images_dir") or ""
    try:
        ratio = float(data.get("ratio") if data.get("ratio") is not None else 0.5)
    except Exception:
        ratio = 0.5
    return {
        "title": str(data.get("title") or "").strip(),
        "controller": str(controller).strip() if controller else "",
        "exe": str(exe).strip() if exe else "",
        "images": str(images).strip() if images else "",
        "ratio": ratio,
    }


def load_instance_record_from_disk(title: str) -> Optional[dict]:
    """Lit la fiche d'une instance dans instances.json (autoload)."""
    if not title:
        return None
    try:
        autoload_file = get_autoload_instances_file(_prefs)
        if not autoload_file or not os.path.exists(autoload_file):
            return None
        with open(autoload_file, "r", encoding="utf-8") as f:
            autos = json.load(f)
        if not isinstance(autos, list):
            return None
        for inst_data in autos:
            if not isinstance(inst_data, dict):
                continue
            if str(inst_data.get("title") or "").strip() != title:
                continue
            return normalize_instance_record(inst_data)
    except Exception:
        pass
    return None


def apply_disk_record_to_instance(inst: "InstanceState", rec: Optional[dict]) -> bool:
    """Complète controller/exe manquants depuis une fiche disque. Retourne True si modifié."""
    if not inst or not rec:
        return False
    changed = False
    disk_ctrl = (rec.get("controller") or "").strip()
    disk_exe = (rec.get("exe") or "").strip()
    disk_images = (rec.get("images") or "").strip()
    cur_ctrl = (getattr(inst, "controller_path", None) or "").strip()
    cur_exe = (getattr(inst, "exe_path", None) or "").strip()
    if disk_ctrl and (not cur_ctrl or not os.path.exists(cur_ctrl)):
        if os.path.exists(disk_ctrl):
            inst.controller_path = disk_ctrl
            changed = True
    if disk_exe and (not cur_exe or not os.path.exists(cur_exe)):
        if os.path.exists(disk_exe):
            inst.exe_path = disk_exe
            changed = True
        else:
            resolved = resolve_path_from_bot_root(_prefs, disk_exe, disk_exe)
            if resolved and os.path.exists(resolved):
                inst.exe_path = resolved
                changed = True
    if disk_images and not (getattr(inst, "images_dir", None) or "").strip():
        inst.images_dir = disk_images
        changed = True
    return changed


def parse_time_hhmm(s: str) -> Optional[Tuple[int, int]]:
    try:
        hh, mm = s.strip().split(":")
        return int(hh), int(mm)
    except Exception:
        return None


def now_weekday_hour_min():
    now = datetime.now()
    return now.weekday(), now.hour, now.minute


def day_matches(spec: str, wd: int) -> bool:
    spec = (spec or "").strip().lower()
    if not spec or spec == "all" or spec == "*":
        return True
    parts = [p.strip() for p in spec.replace(" ", "").split(",") if p.strip()]
    wanted = set()
    for p in parts:
        if "-" in p:
            a, b = p.split("-", 1)
            if a in VALID_DAYS_KEYS and b in VALID_DAYS_KEYS:
                ai, bi = VALID_DAYS_KEYS[a], VALID_DAYS_KEYS[b]
                if ai <= bi:
                    rng = range(ai, bi + 1)
                else:
                    rng = list(range(ai, 7)) + list(range(0, bi + 1))
                for x in rng:
                    wanted.add(x)
        else:
            if p in VALID_DAYS_KEYS:
                wanted.add(VALID_DAYS_KEYS[p])
    if not wanted:
        return True
    return wd in wanted


def time_in_range(hhmm_from: str, hhmm_to: str, h: int, m: int) -> bool:
    t_from = parse_time_hhmm(hhmm_from) or (0, 0)
    t_to = parse_time_hhmm(hhmm_to) or (23, 59)
    t_now = (h, m)

    def to_minutes(t):
        return t[0] * 60 + t[1]

    f = to_minutes(t_from)
    t = to_minutes(t_to)
    n = to_minutes(t_now)
    if f <= t:
        return f <= n <= t
    return n >= f or n <= t


def match_autopilot_schedule(prefs: dict) -> Optional[dict]:
    ap = prefs.get("autopilot") or {}
    schedules = ap.get("schedules") or []
    wd, hh, mm = now_weekday_hour_min()
    for sch in schedules:
        days = sch.get("days", "all")
        fr = sch.get("from", "00:00")
        to = sch.get("to", "23:59")
        if day_matches(days, wd) and time_in_range(fr, to, hh, mm):
            return sch
    return None


# ======================= WIN32 UTILS ======================
def bring_to_front(hwnd):
    """Met la fenêtre au premier plan sur l'écran configuré (screen_to_use)."""
    try:
        monitor = get_monitor_by_screen_number(screen_to_use())
        screen_left = monitor["left"]
        screen_top = monitor["top"]

        # Placer au coin en haut à gauche de l'écran choisi
        x = screen_left
        y = screen_top

        # Restaurer si minimisée
        win32gui.ShowWindow(hwnd, win32con.SW_RESTORE)
        time.sleep(0.05)

        # Déplacer vers l'écran choisi
        win32gui.SetWindowPos(
            hwnd,
            win32con.HWND_TOP,
            x,
            y,
            0,
            0,
            win32con.SWP_NOSIZE | win32con.SWP_SHOWWINDOW,
        )

        # Mettre au premier plan
        win32gui.SetForegroundWindow(hwnd)
    except Exception:
        try:
            win32gui.SetWindowPos(
                hwnd,
                win32con.HWND_TOPMOST,
                0,
                0,
                0,
                0,
                win32con.SWP_NOMOVE | win32con.SWP_NOSIZE,
            )
            win32gui.SetWindowPos(
                hwnd,
                win32con.HWND_NOTOPMOST,
                0,
                0,
                0,
                0,
                win32con.SWP_NOMOVE | win32con.SWP_NOSIZE,
            )
        except Exception:
            pass


def restore_visible_without_foreground(hwnd):
    """
    Réaffiche une fenêtre si besoin sans activer ni voler le focus global.
    Utilisé pour le lancement AnkaBot : les clics passent par BM_CLICK / WM_COMMAND.
    SW_SHOWNOACTIVATE restaure aussi une fenêtre minimisée sans foreground.
    """
    try:
        if not hwnd or not win32gui.IsWindow(hwnd):
            return
        no_act = getattr(win32con, "SW_SHOWNOACTIVATE", 4)
        win32gui.ShowWindow(hwnd, no_act)
    except Exception:
        try:
            show_na = getattr(win32con, "SW_SHOWNA", 8)
            win32gui.ShowWindow(hwnd, show_na)
        except Exception:
            pass


def place_launch_window(hwnd, *, restore=False):
    """Place une fenêtre de l'instance sur l'écran choisi sans prendre le focus."""
    try:
        if not hwnd or not win32gui.IsWindow(hwnd):
            return False
        if restore:
            restore_visible_without_foreground(hwnd)
        elif win32gui.IsIconic(hwnd):
            return False
        monitor = get_monitor_by_screen_number(screen_to_use())
        x, y = monitor["left"], monitor["top"]
        if win32gui.GetWindowRect(hwnd)[:2] == (x, y):
            return True
        win32gui.SetWindowPos(
            int(hwnd),
            0,
            x,
            y,
            0,
            0,
            win32con.SWP_NOSIZE | win32con.SWP_NOACTIVATE | win32con.SWP_NOZORDER,
        )
        return True
    except Exception as e:
        app_log_warn(f"Placement de la fenêtre {hwnd} impossible : {e}")
        return False


def _fallback_primary_monitor():
    return {
        "left": 0,
        "top": 0,
        "width": win32api.GetSystemMetrics(0),
        "height": win32api.GetSystemMetrics(1),
        "right": win32api.GetSystemMetrics(0),
        "bottom": win32api.GetSystemMetrics(1),
    }


def get_monitors_sorted_left_to_right():
    """Liste des moniteurs triés de gauche à droite (index 0 = écran n°1)."""
    try:
        # EnumDisplayMonitors : [(hMonitor, hdcMonitor, (left, top, right, bottom)), ...]
        monitors_info = win32api.EnumDisplayMonitors()
        monitors = []
        for monitor_data in monitors_info:
            rect = monitor_data[2]
            monitors.append(
                {
                    "left": rect[0],
                    "top": rect[1],
                    "right": rect[2],
                    "bottom": rect[3],
                    "width": rect[2] - rect[0],
                    "height": rect[3] - rect[1],
                }
            )
        if monitors:
            monitors.sort(key=lambda m: (m["left"], m["top"]))
            return monitors
    except Exception as e:
        print(f"Erreur get_monitors_sorted_left_to_right: {e}")
    return [_fallback_primary_monitor()]


def get_monitor_by_screen_number(screen_num: int):
    """
    Retourne le moniteur pour le n° d'écran (1 = tout à gauche, 2 = suivant, …).
    Hors plage : clamp sur le moniteur le plus proche disponible.
    """
    monitors = get_monitors_sorted_left_to_right()
    try:
        n = int(screen_num)
    except Exception:
        n = 1
    if n < 1:
        n = 1
    idx = min(n - 1, len(monitors) - 1)
    return monitors[idx]


def get_leftmost_monitor():
    """Retourne les coordonnées et dimensions du moniteur le plus à gauche."""
    return get_monitor_by_screen_number(1)


def center_window_on_first_screen(hwnd):
    """Centre la fenêtre au milieu de l'écran le plus à gauche (pour garder l'écran principal libre)."""
    try:
        # Obtenir l'écran le plus à gauche
        monitor = get_leftmost_monitor()
        screen_left = monitor["left"]
        screen_top = monitor["top"]
        screen_width = monitor["width"]
        screen_height = monitor["height"]

        # Obtenir la taille de la fenêtre - appel unique
        rect = win32gui.GetWindowRect(hwnd)
        window_width = rect[2] - rect[0]
        window_height = rect[3] - rect[1]

        # Calculer la position pour centrer la fenêtre sur l'écran de gauche
        x = screen_left + (screen_width - window_width) // 2
        y = screen_top + (screen_height - window_height) // 2

        # Restaurer la fenêtre si elle est minimisée
        win32gui.ShowWindow(hwnd, win32con.SW_RESTORE)

        # Déplacer et mettre au premier plan en une seule opération
        win32gui.SetWindowPos(
            hwnd,
            win32con.HWND_TOP,
            x,
            y,
            0,
            0,
            win32con.SWP_NOSIZE | win32con.SWP_SHOWWINDOW,
        )

        # S'assurer que la fenêtre devient active (foreground)
        try:
            win32gui.SetForegroundWindow(hwnd)
        except Exception:
            # Si SetForegroundWindow échoue (restrictions Windows), on essaie avec TOPMOST
            try:
                win32gui.SetWindowPos(
                    hwnd,
                    win32con.HWND_TOPMOST,
                    x,
                    y,
                    0,
                    0,
                    win32con.SWP_NOSIZE | win32con.SWP_SHOWWINDOW,
                )
                win32gui.SetWindowPos(
                    hwnd,
                    win32con.HWND_NOTOPMOST,
                    x,
                    y,
                    0,
                    0,
                    win32con.SWP_NOSIZE | win32con.SWP_SHOWWINDOW,
                )
            except Exception:
                pass

        return True
    except Exception as e:
        print(f"Erreur lors du centrage de la fenêtre: {e}")
        return False


def ensure_button_visible(hwnd, rx, ry):
    """Vérifie rapidement que le bouton est visible. Retourne True si visible, False sinon."""
    try:
        # Un seul appel pour obtenir la géométrie de la fenêtre
        rect = win32gui.GetWindowRect(hwnd)
        window_left = rect[0]
        window_top = rect[1]
        window_width = rect[2] - rect[0]
        window_height = rect[3] - rect[1]

        # Calculer la position absolue du bouton
        button_x = window_left + int(window_width * rx)
        button_y = window_top + int(window_height * ry)

        # Obtenir la géométrie du premier écran - appel unique
        screen_width = win32api.GetSystemMetrics(0)
        screen_height = win32api.GetSystemMetrics(1)

        # Vérification simple : le bouton doit être dans les limites de l'écran
        # et la fenêtre doit être au moins partiellement visible
        is_visible = (
            0 <= button_x < screen_width
            and 0 <= button_y < screen_height
            and window_left < screen_width  # Au moins partiellement visible
            and window_top < screen_height
            and window_left + window_width > 0  # Au moins partiellement visible
            and window_top + window_height > 0
        )

        return is_visible
    except Exception:
        # En cas d'erreur, on considère que ce n'est pas visible pour forcer le centrage
        return False


# --- Flash du bouton de la fenêtre dans la barre des tâches (alerte rouge) ---
class FLASHWINFO(ctypes.Structure):
    _fields_ = [
        ("cbSize", wintypes.UINT),
        ("hwnd", wintypes.HWND),
        ("flags", wintypes.DWORD),
        ("uCount", wintypes.UINT),
        ("dwTimeout", wintypes.DWORD),
    ]


FLASHW_STOP = 0x00000000
FLASHW_CAPTION = 0x00000001
FLASHW_TRAY = 0x00000002
FLASHW_ALL = FLASHW_CAPTION | FLASHW_TRAY
FLASHW_TIMER = 0x00000004
FLASHW_TIMERNOFG = 0x0000000C


def flash_master_window(hwnd: int, count: int = 5):
    """
    Fait clignoter le bouton de la fenêtre dans la barre des tâches (Windows).
    Utilisé quand le voyant global passe au rouge et que la fenêtre n'est pas active.
    (Fenêtre de l'orchestrateur : SnowMaster ou AnkaMaster selon appVariant.)
    """
    try:
        if not hwnd or not win32gui.IsWindow(hwnd):
            return
        fi = FLASHWINFO()
        fi.cbSize = ctypes.sizeof(FLASHWINFO)
        fi.hwnd = int(hwnd)
        fi.flags = FLASHW_TRAY | FLASHW_TIMERNOFG
        fi.uCount = max(1, int(count))
        fi.dwTimeout = 0  # cadence par défaut
        _user32.FlashWindowEx(ctypes.byref(fi))
    except Exception as e:
        print(f"[FLASH] FlashWindowEx failed: {e}")


def get_main_hwnd(pid: int):
    result, max_area = None, 0

    def enum_handler(hwnd, _):
        nonlocal result, max_area
        try:
            if not win32gui.IsWindowVisible(hwnd):
                return
            _, wnd_pid = win32process.GetWindowThreadProcessId(hwnd)
            if wnd_pid != pid:
                return
            if win32gui.GetWindow(hwnd, win32con.GW_OWNER):
                return
            l, t, r, b = win32gui.GetWindowRect(hwnd)
            area = max(0, r - l) * max(0, b - t)
            if area > max_area:
                max_area = area
                result = hwnd
        except Exception:
            pass

    win32gui.EnumWindows(enum_handler, None)
    return result


def is_pid_alive(pid: Optional[int]) -> bool:
    try:
        return (
            bool(pid)
            and psutil.pid_exists(int(pid))
            and psutil.Process(int(pid)).is_running()
        )
    except Exception:
        return False


def is_hwnd_valid(hwnd: Optional[int]) -> bool:
    try:
        return (
            bool(hwnd)
            and win32gui.IsWindow(int(hwnd))
            and win32gui.IsWindowVisible(int(hwnd))
        )
    except Exception:
        return False


# ===================== SHARED STATE =======================
class InstanceState:
    def __init__(self, title: str):
        self.title: str = title
        self.pid: Optional[int] = None
        self.hwnd: Optional[int] = None
        # self.sub_map: Dict[str, float] = {}
        self.sub_map: Dict[str, Dict[str, float]] = {}
        self.last_heartbeat: float = 0.0
        self.last_reset: float = 0.0  # <-- NOUVEAU : date/heure du dernier lancement

        self.logs: Deque[str] = deque(maxlen=MAX_LOGS_PER_INSTANCE)
        self.stopped: bool = False
        self.awaiting_first_hb: bool = True
        self.controller_path: Optional[str] = None
        self.exe_path: Optional[str] = None
        self.images_dir: Optional[str] = None
        self.ratio: float = 0.5
        self.restored_recently: bool = False  # <--- nouveau flag
        self.manual_empty: bool = False
        self.reddot_resettable: bool = (
            True  # False après 1er reset auto reddot (cooldown 30 min)
        )
        self.hb_history: Deque = deque(maxlen=MAX_HEARTBEAT_HISTORY)
        self._hb_dedup_key: Optional[tuple] = None
        self._hb_dedup_ts: float = 0.0


class HeartbeatSubLine:
    """Une ligne d'historique = un sous-contrôleur dans un heartbeat, ou un marqueur reset."""

    __slots__ = (
        "batch_ts",
        "sub_id",
        "alias",
        "sub_ts",
        "label",
        "is_green",
        "line_text",
        "filter_key",
        "is_reset",
        "show_in_launch_tab",
    )

    def __init__(
        self,
        batch_ts: float,
        sub_id: str,
        alias: str,
        sub_ts: float,
        label: str,
        is_green: bool,
        line_text: str,
        *,
        is_reset: bool = False,
        show_in_launch_tab: bool = True,
    ):
        self.batch_ts = float(batch_ts)
        self.sub_id = sub_id
        self.alias = alias
        self.sub_ts = float(sub_ts)
        self.label = label
        self.is_green = bool(is_green)
        self.line_text = line_text
        self.filter_key = sub_id
        self.is_reset = bool(is_reset)
        self.show_in_launch_tab = bool(show_in_launch_tab)


def _hb_sub_is_green(sub_ts: float, ref_now: float) -> bool:
    age = (ref_now - sub_ts) if sub_ts else 1e9
    return age < float(HEARTBEAT_RED_S)


def _format_hb_sub_line(
    sub_ts: float, sub_id: str, alias: str, label: str, ref_now: float
) -> Tuple[str, bool]:
    is_green = _hb_sub_is_green(sub_ts, ref_now)
    try:
        hhmmss = (
            datetime.fromtimestamp(sub_ts).strftime("%H:%M:%S")
            if sub_ts
            else "--:--:--"
        )
    except Exception:
        hhmmss = "--:--:--"
    dot = "🟢" if is_green else "🔴"
    parts = [dot, f"[{sub_id}]", hhmmss]
    if alias and alias != sub_id:
        parts.append(alias)
    if label:
        parts.append(label)
    line = "  ".join(parts)
    return line, is_green


def _record_heartbeat_history(inst: InstanceState, data: dict, now_ts: float) -> None:
    """Append une ligne par sous-contrôleur (dédupliqué, sans I/O disque)."""
    if not hb_history_storage_enabled():
        return

    label = str(
        data.get("label") or data.get("status") or data.get("message") or ""
    ).strip()

    sub_rows: List[Tuple[str, str, float]] = []
    if "subcontrollers" in data:
        parsed = _parse_subcontrollers(data.get("subcontrollers"), now_ts)
        for sid, info in parsed.items():
            alias = (
                str(info.get("alias") or sid) if isinstance(info, dict) else str(sid)
            )
            try:
                sub_ts = (
                    float(info.get("ts"))
                    if isinstance(info, dict) and info.get("ts") is not None
                    else float(now_ts)
                )
            except Exception:
                sub_ts = float(now_ts)
            sub_rows.append((str(sid), alias, sub_ts))
    elif inst.sub_map:
        for sid, info in inst.sub_map.items():
            alias = (
                str(info.get("alias") or sid) if isinstance(info, dict) else str(sid)
            )
            try:
                sub_ts = (
                    float(info.get("ts"))
                    if isinstance(info, dict) and info.get("ts") is not None
                    else float(now_ts)
                )
            except Exception:
                sub_ts = float(now_ts)
            sub_rows.append((str(sid), alias, sub_ts))

    if not sub_rows:
        sub_rows = [("Master", "Master", float(now_ts))]

    dedup_key = tuple(
        sorted((sid, alias, round(sub_ts, 3), label) for sid, alias, sub_ts in sub_rows)
    )
    last_key = getattr(inst, "_hb_dedup_key", None)
    last_ts = float(getattr(inst, "_hb_dedup_ts", 0.0) or 0.0)
    if last_key == dedup_key and (now_ts - last_ts) < HEARTBEAT_HISTORY_DEDUP_S:
        return

    inst._hb_dedup_key = dedup_key
    inst._hb_dedup_ts = now_ts

    for sid, alias, sub_ts in sub_rows:
        line_text, is_green = _format_hb_sub_line(sub_ts, sid, alias, label, now_ts)
        inst.hb_history.append(
            HeartbeatSubLine(now_ts, sid, alias, sub_ts, label, is_green, line_text)
        )


def _record_instance_reset_history(title: str, now_ts: Optional[float] = None) -> None:
    """Ajoute un marqueur « Reset de l'instance » (onglet All uniquement)."""
    if not hb_history_storage_enabled():
        return
    now_ts = float(now_ts or time.time())
    try:
        hhmmss = datetime.fromtimestamp(now_ts).strftime("%H:%M:%S")
    except Exception:
        hhmmss = "--:--:--"
    line_text = f"Reset de l'instance  {hhmmss}"
    with _state_lock:
        inst = _instances.get(title)
        if not inst:
            return
        inst.hb_history.append(
            HeartbeatSubLine(
                now_ts,
                "",
                "",
                now_ts,
                "",
                False,
                line_text,
                is_reset=True,
                show_in_launch_tab=False,
            )
        )


_instances: Dict[str, InstanceState] = {}
_state_lock = threading.Lock()

# Cache process AnkaBot (rempli par le scan lourd périodique) — évite un process_iter au lancement
_ankabot_procs_cache_lock = threading.Lock()
_ankabot_procs_by_title: Dict[str, List[dict]] = {}  # title -> infos process
_ankabot_procs_cache_ts: float = 0.0


def set_ankabot_process_cache(processes_by_title: Dict[str, List[dict]]) -> None:
    """Remplace le cache (appelé depuis le scan lourd)."""
    global _ankabot_procs_by_title, _ankabot_procs_cache_ts
    with _ankabot_procs_cache_lock:
        _ankabot_procs_by_title = {
            str(t): [dict(p) for p in (procs or [])]
            for t, procs in (processes_by_title or {}).items()
            if t
        }
        _ankabot_procs_cache_ts = time.time()


def get_cached_processes_by_title(title: str) -> List[dict]:
    """Lit le cache pour un --title (filtre les PID encore vivants)."""
    if not title:
        return []
    title_norm = title.strip().lower()
    with _ankabot_procs_cache_lock:
        procs = []
        for t, lst in _ankabot_procs_by_title.items():
            if str(t).strip().lower() == title_norm:
                procs = list(lst)
                break
    alive = []
    for info in procs:
        try:
            pid = int(info.get("pid") or 0)
        except Exception:
            continue
        if pid and is_pid_alive(pid):
            alive.append(info)
    return alive


def cache_add_ankabot_process(title: str, pid, hwnd=None, controller=None) -> None:
    """Ajoute / met à jour un process dans le cache après un lancement OK."""
    if not title or not pid:
        return
    try:
        pid = int(pid)
    except Exception:
        return
    info = {
        "pid": pid,
        "hwnd": int(hwnd) if hwnd else None,
        "title": title,
        "controller": controller,
    }
    title_norm = title.strip().lower()
    with _ankabot_procs_cache_lock:
        key = None
        for t in _ankabot_procs_by_title.keys():
            if str(t).strip().lower() == title_norm:
                key = t
                break
        if key is None:
            key = title
            _ankabot_procs_by_title[key] = []
        lst = _ankabot_procs_by_title[key]
        replaced = False
        for i, old in enumerate(lst):
            try:
                if int(old.get("pid") or 0) == pid:
                    lst[i] = info
                    replaced = True
                    break
            except Exception:
                pass
        if not replaced:
            lst.append(info)


def cache_remove_ankabot_pids(pids) -> None:
    """Retire des PID du cache (après kill)."""
    try:
        want = {int(p) for p in (pids or []) if p}
    except Exception:
        return
    if not want:
        return
    with _ankabot_procs_cache_lock:
        for t in list(_ankabot_procs_by_title.keys()):
            lst = [
                info
                for info in _ankabot_procs_by_title.get(t, [])
                if int(info.get("pid") or 0) not in want
            ]
            if lst:
                _ankabot_procs_by_title[t] = lst
            else:
                _ankabot_procs_by_title.pop(t, None)


# ----------------- Shared revenue data (prices & holdings) -----------------
# Structure :
# _revenue_data = {
#     "servers": { "Imagiro": 8.25, ... },              # prix de réf. €/M (source primaire)
#     "price_sources": { "LesKamas": {...}, ... },      # prix €/M par site scrapé
#     "status_by_source": { "LesKamas": {...}, ... },  # statut stock par site
#     "holdings": { "TS": {"Imagiro": 50}, "M": {...} }
# }
_revenue_data = {
    "servers": {},  # prix €/M de référence (moyenne EUR des sites scrapés, pour totaux €)
    "price_sources": {},  # {site: {serveur: {eur, usdt, dhs}}}
    "status_by_source": {},  # {nom_site: {serveur: statut}}
    "price_currency": "eur",  # devise affichée dans la grille (eur|usdt|dhs)
    "price_display_mode": "unit",  # unit=prix/M, holdings=valeur des kamas
    "holdings": {"TS": {}, "M": {}},  # millions de kamas
}
_revenue_lock = threading.Lock()

# ---- Global mouse lock (HTTP orchestrated) ----
_mouse_lock = threading.Lock()
_mouse_lock_owner: Optional[str] = None
_mouse_lock_until: float = 0.0


def _now():
    return time.time()


def _lock_is_free() -> bool:
    global _mouse_lock_owner, _mouse_lock_until
    return (not _mouse_lock_owner) or (_now() > _mouse_lock_until)


def _lock_remaining() -> float:
    return max(0.0, _mouse_lock_until - _now())


class EventBus(QObject):
    instance_updated = Signal(str)
    instance_removed = Signal(str)
    new_instance = Signal(str)
    # signal pour notifier que les prix / holdings ont changé
    revenue_updated = Signal()
    prices_fetch_finished = Signal(
        bool, int, str
    )  # <--- AJOUT (success, count, error_message)
    reset_instance = Signal(str)
    goodbye_kill = Signal(str)  # NEW
    orphan_cleanup_finished = Signal(object)  # rapport dict du nettoyage orphelins


bus = EventBus()

# Prefs (global)
_prefs = load_prefs()


def get_panic_file_path() -> str:
    """Chemin du fichier panic.txt (settings.json → panic_file)."""
    p = (PANIC_FILE_PATH or "").strip()
    if p:
        return p
    try:
        return str((_prefs or {}).get("panic_file") or "").strip()
    except Exception:
        return ""


def is_panic_file_active() -> bool:
    """True si panic.txt existe et contient du texte (panic activée)."""
    path = get_panic_file_path()
    if not path:
        return False
    try:
        if not os.path.isfile(path):
            return False
        with open(path, "r", encoding="utf-8") as f:
            return bool(f.read().strip())
    except Exception:
        return False


# Icônes globales : chemins résolus à partir des prefs (fichiers sous SnowMaster/images/ ou chemins absolus).
# On ne crée PAS de QIcon ici pour éviter l'erreur "QPixmap: Must construct a QGuiApplication before a QPixmap".
DEFAULT_ICON_FILENAMES = {
    "play": "play.png",
    "focus": "show.png",
    "stop": "stop.png",
    "trash": "poubelle.png",
}
# Dictionnaire de chemins effectifs par clé d'icône (play/focus/stop/trash)
ICON_PATHS: Dict[str, str] = {}


def _init_icons_from_prefs():
    """
    Initialise ICON_PATHS à partir des prefs + fallbacks (SnowMaster/images/).
    Ne construit aucun QIcon (pour rester safe avant la création du QApplication).
    """
    icons_cfg = _prefs.setdefault("icons", {})
    changed = False

    for key, default_name in DEFAULT_ICON_FILENAMES.items():
        raw = icons_cfg.get(key) or default_name
        if not raw:
            raw = default_name
            icons_cfg[key] = default_name
            changed = True
        if os.path.isabs(raw):
            path = os.path.normpath(raw)
        else:
            path = os.path.normpath(os.path.join(IMAGES_DIR, raw))
        ICON_PATHS[key] = path
        if not icons_cfg.get(key):
            icons_cfg[key] = default_name
            changed = True

    if changed:
        try:
            save_prefs(_prefs)
        except Exception:
            pass


def get_icon(name: str) -> QIcon:
    """
    Construit un QIcon à la demande à partir des chemins configurés.
    Retourne un QIcon vide si le fichier est introuvable.
    """
    path = ICON_PATHS.get(name)
    if not path and name in DEFAULT_ICON_FILENAMES:
        path = os.path.join(IMAGES_DIR, DEFAULT_ICON_FILENAMES[name])
    if not path:
        return QIcon()
    try:
        if os.path.exists(path):
            return QIcon(path)
    except Exception:
        return QIcon()
    return QIcon()


def get_reset_action_icon(size: int = 16) -> QIcon:
    """Icône menu Reset = logo kill (stop) puis logo lancer (play), côte à côte."""
    try:
        stop = get_icon("stop")
        play = get_icon("play")
    except Exception:
        return QIcon()
    if (stop is None or stop.isNull()) and (play is None or play.isNull()):
        return QIcon()
    gap = max(2, size // 8)
    w = size * 2 + gap
    h = size
    pm = QPixmap(w, h)
    pm.fill(Qt.transparent)
    painter = QPainter(pm)
    try:
        painter.setRenderHint(QPainter.SmoothPixmapTransform, True)
        if stop is not None and not stop.isNull():
            painter.drawPixmap(0, 0, stop.pixmap(size, size))
        if play is not None and not play.isNull():
            painter.drawPixmap(size + gap, 0, play.pixmap(size, size))
    finally:
        painter.end()
    return QIcon(pm)


_init_icons_from_prefs()


# ====================== APP VARIANT (branding + heuristiques) ======================
# appVariant = le CLIENT orchestré (logiciel dont on lance des instances) :
#   - "snowbot"  → cette app s'appelle SnowMaster, client = SnowBot
#   - "ankabot"  → cette app s'appelle AnkaMaster, client = AnkaBot
# Ne pas confondre : le "master" (SnowMaster/AnkaMaster) est cette GUI ; le "bot" (SnowBot/AnkaBot) est l'exe des instances.
def _normalize_app_variant(v) -> str:
    s = str(v or "").strip().lower()
    if s in ("ankabot", "ankamaster", "anka", "am"):
        return "ankabot"
    if s in ("snowbot", "snow", "sb"):
        return "snowbot"
    return "snowbot"


APP_VARIANT = _normalize_app_variant((_prefs or {}).get("appVariant"))
if APP_VARIANT == "ankabot":
    APP_DISPLAY_NAME = "AnkaMaster"  # nom de cette application (orchestrateur)
    APP_EXE_NAME = "AnkaBot"  # nom de l'exe des instances
    APP_ALERT_TAG = "ANKAMASTER"
else:
    APP_DISPLAY_NAME = "SnowMaster"  # nom de cette application (orchestrateur)
    APP_EXE_NAME = "SnowBot"  # nom de l'exe des instances
    APP_ALERT_TAG = "SNOWMASTER"


def format_exe_dir_label(exe_path: Optional[str] = None) -> str:
    """Nom du dossier contenant l'exe (ex. ankabotpc2/ankabot.exe → ankabotpc2)."""
    path = (exe_path or "").strip() or (EXE or "").strip()
    if not path:
        return "-"
    try:
        folder = os.path.basename(
            os.path.normpath(os.path.dirname(os.path.abspath(path)))
        )
        return folder or "-"
    except Exception:
        return "-"


def format_instance_window_title(title: str, exe_path: Optional[str] = None) -> str:
    """Titre fenêtre du client : '{title} - {dossierExe}' (fallback APP_EXE_NAME)."""
    t = (title or "").strip()
    folder = format_exe_dir_label(exe_path)
    if not folder or folder == "-":
        folder = APP_EXE_NAME or "SnowBot"
    return f"{t} - {folder}" if t else folder


def _resolve_instance_exe_path(title: str) -> Optional[str]:
    """Exe effectif d'une instance (exe_path instance, sinon EXE settings)."""
    try:
        with _state_lock:
            inst = _instances.get(title) if title else None
            if inst:
                p = (getattr(inst, "exe_path", None) or "").strip()
                if p:
                    return p
    except Exception:
        pass
    return (EXE or "").strip() or None


# Identifiant de build : généré automatiquement en CI dans version.txt (PyInstaller --add-data).
# Format typique : « run_id GitHub » + « SHA du commit » — pas d'édition manuelle.
def _load_embedded_build_id(fallback: str = "dev-local") -> str:
    roots = []
    if getattr(sys, "frozen", False):
        meipass = getattr(sys, "_MEIPASS", None)
        if meipass:
            roots.append(meipass)
        roots.append(os.path.dirname(sys.executable))
    else:
        roots.append(os.path.dirname(os.path.abspath(__file__)))
    for root in roots:
        for fname in ("version.txt", "build_id.txt"):
            p = os.path.join(root, fname)
            if os.path.isfile(p):
                try:
                    with open(p, encoding="utf-8") as f:
                        line = (f.readline() or "").strip()
                    if line:
                        return line
                except Exception:
                    pass
    return fallback


def _derive_local_build_id_from_git() -> str:
    """Fallback local: utilise le commit git courant quand version.txt est absent/invalide."""
    try:
        base = os.path.dirname(os.path.abspath(__file__))
        out = subprocess.check_output(
            ["git", "rev-parse", "--short=12", "HEAD"],
            cwd=base,
            stderr=subprocess.DEVNULL,
            text=True,
        )
        sha = (out or "").strip()
        if sha:
            return f"dev-{sha}"
    except Exception:
        pass
    return "dev-local"


APP_BUILD_ID = _load_embedded_build_id("dev-local")
if APP_BUILD_ID in ("", "dev-local") and not getattr(sys, "frozen", False):
    APP_BUILD_ID = _derive_local_build_id_from_git()
# Compat affichage / User-Agent (même valeur que le build CI).
APP_VERSION = APP_BUILD_ID

# Mises à jour : UPDATE_GITHUB_REPO = « owner/repo ».
UPDATE_GITHUB_REPO = "IsmailZegour/SnowMaster"  # ex. "MonCompte/SnowMaster"

# Si non vide : URL complète du manifest JSON (après la variable d'environnement BOTMASTER_UPDATE_MANIFEST_URL).
UPDATE_MANIFEST_URL = ""

# Nom de l'exécutable de mise à jour, attendu à côté de l'exe principal.
UPDATER_EXE_NAME = "SnowMasterUpdater.exe"


def _effective_update_manifest_url() -> str:
    env_m = (os.environ.get("BOTMASTER_UPDATE_MANIFEST_URL") or "").strip()
    if env_m:
        return env_m
    if (UPDATE_MANIFEST_URL or "").strip():
        return UPDATE_MANIFEST_URL.strip()
    repo = (UPDATE_GITHUB_REPO or "").strip().strip("/")
    if repo:
        return (
            f"https://github.com/{repo}/releases/latest/download/update-manifest.json"
        )
    return ""


def _sync_local_version_txt() -> None:
    """Écrit version.txt localement pour que l'updater puisse lire la version installée."""
    try:
        if getattr(sys, "frozen", False):
            base_dir = os.path.dirname(sys.executable)
        else:
            base_dir = os.path.dirname(os.path.abspath(__file__))
        p = os.path.join(base_dir, "version.txt")
        with open(p, "w", encoding="utf-8") as f:
            f.write((APP_BUILD_ID or "dev-local").strip() + "\n")
    except Exception:
        pass


# ----- GitHub releases (manifest + exe) : public ou privé (token) -----
_UA_GH = "SnowMaster-UpdateCheck/1.0"
_RE_GH_LATEST = re.compile(
    r"^https://github\.com/([^/]+)/([^/]+)/releases/latest/download/([^/?#]+)$",
    re.I,
)


def _repo_from_gh_latest_url(url: str) -> str:
    m = _RE_GH_LATEST.match((url or "").strip())
    return f"{m.group(1)}/{m.group(2)}" if m else ""


def _gh_headers_api() -> dict:
    return {
        "User-Agent": _UA_GH,
        "Accept": "application/vnd.github+json",
        "X-GitHub-Api-Version": "2022-11-28",
    }


def _gh_headers_asset() -> dict:
    return {"User-Agent": _UA_GH}


def _gh_api_latest_release(owner: str, repo: str) -> dict:
    req = urllib.request.Request(
        f"https://api.github.com/repos/{owner}/{repo}/releases/latest",
        headers=_gh_headers_api(),
    )
    with urllib.request.urlopen(req, timeout=22.0) as resp:
        return json.loads(resp.read().decode("utf-8-sig", errors="replace"))


def _gh_find_asset_url(release: dict, filename: str) -> str:
    for a in release.get("assets") or []:
        if (a.get("name") or "") == filename:
            u = (a.get("browser_download_url") or "").strip()
            if u:
                return u
    raise FileNotFoundError(f"Asset {filename!r} introuvable dans la release.")


def _gh_http_json(url: str) -> dict:
    req = urllib.request.Request(url, headers=_gh_headers_asset())
    with urllib.request.urlopen(req, timeout=22.0) as resp:
        return json.loads(resp.read().decode("utf-8-sig", errors="replace"))


def fetch_update_manifest_dict(
    manifest_url: str, github_repo_fallback: str = ""
) -> dict:
    """Manifest update-manifest.json (URL directe, puis repli API GitHub si 404)."""
    repo = (github_repo_fallback or "").strip().strip("/") or _repo_from_gh_latest_url(
        manifest_url or ""
    )
    req = urllib.request.Request(
        (manifest_url or "").strip(), headers={"User-Agent": _UA_GH}
    )
    try:
        with urllib.request.urlopen(req, timeout=18.0) as resp:
            return json.loads(resp.read().decode("utf-8-sig", errors="replace"))
    except urllib.error.HTTPError as e:
        if e.code not in (404, 403):
            raise
    if "/" not in repo:
        raise RuntimeError("Manifest introuvable : vérifie UPDATE_GITHUB_REPO.")
    o, _, r = repo.partition("/")
    try:
        rel = _gh_api_latest_release(o, r)
    except urllib.error.HTTPError as e:
        if e.code == 404:
            raise RuntimeError(
                f"GitHub : aucune release « latest » sur {o}/{r} (404). "
                "Lance le workflow « Build SnowMaster » sur GitHub."
            ) from e
        raise
    return _gh_http_json(_gh_find_asset_url(rel, "update-manifest.json"))


def resolve_latest_release_asset_url(
    asset_url: str, github_repo_fallback: str, asset_filename: str
) -> str:
    """URL finale pour l'asset de release (HEAD, puis repli API si besoin)."""
    repo = (github_repo_fallback or "").strip().strip("/") or _repo_from_gh_latest_url(
        asset_url or ""
    )
    url = (asset_url or "").strip()
    if not url or "github.com" not in url.lower() or "/releases/" not in url.lower():
        return url
    try:
        rq = urllib.request.Request(url, method="HEAD", headers={"User-Agent": _UA_GH})
        with urllib.request.urlopen(rq, timeout=15.0) as resp:
            if resp.status < 400:
                return url
    except Exception:
        pass
    if "/" not in repo:
        return url
    o, _, r = repo.partition("/")
    rel = _gh_api_latest_release(o, r)
    return _gh_find_asset_url(rel, asset_filename)


# Discord / webhooks
DISCORD_ALERT_SEARCH_TOKEN = f"ALERTE {APP_ALERT_TAG}"
DISCORD_ALERT_SYSTEM_FOOTER = f"{APP_DISPLAY_NAME} Alert System"
DISCORD_WEBHOOK_USER_AGENT = f"{APP_DISPLAY_NAME}/1.0 (Discord Webhook)"

# Détection du processus de notre GUI (orchestrateur), pour ne pas le confondre avec les instances.
# Tokens = noms possibles de l'app (SnowMaster / AnkaMaster), pas les clients (SnowBot / AnkaBot).
MASTER_GUI_NAME_TOKENS = tuple(
    {
        "snowmaster",
        "ankamaster",
        APP_DISPLAY_NAME.lower(),
    }
)


def _get_configured_client_basename() -> Optional[str]:
    """Nom d'exe (basename) du client à détecter/restaurer, basé sur la pref `exe`."""
    try:
        exe = str(EXE or "").strip()
        if exe:
            return os.path.basename(exe).lower()
    except Exception:
        pass
    return None


# ====================== FLASK SERVER ======================
flask_app = Flask(__name__)


def _read_payload():
    data = request.get_json(silent=True)
    if data:
        return data
    if request.form:
        return request.form.to_dict()
    raw = request.get_data(as_text=True) or ""
    raw = raw.strip()
    if raw.startswith("{") and raw.endswith("}"):
        try:
            return json.loads(raw)
        except Exception:
            pass
    if "&" in raw or "=" in raw:
        parsed = {}
        for part in raw.split("&"):
            if "=" in part:
                k, v = part.split("=", 1)
                parsed[k] = v
        if parsed:
            return parsed
    return {}


def _extract_title(data: dict) -> Optional[str]:
    val = data.get("title")
    return str(val) if val else None


def _parse_subcontrollers(data, now_ts) -> Dict[str, Dict[str, float]]:
    """
    Retourne un mapping id -> {"alias": str, "ts": float}
    Robustifie la détection : si la valeur dict contient une clé 'id'/'sid'/'uuid'
    on l'utilise comme identifiant stable. Sinon on tombe back sur la clé parent.
    Supporte dict/list/anciennes formes.
    """
    sub_map: Dict[str, Dict[str, float]] = {}
    try:
        if data is None:
            return sub_map

        def extract_id_and_alias_from_pair(parent_key, value, fallback_ts):
            # renvoie (sid, alias, tsf)
            sid = None
            alias = None
            tsf = float(fallback_ts)
            try:
                if isinstance(value, dict):
                    # check for explicit id field in the payload
                    for cand in ("id", "sid", "uuid", "key"):
                        if cand in value and value.get(cand) is not None:
                            sid = str(value.get(cand))
                            break
                    # alias fields
                    alias = (
                        value.get("alias")
                        or value.get("name")
                        or value.get("title")
                        or None
                    )
                    # timestamp fields
                    ts = (
                        value.get("ts")
                        or value.get("last")
                        or value.get("t")
                        or value.get("timestamp")
                    )
                    try:
                        if ts is not None:
                            tsf = float(ts)
                    except Exception:
                        tsf = float(fallback_ts)
                else:
                    # scalar -> no inner id/alias
                    alias = None
                # if no explicit sid found, use parent key (stringified)
                if not sid:
                    sid = str(parent_key)
                # fallback alias to sid if missing
                if not alias:
                    alias = sid
            except Exception:
                sid = str(parent_key)
                alias = sid
                tsf = float(fallback_ts)
            return sid, str(alias), tsf

        # dict case
        if isinstance(data, dict):
            for k, v in data.items():
                try:
                    sid, alias, tsf = extract_id_and_alias_from_pair(k, v, now_ts)
                    # if v is just a number/string timestamp, try to use it
                    if isinstance(v, (int, float)):
                        tsf = float(v)
                        alias = alias or str(k)
                    elif isinstance(v, str):
                        try:
                            tsf = float(v)
                        except Exception:
                            tsf = float(now_ts)
                    sub_map[str(sid)] = {"alias": str(alias), "ts": float(tsf)}
                except Exception:
                    continue

        # list case
        elif isinstance(data, list):
            for item in data:
                try:
                    if isinstance(item, str):
                        sid = str(item)
                        sub_map[sid] = {"alias": sid, "ts": float(now_ts)}
                    elif isinstance(item, dict):
                        # prefer explicit id inside the dict
                        sid = item.get("id") or item.get("sid") or item.get("uuid")
                        if not sid:
                            # try to detect a single top-level key if the dict is like {"<id>": {...}}
                            keys = [kk for kk in item.keys() if isinstance(kk, str)]
                            if len(keys) == 1 and isinstance(
                                item[keys[0]], (dict, str, int, float)
                            ):
                                # pattern: [{"subid": {...}}]
                                inner = item[keys[0]]
                                # if inner is dict, reuse parsing
                                if isinstance(inner, dict):
                                    s2, a2, t2 = extract_id_and_alias_from_pair(
                                        keys[0], inner, now_ts
                                    )
                                    sub_map[str(s2)] = {
                                        "alias": str(a2),
                                        "ts": float(t2),
                                    }
                                    continue
                                else:
                                    sub_map[str(keys[0])] = {
                                        "alias": str(keys[0]),
                                        "ts": float(now_ts),
                                    }
                                    continue
                        # normal dict with potential fields
                        alias = (
                            item.get("alias")
                            or item.get("name")
                            or item.get("title")
                            or None
                        )
                        ts = (
                            item.get("ts")
                            or item.get("last")
                            or item.get("t")
                            or item.get("timestamp")
                        )
                        try:
                            tsf = float(ts) if ts is not None else float(now_ts)
                        except Exception:
                            tsf = float(now_ts)
                        sid_key = (
                            str(sid)
                            if sid is not None
                            else (alias or str(tsf) or str(now_ts))
                        )
                        if not alias:
                            alias = sid_key
                        sub_map[str(sid_key)] = {"alias": str(alias), "ts": float(tsf)}
                    else:
                        continue
                except Exception:
                    continue

    except Exception:
        pass
    return sub_map


@flask_app.route("/reset_instance", methods=["POST"])
def api_reset_instance():
    """
    Body attendu: {"title": "Nom exact de l'instance"}
    → émet bus.reset_instance(title) qui fera kill + relaunch côté GUI.
    """
    data = _read_payload()
    title = (data.get("title") or data.get("name") or "").strip()
    if not title:
        write_app_log("[RESET] /reset_instance reçu sans title — ignoré")
        return jsonify({"err": "missing title"}), 400

    write_app_log(f"[RESET] /reset_instance reçu pour '{title}'")
    try:
        bus.reset_instance.emit(title)
    except Exception as e:
        write_app_log(f"[RESET] Échec emit bus pour '{title}': {e}")
        return jsonify({"err": f"emit failed: {e}"}), 500

    return jsonify({"ok": True})


@flask_app.route("/register", methods=["POST"])
def api_register():
    data = _read_payload()
    title = _extract_title(data)
    if not title:
        return jsonify({"err": "missing title"}), 400
    with _state_lock:
        inst = _instances.get(title) or InstanceState(title)
        inst.title = title
        inst.awaiting_first_hb = True
        inst.stopped = False
        if "pid" in data:
            try:
                inst.pid = int(data["pid"])
            except:
                pass
        if "hwnd" in data:
            try:
                inst.hwnd = int(data["hwnd"])
            except:
                pass
        if data.get("controller"):
            inst.controller_path = str(data["controller"])
        if data.get("exe"):
            inst.exe_path = str(data["exe"])
        if data.get("images"):
            inst.images_dir = str(data["images"])
        if "ratio" in data:
            try:
                inst.ratio = float(data["ratio"])
            except:
                pass
        if "subcontrollers" in data:
            inst.sub_map = _parse_subcontrollers(data["subcontrollers"], time.time())
        if data.get("touch", True):
            now_ts = time.time()
            inst.last_heartbeat = now_ts
            inst.last_reset = now_ts  # <-- NOUVEAU : marquer le lancement
        inst.restored_recently = False  # si un register arrive, on lève le flag
        _instances[title] = inst
    bus.new_instance.emit(title)
    bus.instance_updated.emit(title)
    return jsonify({"ok": True})


@flask_app.route("/heartbeat", methods=["POST"])
def api_heartbeat():
    data = _read_payload()
    title = _extract_title(data)
    if not title:
        return jsonify({"err": "missing title"}), 400
    now_ts = time.time()
    with _state_lock:
        inst = _instances.get(title) or InstanceState(title)
        inst.title = title
        inst.stopped = False

        # update pid/hwnd if fournis
        if "pid" in data:
            try:
                inst.pid = int(data["pid"])
            except:
                pass
        if "hwnd" in data:
            try:
                inst.hwnd = int(data["hwnd"])
            except:
                pass

        # subcontrollers
        if "subcontrollers" in data:
            parsed = _parse_subcontrollers(data["subcontrollers"], now_ts)
            for k, v in parsed.items():
                inst.sub_map[k] = v

        # autres métadonnées
        if data.get("controller"):
            inst.controller_path = str(data["controller"])
        if data.get("exe"):
            inst.exe_path = str(data["exe"])
        if data.get("images"):
            inst.images_dir = str(data["images"])
        if "ratio" in data:
            try:
                inst.ratio = float(data["ratio"])
            except:
                pass

        # **Heartbeat effectif : mettre à jour last_heartbeat et lever flags de restauration**
        inst.last_heartbeat = now_ts
        inst.awaiting_first_hb = False
        # si c'était marqué restauré, on le retire pour repasser au vert
        if getattr(inst, "restored_recently", False):
            inst.restored_recently = False

        _record_heartbeat_history(inst, data, now_ts)

        # sauvegarde dans le state global
        _instances[title] = inst

    # s'assure que l'UI voit bien l'instance (créée si manquante) et met à jour
    try:
        bus.new_instance.emit(title)
    except Exception:
        pass
    try:
        bus.instance_updated.emit(title)
    except Exception:
        pass

    return jsonify({"ok": True})


@flask_app.route("/log", methods=["POST"])
def api_log():
    data = _read_payload()
    title = _extract_title(data)
    msg = data.get("message")
    level = data.get("level", "INFO")
    if not title or msg is None:
        return jsonify({"err": "missing fields"}), 400
    with _state_lock:
        inst = _instances.get(title) or InstanceState(title)
        inst.logs.append(f"{datetime.now().strftime('%H:%M:%S')} [{level}] {msg}")
        inst.last_heartbeat = time.time()
        inst.stopped = False
        _instances[title] = inst
    bus.instance_updated.emit(title)
    return jsonify({"ok": True})


@flask_app.route("/goodbye", methods=["POST"])
def api_goodbye():
    data = _read_payload()
    title = _extract_title(data)
    if not title:
        return jsonify({"err": "missing title"}), 400
    with _state_lock:
        inst = _instances.get(title)
        if inst:
            inst.stopped = True
            # NEW: purge aussi côté serveur pour éviter toute persistance
            try:
                inst.sub_map.clear()
            except Exception:
                inst.sub_map = {}
    bus.instance_updated.emit(title)
    return jsonify({"ok": True})


@flask_app.route("/goodbye_kill", methods=["POST"])
def api_goodbye_kill():
    """
    Appelée par une instance AnkaBot qui veut se fermer ET être kill par AnkaMaster.
    Body attendu: {"title": "Nom exact de l'instance"}
    """
    data = _read_payload()
    title = _extract_title(data)
    if not title:
        return jsonify({"err": "missing title"}), 400

    try:
        bus.goodbye_kill.emit(title)
    except Exception as e:
        return jsonify({"err": f"emit failed: {e}"}), 500

    return jsonify({"ok": True})


@flask_app.route("/bank_update", methods=["POST"])
def api_bank_update():
    """
    Attendu JSON/form :
      { "alias": "B TS Orukam", "kamas": 152 }   # kamas en millions (int), ou "kamas": "152"
    On parse l'alias pour extraire le type (TS / M) et le serveur,
    on met à jour _revenue_data['holdings'][kind][server] = kamas
    puis on émet bus.revenue_updated.
    """
    data = _read_payload()
    alias = (
        data.get("alias") or data.get("name") or data.get("aliasName") or ""
    ).strip()
    kamas_raw = (
        data.get("kamas")
        if "kamas" in data
        else data.get("value") or data.get("amount")
    )

    if not alias or kamas_raw is None:
        return jsonify({"err": "missing alias or kamas"}), 400

    # parse kamas -> int (millions)
    try:
        kamas_val = int(float(kamas_raw))
    except Exception:
        return jsonify({"err": "invalid kamas value"}), 400

    # parse alias: exemple "B TS Orukam" / "B M Orukam" / "TS Orukam" / "M Orukam"
    parts = [p.strip() for p in alias.split() if p.strip()]
    kind = None

    # détecter TS / M / (anciens) METIER/MÉTIER/METI
    for p in parts:
        up = p.upper()
        if up == "TS":
            kind = "TS"
        elif up in ("M", "METIER", "MÉTIER", "METI"):
            kind = "M"

    # tokens restants susceptibles d'être le serveur
    cands = [
        p
        for p in parts
        if p.upper() not in ("TS", "M", "METIER", "MÉTIER", "METI", "B", "BANK")
    ]
    if not cands:
        return jsonify({"err": "cannot detect server from alias"}), 400
    server = " ".join(cands)

    # recharge les holdings existants depuis le disque pour merger en temps réel
    _load_holdings_from_disk()

    # normalisation serveur (match keys existantes si possible)
    with _revenue_lock:
        servers_map = _revenue_data.setdefault("servers", {})
        found = None
        for s in servers_map.keys():
            if s.strip().lower() == server.strip().lower():
                found = s
                break
        server_key = found or server

        holds = _revenue_data.setdefault("holdings", {"TS": {}, "M": {}})
        if kind is None:
            kind = "TS"
        holds.setdefault(kind, {})
        holds[kind][server_key] = kamas_val

    # persist (HORS lock)
    try:
        _persist_holdings_to_disk()
    except Exception:
        pass

    # notify UI
    try:
        bus.revenue_updated.emit()
    except Exception:
        pass

    snapshot = _holdings_snapshot()
    return jsonify(
        {"ok": True, "server": server_key, "kind": kind, "kamas": kamas_val, **snapshot}
    )


@flask_app.route("/holdings/save", methods=["POST"])
def api_holdings_save():
    data = _read_payload()
    holdings_payload = data.get("holdings")

    if holdings_payload is None:
        # fallback simple: kind/server/value
        kind = data.get("kind") or data.get("type")
        server = data.get("server") or data.get("srv")
        value = (
            data.get("value")
            if "value" in data
            else data.get("kamas") or data.get("amount")
        )
        if kind and server and value is not None:
            holdings_payload = {str(kind): {str(server): value}}

    if not isinstance(holdings_payload, dict):
        return jsonify({"err": "missing holdings payload"}), 400

    last_ts = (
        data.get("last_player_update_ts")
        or data.get("ts")
        or data.get("timestamp")
        or data.get("updated_at")
    )

    changed = _apply_holdings_payload(holdings_payload, last_ts)
    snapshot = _holdings_snapshot()
    return jsonify({"ok": True, "changed": changed, **snapshot})


@flask_app.route("/holdings/load", methods=["GET", "POST"])
def api_holdings_load():
    updated = _load_holdings_from_disk()
    if updated:
        try:
            bus.revenue_updated.emit()
        except Exception:
            pass

    snapshot = _holdings_snapshot()
    return jsonify({"ok": True, **snapshot})


# mouse lock endpoints
@flask_app.route("/mouse_lock/acquire", methods=["POST"])
def api_mouse_lock_acquire():
    global _mouse_lock_owner, _mouse_lock_until
    data = _read_payload()
    owner = str(data.get("owner") or "").strip()
    ttl = float(data.get("ttl") or 90.0)
    if not owner:
        return jsonify({"ok": False, "err": "missing owner"}), 400
    with _mouse_lock:
        if _lock_is_free():
            _mouse_lock_owner = owner
            _mouse_lock_until = _now() + max(1.0, ttl)
            return jsonify({"ok": True, "until": _mouse_lock_until})
        else:
            return (
                jsonify(
                    {
                        "ok": False,
                        "owner": _mouse_lock_owner,
                        "remaining": _lock_remaining(),
                    }
                ),
                200,
            )


@flask_app.route("/mouse_lock/release", methods=["POST"])
def api_mouse_lock_release():
    global _mouse_lock_owner, _mouse_lock_until
    data = _read_payload()
    owner = str(data.get("owner") or "").strip()
    with _mouse_lock:
        if _lock_is_free() or (owner and owner == _mouse_lock_owner):
            _mouse_lock_owner = None
            _mouse_lock_until = 0.0
            return jsonify({"ok": True})
        return (
            jsonify(
                {
                    "ok": False,
                    "owner": _mouse_lock_owner,
                    "remaining": _lock_remaining(),
                }
            ),
            200,
        )


_number_re = re.compile(r"[-+]?\d+[.,]?\d*")


def _parse_number_to_float(s: str) -> float:
    """Extrait un nombre d'une chaîne et convertit en float (gère la virgule)."""
    if not s:
        return 0.0
    m = _number_re.search(s.replace("\xa0", " "))
    if not m:
        return 0.0
    raw = m.group(0).replace(" ", "").replace(",", ".")
    try:
        return float(raw)
    except Exception:
        return 0.0


def _normalize_server(s: str) -> str:
    # trim + collapse spaces
    return re.sub(r"\s+", " ", (s or "").strip())


PRICE_CURRENCIES = ("eur", "usdt", "dhs")
PRICE_CURRENCY_SUFFIX = {"eur": "€", "usdt": "USDT", "dhs": "DHS"}
PRICE_CURRENCY_UI_LABELS = {
    "eur": "Euros (€)",
    "usdt": "Crypto (USDT)",
    "dhs": "Dirhams (DHS)",
}
DEFAULT_PRICE_CURRENCY = "eur"
PRICE_DISPLAY_UNIT = "unit"
PRICE_DISPLAY_HOLDINGS = "holdings"
DEFAULT_PRICE_DISPLAY_MODE = PRICE_DISPLAY_UNIT


def _empty_price_triple() -> Dict[str, float]:
    return {"eur": 0.0, "usdt": 0.0, "dhs": 0.0}


def _normalize_price_entry(val) -> Dict[str, float]:
    """Accepte un float legacy (€) ou un dict {eur, usdt, dhs}."""
    if isinstance(val, dict):
        return {
            "eur": float(val.get("eur", 0) or 0),
            "usdt": float(val.get("usdt", 0) or 0),
            "dhs": float(val.get("dhs", 0) or 0),
        }
    try:
        eur = float(val)
    except (TypeError, ValueError):
        eur = 0.0
    return {"eur": eur, "usdt": 0.0, "dhs": 0.0}


def _format_price_amount(amount: float, currency: str) -> str:
    suffix = PRICE_CURRENCY_SUFFIX.get(currency, "€")
    return f"{float(amount):.3f} {suffix}"


def _price_from_cell(text: str, currency: str) -> float:
    if not (text or "").strip():
        return 0.0
    low = text.lower()
    val = _parse_number_to_float(text)
    if val <= 0:
        return 0.0
    if currency == "eur":
        if any(x in low for x in ("usdt", "usdc", "usd/m", " dhs", "dhs/", "cny")):
            return 0.0
        return val
    if currency == "usdt":
        if any(x in low for x in ("usdt", "usdc", "usd")):
            return val
        return 0.0
    if currency == "dhs":
        if "dhs" in low or "dh/" in low:
            return val
        if (
            "€" not in low
            and "usdt" not in low
            and "usd" not in low
            and "cny" not in low
        ):
            return val
    return 0.0


def _resolve_price_columns(col_names: List[str]) -> Dict[str, int | None]:
    """Repère les colonnes EUR (PayPal/Skrill/SEPA), USDT et Maroc (DHS)."""
    idx: Dict[str, int | None] = {"eur": None, "usdt": None, "dhs": None}
    for i, name in enumerate(col_names):
        n = (name or "").lower().replace("\xa0", " ")
        if "serveur" in n or n.strip() in ("server", "servers"):
            continue
        if idx["dhs"] is None and ("maroc" in n or "dhs" in n or "virement maroc" in n):
            idx["dhs"] = i
            continue
        if idx["usdt"] is None and (
            "usdt" in n or "usdc" in n or ("binance" in n and "pay" in n)
        ):
            idx["usdt"] = i
            continue
        if idx["eur"] is None:
            if "paypal" in n and ("skrill" in n or "sepa" in n):
                idx["eur"] = i
                continue
            if (
                "paypal" in n
                and "skrill" not in n
                and "bitcoin" not in n
                and "usdt" not in n
            ):
                idx["eur"] = i
                continue
    if idx["eur"] is None:
        for i, name in enumerate(col_names):
            n = (name or "").lower()
            if any(
                x in n
                for x in ("bitcoin", "usdt", "usdc", "maroc", "alipay", "cny", "stock")
            ):
                continue
            if "paypal" in n or "skrill" in n or "sepa" in n:
                idx["eur"] = i
                break
    return idx


def _extract_prices_from_row(
    texts: List[str], col_idx: Dict[str, int | None]
) -> Dict[str, float]:
    prices = _empty_price_triple()
    for cur in PRICE_CURRENCIES:
        ci = col_idx.get(cur)
        if ci is not None and ci < len(texts):
            prices[cur] = _price_from_cell(texts[ci], cur)
    return prices


def _has_any_price(prices: Dict[str, float]) -> bool:
    return any(float(prices.get(c, 0) or 0) > 0 for c in PRICE_CURRENCIES)


def _eur_flat_from_source_map(source_map: Dict[str, object]) -> Dict[str, float]:
    return {
        srv: _normalize_price_entry(val)["eur"]
        for srv, val in (source_map or {}).items()
    }


def _average_eur_prices_from_sources(
    price_sources: Dict[str, Dict[str, object]],
) -> Dict[str, float]:
    """
    Moyenne des prix EUR/M par serveur sur toutes les sources scrapées
    (uniquement les sites avec une valeur EUR > 0 pour ce serveur).
    """
    if not price_sources:
        return {}
    all_servers: set = set()
    for site_map in price_sources.values():
        all_servers.update((site_map or {}).keys())
    out: Dict[str, float] = {}
    for srv in iter_servers_in_display_order(all_servers):
        vals = []
        for site_map in price_sources.values():
            eur = _normalize_price_entry((site_map or {}).get(srv, 0))["eur"]
            if eur > 0:
                vals.append(eur)
        out[srv] = (sum(vals) / len(vals)) if vals else 0.0
    return out


def _servers_eur_for_holdings(data: dict) -> Dict[str, float]:
    """Prix €/M par serveur utilisés pour valoriser les holdings (moyenne multi-sites)."""
    sources = (data or {}).get("price_sources") or {}
    if sources:
        return _average_eur_prices_from_sources(sources)
    raw = (data or {}).get("servers") or {}
    return {srv: _normalize_price_entry(val)["eur"] for srv, val in raw.items()}


def _scrape_leskamas_with_playwright(
    timeout=15000, headless=True, allowed_display_names=None, display_to_scrape_map=None
) -> dict:
    """
    allowed_display_names: liste de noms côté app (ex: 'Hell Mina')
    display_to_scrape_map: dict affichage -> nom dans la table (ex: 'Hell Mina' -> 'HellMina')
    """
    url = "https://www.leskamas.com/vendre-des-kamas.html"
    servers_map = {}
    rows = []

    # Prépare l’ensemble des noms “tels qu’affichés sur le site”
    allowed_display_names = allowed_display_names or []
    display_to_scrape_map = display_to_scrape_map or {}
    allowed_scrape_names = {
        _normalize_server(display_to_scrape_map.get(d, d))
        for d in allowed_display_names
    }

    try:
        with sync_playwright() as pw:
            browser = pw.chromium.launch(headless=headless)
            page = browser.new_page()
            page.set_default_navigation_timeout(timeout)
            page.goto(url)

            page.wait_for_selector("table", timeout=8000)

            # trouve la table qui contient “Serveur” dans l’entête
            tables = page.query_selector_all("table")
            chosen = None
            for t in tables:
                txt = (t.inner_text() or "").lower()
                if "serveur" in txt or "server" in txt:
                    chosen = t
                    break
            if chosen is None and tables:
                chosen = tables[0]

            # header -> index des colonnes
            header_cells = chosen.query_selector_all("thead th, thead td")
            col_names = []
            if header_cells:
                col_names = [h.inner_text().strip().lower() for h in header_cells]
            else:
                first_tr = chosen.query_selector("tr")
                if first_tr:
                    col_names = [
                        h.inner_text().strip().lower()
                        for h in first_tr.query_selector_all("td, th")
                    ]

            idx_server = None
            idx_status = None
            for i, name in enumerate(col_names):
                n = (name or "").lower()
                if "serveur" in n or "server" in n:
                    idx_server = i
                if "stat" in n or "stock" in n or "status" in n:
                    idx_status = i

            col_idx = _resolve_price_columns(col_names)

            for tr in chosen.query_selector_all("tbody tr, tr"):
                tds = tr.query_selector_all("td, th")
                if not tds or len(tds) < 2:
                    continue
                texts = [(td.inner_text() or "").strip() for td in tds]

                server_raw = (
                    texts[idx_server]
                    if (idx_server is not None and idx_server < len(texts))
                    else texts[0]
                )
                server_scraped = _normalize_server(server_raw)
                if not server_scraped:
                    continue

                srv_low = server_scraped.lower()
                if srv_low.startswith("dofus ") or "saisonnier" in srv_low:
                    continue

                if allowed_scrape_names and server_scraped not in allowed_scrape_names:
                    continue

                prices = _extract_prices_from_row(texts, col_idx)
                if not _has_any_price(prices):
                    continue

                status = (
                    texts[idx_status]
                    if (idx_status is not None and idx_status < len(texts))
                    else texts[-1]
                )

                rows.append(
                    {
                        "server_scraped": server_scraped,
                        "prices": prices,
                        "price": prices["eur"],
                        "status": status,
                    }
                )
                servers_map[server_scraped] = prices

            browser.close()
    except Exception as e:
        return {"servers": servers_map, "rows": rows, "error": str(e)}

    return {"servers": servers_map, "rows": rows}


def _scrape_ventekamas_with_playwright(
    timeout=15000,
    headless=True,
    allowed_display_names=None,
    display_to_scrape_map=None,
    url="https://ventekamas.com/vendre-des-kamas/?lang=fr",
) -> dict:
    """
    Scrape la grille des prix sur ventekamas.com (table Formidable / table-prices).

    Même forme de retour que _scrape_leskamas_with_playwright :
    - ``servers`` : dict serveur -> {eur, usdt, dhs}
    - ``rows`` : server_scraped, prices, price (=eur), status

    allowed_display_names / display_to_scrape_map : même sémantique que pour LesKamas.
    """
    servers_map = {}
    rows = []

    allowed_display_names = allowed_display_names or []
    display_to_scrape_map = display_to_scrape_map or {}
    allowed_scrape_names = {
        _normalize_server(display_to_scrape_map.get(d, d))
        for d in allowed_display_names
    }

    try:
        with sync_playwright() as pw:
            browser = pw.chromium.launch(headless=headless)
            page = browser.new_page()
            page.set_default_navigation_timeout(timeout)
            page.goto(url)

            page.wait_for_selector(
                "table.table-prices, table.with_frm_style", timeout=12000
            )

            chosen = page.query_selector("table.table-prices")
            if chosen is None:
                for t in page.query_selector_all("table"):
                    txt = (t.inner_text() or "").lower()
                    if "serveur" in txt and "skrill" in txt:
                        chosen = t
                        break
            if chosen is None:
                tables = page.query_selector_all("table")
                chosen = tables[0] if tables else None
            if chosen is None:
                browser.close()
                return {
                    "servers": servers_map,
                    "rows": rows,
                    "error": "Aucune table de prix trouvée sur Ventekamas",
                }

            header_cells = chosen.query_selector_all("thead th, thead td")
            col_names = []
            if header_cells:
                col_names = [h.inner_text().strip().lower() for h in header_cells]
            else:
                first_tr = chosen.query_selector("tr")
                if first_tr:
                    col_names = [
                        h.inner_text().strip().lower()
                        for h in first_tr.query_selector_all("td, th")
                    ]

            idx_server = None
            idx_status = None
            for i, name in enumerate(col_names):
                n = (name or "").lower()
                if "serveur" in n or "server" in n:
                    idx_server = i
                if "stock" in name or "stat" in name:
                    idx_status = i

            col_idx = _resolve_price_columns(col_names)

            tr_list = chosen.query_selector_all("tbody tr")
            if not tr_list:
                tr_list = chosen.query_selector_all("tr")[1:]

            for tr in tr_list:
                tds = tr.query_selector_all("td, th")
                if not tds or len(tds) < 2:
                    continue
                texts = [(td.inner_text() or "").strip() for td in tds]

                server_raw = (
                    texts[idx_server]
                    if (idx_server is not None and idx_server < len(texts))
                    else texts[0]
                )
                server_scraped = _normalize_server(server_raw)
                if not server_scraped:
                    continue

                # Ignorer les lignes de section (ex. "Dofus Kamas", "Dofus Retro Saisonniers")
                srv_low = server_scraped.lower()
                if srv_low.startswith("dofus ") or "saisonnier" in srv_low:
                    continue

                if allowed_scrape_names and server_scraped not in allowed_scrape_names:
                    continue

                prices = _extract_prices_from_row(texts, col_idx)
                if not _has_any_price(prices):
                    continue

                status = (
                    texts[idx_status]
                    if (idx_status is not None and idx_status < len(texts))
                    else (texts[-1] if len(texts) > 1 else "")
                )

                rows.append(
                    {
                        "server_scraped": server_scraped,
                        "prices": prices,
                        "price": prices["eur"],
                        "status": status,
                    }
                )
                servers_map[server_scraped] = prices

            browser.close()
    except Exception as e:
        return {"servers": servers_map, "rows": rows, "error": str(e)}

    return {"servers": servers_map, "rows": rows}


def _scraped_to_display_maps(scraped: dict) -> tuple:
    """Remappe un résultat de scrape vers noms d'affichage + statuts."""
    scraped_map = scraped.get("servers", {}) or {}
    SCRAPED_TO_DISPLAY = {
        _normalize_server(SERVER_SCRAPE_NAME.get(d, d)): d
        for d in ALLOWED_SERVERS_DISPLAY
    }
    servers_map: Dict[str, Dict[str, float]] = {}
    for scraped_name, price in scraped_map.items():
        display = SCRAPED_TO_DISPLAY.get(_normalize_server(scraped_name), scraped_name)
        servers_map[display] = _normalize_price_entry(price)

    if servers_map:
        ordered_map = {}
        for name in iter_servers_in_display_order(servers_map.keys()):
            ordered_map[name] = servers_map.get(name, _empty_price_triple())
        servers_map = ordered_map

    status_by_display = {}
    for r in scraped.get("rows", []) or []:
        scraped_name = _normalize_server(r.get("server_scraped", ""))
        display = SCRAPED_TO_DISPLAY.get(scraped_name, scraped_name)
        status_by_display[display] = r.get("status", "")

    return servers_map, status_by_display


# Sources de prix scrapées : (libellé colonne UI, fonction scrape).
# Ajouter une entrée ici pour intégrer un nouveau site dynamiquement.
PRICE_SCRAPE_SOURCES: List[Tuple[str, object]] = [
    ("LesKamas", _scrape_leskamas_with_playwright),
    # ("VenteKamas", _scrape_ventekamas_with_playwright),  # désactivé — ralentit le scraping
]
PRIMARY_PRICE_SOURCE = PRICE_SCRAPE_SOURCES[0][0]


CLR_PRICE_WHITE = "#e5e7eb"
CLR_PRICE_GREEN = "#10b981"
CLR_PRICE_RED = "#ef4444"


def _is_stock_complet(status: str) -> bool:
    return "stock complet" in (status or "").strip().lower()


def _price_status_color(status: str):
    """Couleur stock : rouge si complet, blanc si disponible (plus de vert incomplet)."""
    if _is_stock_complet(status):
        return CLR_PRICE_RED
    return CLR_PRICE_WHITE


def _holdings_qty_m(holdings: dict, server: str) -> int:
    holds = holdings or {}
    return int(holds.get("TS", {}).get(server, 0) or 0) + int(
        holds.get("M", {}).get(server, 0) or 0
    )


def _format_total_amount(amount: float, currency: str) -> str:
    suffix = PRICE_CURRENCY_SUFFIX.get(currency, "€")
    return f"{float(amount):.2f} {suffix}"


def _price_source_labels_from_data(data: dict) -> List[str]:
    sources = (data or {}).get("price_sources") or {}
    labels = [lbl for lbl, _ in PRICE_SCRAPE_SOURCES if lbl in sources]
    for lbl in sources.keys():
        if lbl not in labels:
            labels.append(lbl)
    if not labels and (data or {}).get("servers"):
        labels = [PRIMARY_PRICE_SOURCE]
    return labels


def _price_sources_for_ui(data: dict) -> Dict[str, Dict[str, Dict[str, float]]]:
    data = data or {}
    raw = dict(data.get("price_sources") or {})
    if not raw and data.get("servers"):
        raw = {
            PRIMARY_PRICE_SOURCE: {
                s: _normalize_price_entry(v)
                for s, v in (data.get("servers") or {}).items()
            }
        }
    return {
        site: {srv: _normalize_price_entry(val) for srv, val in srv_map.items()}
        for site, srv_map in raw.items()
    }


def _current_price_currency(data: dict) -> str:
    cur = (data or {}).get("price_currency") or DEFAULT_PRICE_CURRENCY
    return cur if cur in PRICE_CURRENCIES else DEFAULT_PRICE_CURRENCY


def _current_price_display_mode(data: dict) -> str:
    mode = (data or {}).get("price_display_mode") or DEFAULT_PRICE_DISPLAY_MODE
    if mode in (PRICE_DISPLAY_UNIT, PRICE_DISPLAY_HOLDINGS):
        return mode
    return DEFAULT_PRICE_DISPLAY_MODE


class _CurrencyComboPopupFilter(QObject):
    """Ouvre la liste au clic sur toute la surface du combo (y compris le QLineEdit)."""

    def __init__(self, combo: QComboBox):
        super().__init__(combo)
        self._combo = combo

    def eventFilter(self, watched, event):
        if event.type() == QEvent.MouseButtonPress and event.button() == Qt.LeftButton:
            self._combo.setFocus(Qt.MouseFocusReason)
            QTimer.singleShot(0, self._combo.showPopup)
            return True
        return False


def _configure_currency_combo(combo: QComboBox):
    """Combo devise compact, champ uniforme, texte centré."""
    combo.setObjectName("CurrencyCombo")
    combo.setEditable(True)
    combo.setFixedHeight(26)
    combo.setFixedWidth(142)
    combo.setSizePolicy(QSizePolicy.Fixed, QSizePolicy.Fixed)
    combo.setCursor(Qt.PointingHandCursor)
    le = combo.lineEdit()
    if le:
        le.setReadOnly(True)
        le.setAlignment(Qt.AlignCenter)
        le.setFrame(False)
        le.setCursor(Qt.PointingHandCursor)
        le.setFocusPolicy(Qt.NoFocus)
    popup_filter = _CurrencyComboPopupFilter(combo)
    combo._popup_click_filter = popup_filter
    combo.installEventFilter(popup_filter)
    if le:
        le.installEventFilter(popup_filter)
    combo.setStyleSheet(
        """
        QComboBox#CurrencyCombo {
            background-color: #1f2937;
            color: #e5e7eb;
            border: 1px solid rgba(148,163,184,0.32);
            border-radius: 8px;
            padding: 0 10px;
            font-size: 12px;
            font-weight: 600;
        }
        QComboBox#CurrencyCombo:hover {
            border-color: rgba(147,197,253,0.5);
            background-color: #243044;
        }
        QComboBox#CurrencyCombo:focus {
            border-color: rgba(96,165,250,0.75);
        }
        QComboBox#CurrencyCombo::drop-down {
            width: 0px;
            border: none;
            background: transparent;
        }
        QComboBox#CurrencyCombo::down-arrow {
            image: none;
            width: 0px;
            height: 0px;
        }
        QComboBox#CurrencyCombo QLineEdit {
            background: transparent;
            color: #e5e7eb;
            border: none;
            padding: 0;
            selection-background-color: #2563eb;
        }
        QComboBox#CurrencyCombo QAbstractItemView {
            background-color: #1f2937;
            color: #e5e7eb;
            border: 1px solid rgba(148,163,184,0.35);
            border-radius: 8px;
            padding: 4px;
            outline: 0;
            selection-background-color: #2563eb;
        }
        """
    )


def fetch_reference_prices_async(on_done=None):
    """Scrape toutes les sources, met à jour _revenue_data et notifie l'UI."""

    def _job():
        success = False
        count = 0
        err = ""
        try:
            scrape_kwargs = dict(
                timeout=15000,
                headless=True,
                allowed_display_names=ALLOWED_SERVERS_DISPLAY,
                display_to_scrape_map=SERVER_SCRAPE_NAME,
            )

            price_sources: Dict[str, Dict[str, Dict[str, float]]] = {}
            status_by_source: Dict[str, Dict[str, str]] = {}
            errors: List[str] = []

            for label, scrape_fn in PRICE_SCRAPE_SOURCES:
                scraped = scrape_fn(**scrape_kwargs)
                servers_map, status_map = _scraped_to_display_maps(scraped)
                if servers_map:
                    price_sources[label] = servers_map
                    status_by_source[label] = status_map
                elif scraped.get("error"):
                    errors.append(f"{label}: {scraped.get('error')}")

            reference_servers = _average_eur_prices_from_sources(price_sources)

            if not price_sources:
                detail = "; ".join(errors) if errors else "aucune source"
                raise Exception("Playwright scraping error: " + detail)

            with _revenue_lock:
                _revenue_data["price_sources"] = price_sources
                _revenue_data["status_by_source"] = status_by_source
                _revenue_data["servers"] = reference_servers
                _revenue_data.setdefault("price_currency", DEFAULT_PRICE_CURRENCY)
                _revenue_data.setdefault(
                    "price_display_mode", DEFAULT_PRICE_DISPLAY_MODE
                )
                _revenue_data.setdefault("status", {})
                _revenue_data["status"] = status_by_source.get(PRIMARY_PRICE_SOURCE, {})
                _revenue_data.setdefault("holdings", {"TS": {}, "M": {}})
                for kind in ("TS", "M"):
                    for s in (reference_servers or {}).keys():
                        _revenue_data["holdings"][kind].setdefault(s, 0)
                _revenue_data["last_scrape_ts"] = time.time()

            count = len(reference_servers or {})
            success = count > 0
            if errors:
                err = "; ".join(errors)

            # notifier UI pour recalculer les euros
            try:
                bus.revenue_updated.emit()
            except Exception:
                pass

        except Exception as e:
            err = str(e)
            print("Error scraping prices:", err)
        finally:
            # notifier le statut du scraping (OK/KO, nb serveurs, message)
            try:
                bus.prices_fetch_finished.emit(success, count, err)
            except Exception:
                pass
            if on_done:
                try:
                    on_done()
                except Exception:
                    pass

    t = threading.Thread(target=_job, daemon=True)
    t.start()
    return t


def run_server():
    flask_app.run(host=API_HOST, port=API_PORT, threaded=True, use_reloader=False)


# ===================== DARK BLUE THEME (QSS) ======================
def apply_dark_blue_style(app: QApplication):
    app.setStyleSheet(
        """
        QWidget { background-color:#0f172a; color:#e5e7eb; font-family:'Segoe UI','Inter','Roboto',sans-serif; font-size:14px; }
        QLabel#TitleLabel { font-size:22px; font-weight:700; color:#60a5fa; }

        QLabel#CardTitle, QLabel#CardSubtitle, QLabel#ExtraLabel,
        QWidget#InstanceCardButtons { background-color: transparent; }

        /* Réduction supplémentaire des espaces internes pour diminuer "l'épaisseur" visuelle */
        QGroupBox { background-color:#111827; border:1px solid #1f2937; border-radius:10px; margin-top:4px; padding:4px; }
        QGroupBox::title { subcontrol-origin:margin; subcontrol-position:top left; padding:0 6px; color:#93c5fd; }

        /* Bandeau et panneaux principaux */
        QFrame#NavigationBar {
            border: none;
            border-bottom: 1px solid #334155;
        }
        QPushButton[panelToggle="true"] {
            padding: 0;
            background: #1e293b;
            border: 1px solid #334155;
            border-radius: 8px;
        }
        QPushButton[panelToggle="true"]:hover { background: #334155; }
        QPushButton[panelToggle="true"]:checked {
            background: #1d4ed8;
            border-color: #3b82f6;
        }
        QPushButton[panelToggle="true"]:checked:hover { background: #2563eb; }
        QPushButton[panelToggle="true"]:focus { border-color: #93c5fd; }
        QWidget#DetailsPanel QPushButton {
            padding: 6px 3px;
            font-size: 12px;
        }
        QWidget#InstancesPanel, QWidget#ConfigDock, QWidget#DetailsPanel {
            background-color:#111827;
            border:1px solid #29374c;
            border-radius:10px;
        }
        /* Onglets filtre instances (style Chrome compact) */
        QTabBar#InstancesFilterTabs {
            background: transparent;
        }
        QTabBar#InstancesFilterTabs::tab {
            background: #0b1220;
            color: #94a3b8;
            border: 1px solid rgba(148,163,184,0.22);
            border-bottom: none;
            border-top-left-radius: 9px;
            border-top-right-radius: 9px;
            padding: 4px 12px;
            margin-right: 3px;
            margin-top: 1px;
            min-width: 0;
            font-size: 12px;
            font-weight: 600;
        }
        QTabBar#InstancesFilterTabs::tab:selected {
            background: #1e3a5f;
            color: #f8fafc;
            border: 1px solid rgba(96,165,250,0.55);
            border-bottom: 2px solid #60a5fa;
        }
        QTabBar#InstancesFilterTabs[filterMode="active"][hasRunning="true"]::tab:selected {
            background: #14532d;
            color: #ecfdf5;
            border: 1px solid rgba(74,222,128,0.55);
            border-bottom: 2px solid #4ade80;
        }
        QTabBar#InstancesFilterTabs::tab:hover:!selected {
            background: #1e293b;
            color: #e2e8f0;
        }
        QFrame#InstancesPanelBody {
            background: transparent;
            border: none;
            border-top: 1px solid rgba(148,163,184,0.18);
        }

        QPushButton { background-color:#2563eb; color:#e5e7eb; border:none; border-radius:10px; padding:6px 10px; font-weight:600; }
        QPushButton:hover { background-color:#3b82f6; }
        QPushButton:pressed { background-color:#1e40af; }

        QSplitter#MainSplitter::handle:horizontal {
            background: #334155;
            margin: 6px 3px;
            border-radius: 1px;
        }
        QSplitter#MainSplitter::handle:horizontal:hover { background: #60a5fa; }

        /* Cartes d'instance : légèrement plus claires et plus bleutées que le fond */
        QWidget#InstanceCard {
            background-color: #0b1936;                     /* bleu nuit légèrement éclairci */
            border:1px solid rgba(148,163,184,0.28);       /* bordure gris‑bleuté douce */
            border-radius:12px;
        }
        QWidget#InstanceCard:hover {
            border:1px solid rgba(191,219,254,0.75);
            background-color: #102347;                     /* un ton au‑dessus au survol */
        }
        QWidget#InstanceCard[selected="true"] { border:2px solid #7dd3fc; background-color: rgba(56,189,248,0.20); }

        /* Aura douce et moderne pour les différentes sévérités – légèrement atténuée */
        QWidget#InstanceCard[state="green"] {
            border: 2px solid rgba(74,222,128,0.82);          /* vert menthe clair légèrement adouci */
            background-color: rgba(22,163,74,0.13);           /* halo vert très léger */
        }
        /* Sélection carte verte : lueur blanchâtre (texte : QLabel#CardTitle inchangé) */
        QWidget#InstanceCard[state="green"][selected="true"] {
            border: 2px solid rgba(255,255,255,0.78);
            background-color: rgba(236,253,245,0.16);
        }

        QWidget#InstanceCard[state="yellow"] {
            border: 2px solid rgba(250,204,21,0.82);          /* jaune doré */
            background-color: rgba(202,138,4,0.13);           /* halo jaune très léger */
        }
        QWidget#InstanceCard[state="yellow"][selected="true"] {
            border: 2px solid rgba(252,211,77,0.92);
            background-color: rgba(217,119,6,0.21);
        }

        QWidget#InstanceCard[state="red"] {
            border: 2px solid rgba(248,113,113,0.82);         /* rouge clair */
            background-color: rgba(185,28,28,0.13);           /* halo rouge très léger */
        }
        QWidget#InstanceCard[state="red"][selected="true"] {
            border: 2px solid rgba(248,113,113,0.92);
            background-color: rgba(220,38,38,0.21);
        }

        QWidget#InstanceCard[state="purple"] {
            border: 2px solid rgba(196,181,253,0.82);         /* violet pastel */
            background-color: rgba(109,40,217,0.13);          /* halo violet léger */
        }
        QWidget#InstanceCard[state="purple"][selected="true"] {
            border: 2px solid rgba(167,139,250,0.92);
            background-color: rgba(124,58,237,0.21);
        }

        QWidget#InstanceCard[state="blue"] {
            border: 2px solid rgba(96,165,250,0.82);          /* bleu clair */
            background-color: rgba(30,64,175,0.13);           /* halo bleu léger */
        }
        QWidget#InstanceCard[state="blue"][selected="true"] {
            border: 2px solid rgba(59,130,246,0.92);
            background-color: rgba(37,99,235,0.21);
        }

        QWidget#InstanceCard[state="turquoise"] {
            border: 2px solid rgba(113,63,18,0.95);         /* jaune très sombre file d'attente */
            background-color: rgba(69,26,3,0.32);
        }
        QWidget#InstanceCard[state="turquoise"][selected="true"] {
            border: 2px solid rgba(133,77,14,0.98);
            background-color: rgba(90,40,8,0.40);
        }
                      
        /* Carte statique (pas d'effet hover), pour la liste de gauche */
        QWidget#StaticCard { 
            background-color:#0b1936;
            border:1px solid rgba(148,163,184,0.28); 
            border-radius:12px; 
        }
        QWidget#RefPriceHeader {
            background-color:#1f2937;
            border:1px solid rgba(148,163,184,0.22);
            border-radius:8px;
        }
        QWidget#RefPriceFooter {
            background-color:#1a2744;
            border:1px solid rgba(148,163,184,0.35);
            border-radius:8px;
        }
        QWidget#ReferencePriceGrid, QWidget#ReferencePriceBody {
            background: transparent;
            border: none;
        }
        QWidget#ReferencePriceGrid QLabel {
            background: transparent;
            border: none;
        }

        /* Carte bleue cliquable (look proche d'un QPushButton bleu) */
        QWidget#BlueCard {
            background-color:#2563eb; 
            color:#e5e7eb; 
            border:none; 
            border-radius:12px; 
            padding:0;
        }
        QWidget#BlueCard:hover { background-color:#3b82f6; }
        QWidget#BlueCard:disabled { background-color:#1e3a8a; color:#94a3b8; }      


        QWidget#SubsCard { background-color:#0b1220; border:1px solid #1f2937; border-radius:10px; }

        QLabel#CardTitle { font-weight:700; color:#e5e7eb; padding-bottom:0px; }
        QLabel#CardSubtitle { color:#93c5fd; padding-bottom:0px; }
        QLabel#ExtraLabel { color:#9ca3af; }

        QListWidget { background-color:transparent; border:none; }
        QListWidget::item { margin:1px 2px; padding:0px; background:transparent; } /* Widgets encore plus serrés */
        QListWidget::item:selected { background:rgba(59,130,246,0.18); border-radius:12px; }
                      
        QListWidget::item:focus { outline: none; }
        QListWidget::item:selected:!active { background: transparent; }

        QListWidget#subsList::item { margin:2px 2px; }  /* Marges réduites pour maximiser l'espace horizontal */

        /* ---------- Scrollbar verticale : largeur augmentée + poignée plus large ---------- */
        QScrollBar:vertical {
            width: 20px;                      /* moins épais pour laisser plus de place au contenu */
            margin: 8px 6px 8px 6px;
            background: transparent;
        }

        /* Track légèrement contrasté */
        QScrollBar::add-page:vertical, QScrollBar::sub-page:vertical {
            background: rgba(11,18,32,0.18);
            border-radius: 11px;
        }

        /* Thumb (poignée) : plus grande, coins arrondis */
        QScrollBar::handle:vertical {
            min-height: 48px; /* taille minimale facilitant la prise */
            border-radius: 11px;
            border: 2px solid rgba(255,255,255,0.05);
            background: qlineargradient(x1:0, y1:0, x2:0, y2:1,
                         stop:0 rgba(96,165,250,0.98), stop:1 rgba(37,99,235,0.98));
        }
        QScrollBar::handle:vertical:hover {
            background: qlineargradient(x1:0, y1:0, x2:0, y2:1,
                         stop:0 rgba(120,185,255,1), stop:1 rgba(59,130,246,1));
            border: 2px solid rgba(255,255,255,0.14);
        }
        QScrollBar::handle:vertical:pressed {
            background: qlineargradient(x1:0, y1:0, x2:0, y2:1,
                         stop:0 rgba(59,130,246,1), stop:1 rgba(37,99,235,1));
            border: 2px solid rgba(0,0,0,0.22);
        }

        /* Enlever flèches pour un look moderne */
        QScrollBar::sub-line:vertical, QScrollBar::add-line:vertical {
            height: 0px;
        }

        /* Les pages restent transparentes */
        QScrollBar::add-page:vertical, QScrollBar::sub-page:vertical {
            background: transparent;
        }

        /* Compteur d'instances actives — taille header (non cliquable) */
        QLabel#InstancesBigCount {
            font-size: 17px;
            font-weight: 700;
            color: #93c5fd;
            padding: 0 10px;
            border-radius: 10px;
            background: rgba(15, 23, 42, 0.55);
            border: 1px solid rgba(148, 163, 184, 0.28);
        }
                      
        /* Compteur € total (vert) — taille alignée sur les boutons du header */
        QLabel#EuroBigCounter {
            border-radius: 10px;
            padding: 0 7px;
            margin: 0;
            background: qlineargradient(x1:0, y1:0, x2:1, y2:0,
                        stop:0 rgba(6,78,59,0.98), stop:1 rgba(5,150,105,0.98));
            border: 1px solid rgba(16,185,129,0.35);
            color: #e7fef5;
            font-weight: 800;
            font-size: 18px;
        }
        QLabel#EuroBigCounter:hover {
            border-color: rgba(16,185,129,0.55);
        }

                      
        QSpinBox {
            background: rgba(15,23,42,0.42);
            border: 1px solid rgba(255,255,255,0.12);
            border-radius: 8px;
            padding: 2px 24px 2px 6px;
            min-height: 28px;
        }
        
        QSpinBox::up-button, QSpinBox::down-button {
            background-color: #2563eb;
            border: none;
            width: 20px;
            min-width: 20px;
            subcontrol-origin: border;
            subcontrol-position: right;
        }
        
        QSpinBox::up-button {
            top: 1px;
            bottom: 50%;
            border-top-right-radius: 7px;
            border-bottom-right-radius: 0px;
        }
        
        QSpinBox::down-button {
            top: 50%;
            bottom: 1px;
            border-top-right-radius: 0px;
            border-bottom-right-radius: 7px;
        }
        
        QSpinBox::up-button:hover, QSpinBox::down-button:hover {
            background-color: #3b82f6;
        }
        
        QSpinBox::up-button:pressed, QSpinBox::down-button:pressed {
            background-color: #1e40af;
        }
        
        QSpinBox::up-arrow {
            image: none;
            border-left: 3.5px solid transparent;
            border-right: 3.5px solid transparent;
            border-bottom: 4px solid #ffffff;
            width: 0px;
            height: 0px;
            margin-left: -3.5px;
            margin-top: 2px;
        }
        
        QSpinBox::down-arrow {
            image: none;
            border-left: 3.5px solid transparent;
            border-right: 3.5px solid transparent;
            border-top: 4px solid #ffffff;
            width: 0px;
            height: 0px;
            margin-left: -3.5px;
            margin-bottom: 2px;
        }
                      
        QSpinBox:focus {
            border: 1px solid rgba(59,130,246,0.55);
        }
        
        /* Styles pour les checkboxes - assure la visibilité dans tous les cas */
        QCheckBox {
            spacing: 8px;
            color: #e5e7eb;
        }
        
        QCheckBox::indicator {
            width: 18px;
            height: 18px;
            border: 2px solid rgba(255,255,255,0.4);
            border-radius: 4px;
            background-color: rgba(15,23,42,0.8);
        }
        
        QCheckBox::indicator:hover {
            border: 2px solid rgba(59,130,246,0.9);
            background-color: rgba(37,99,235,0.3);
        }
        
        QCheckBox::indicator:checked {
            background-color: #2563eb;
            border: 2px solid #3b82f6;
            /* La coche sera dessinée par Qt avec une couleur contrastée */
        }
        
        QCheckBox::indicator:checked:hover {
            background-color: #3b82f6;
            border: 2px solid #60a5fa;
        }
        
        QCheckBox::indicator:indeterminate {
            background-color: rgba(59,130,246,0.5);
            border: 2px solid #3b82f6;
        }
                      
    """
    )


# =================== Small re-usable widgets ====================
def _panel_toggle_icon(kind: str) -> QIcon:
    """Les flèches indiquent l'action du prochain clic, même après restauration."""
    icon = QIcon()
    for state in (QIcon.Off, QIcon.On):
        pixmap = QPixmap(48, 48)
        pixmap.fill(Qt.transparent)
        p = QPainter(pixmap)
        p.setRenderHint(QPainter.Antialiasing)
        p.scale(2, 2)
        color = QColor("#ffffff" if state == QIcon.On else "#cbd5e1")
        p.setPen(QPen(color, 2, Qt.SolidLine, Qt.RoundCap, Qt.RoundJoin))
        if kind == "config":
            p.translate(12, 12)
            p.drawEllipse(QPoint(0, 0), 7, 7)
            p.drawEllipse(QPoint(0, 0), 3, 3)
            p.setPen(QPen(color, 3, Qt.SolidLine, Qt.RoundCap))
            for _ in range(8):
                p.drawLine(0, -7, 0, -9)
                p.rotate(45)
        elif kind == "details":
            p.drawRoundedRect(2, 4, 20, 16, 3, 3)
            p.drawLine(13, 4, 13, 20)
            p.drawLine(16, 9, 19, 9)
            p.drawLine(16, 13, 19, 13)
        else:
            p.translate(12, 12)
            tip, tail = (10, 2) if state == QIcon.On else (2, 10)
            for _ in range(2):
                p.drawLine(tail, 0, tip, 0)
                p.drawLine(6, -4, tip, 0)
                p.drawLine(6, 4, tip, 0)
                p.rotate(180)
        p.end()
        icon.addPixmap(pixmap, QIcon.Normal, state)
    return icon


class NavigationBar(QFrame):
    """Bandeau indépendant du splitter. Seules les actions changent de ligne."""

    def __init__(self, counters, actions, toggles):
        super().__init__()
        self.setObjectName("NavigationBar")
        self.setSizePolicy(QSizePolicy.Expanding, QSizePolicy.Fixed)
        self._grid = QGridLayout(self)
        self._grid.setContentsMargins(4, 6, 4, 6)
        self._grid.setHorizontalSpacing(16)
        self._grid.setVerticalSpacing(6)
        self._grid.setColumnStretch(1, 1)
        self._wrapped = False
        self._groups = []
        for col, widgets in enumerate((counters, actions, toggles)):
            group = QWidget()
            row = QHBoxLayout(group)
            row.setContentsMargins(0, 0, 0, 0)
            row.setSpacing(6)
            for widget in widgets:
                if not isinstance(widget, StatusDot):
                    widget.setFixedHeight(34)
                widget.setSizePolicy(QSizePolicy.Fixed, QSizePolicy.Fixed)
                row.addWidget(widget, 0, Qt.AlignVCenter)
            self._groups.append(group)
            self._grid.addWidget(group, 0, col, Qt.AlignLeft)

    def minimumSizeHint(self):
        # La fenêtre peut se réduire jusqu'à la largeur de la plus longue des deux lignes.
        size = super().minimumSizeHint()
        counters, actions, toggles = (g.sizeHint().width() for g in self._groups)
        top = counters + toggles + 2 * self._grid.horizontalSpacing()
        margins = self._grid.contentsMargins()
        size.setWidth(max(top, actions) + margins.left() + margins.right())
        return size

    def event(self, event):
        result = super().event(event)
        if event.type() in (QEvent.Resize, QEvent.LayoutRequest) and hasattr(self, "_groups"):
            required = sum(group.sizeHint().width() for group in self._groups)
            required += 2 * self._grid.horizontalSpacing()
            wrap = required > self._grid.contentsRect().width()
            if wrap != self._wrapped:
                self._wrapped = wrap
                actions = self._groups[1]
                self._grid.removeWidget(actions)
                if wrap:
                    self._grid.addWidget(actions, 1, 0, 1, 3, Qt.AlignLeft)
                else:
                    self._grid.addWidget(actions, 0, 1, Qt.AlignLeft)
        return result


class StatusDot(QLabel):
    def __init__(self, diameter=10, color=CLR_GREY):
        super().__init__()
        self.d = diameter
        self.setFixedSize(QSize(diameter, diameter))
        self.set_color(color)

    def set_color(self, color_hex: str):
        if not (color_hex or "").strip():
            color_hex = CLR_GREY
        if getattr(self, "_last_color", None) == color_hex:
            return
        self._last_color = color_hex
        self.setStyleSheet(
            f"background-color:{color_hex}; border-radius:{self.d//2}px;"
        )


class ClickablePanel(QLabel):
    clicked = Signal()

    def __init__(self, text=""):
        super().__init__(text)

    def mousePressEvent(self, e):
        try:
            self.clicked.emit()
        except Exception:
            pass
        return super().mousePressEvent(e)


REF_PRICE_COL_W = 92
REF_PRICE_ROW_H = 28
REF_PRICE_HDR_H = 32
REF_PRICE_ROW_GAP = 2
_REF_PRICE_LABEL_BASE = "background:transparent; border:none; padding:0; margin:0;"


def _ref_price_label_style(
    *, header: bool = False, color: str | None = None, bold: int = 700
) -> str:
    parts = [_REF_PRICE_LABEL_BASE, f"font-weight:{bold};"]
    if header:
        parts.append("color:#93c5fd;")
    elif color:
        parts.append(f"color:{color};")
    return " ".join(parts)


def _configure_ref_price_label(
    lbl: QLabel, *, header: bool = False, color: str | None = None, bold: int = 700
):
    lbl.setAutoFillBackground(False)
    lbl.setStyleSheet(_ref_price_label_style(header=header, color=color, bold=bold))


class ReferencePriceRow(QWidget):
    """Une ligne du tableau prix (en-tête, serveur ou total) avec colonnes alignées."""

    def __init__(
        self,
        server: str,
        source_labels: List[str],
        is_header: bool = False,
        is_footer: bool = False,
    ):
        super().__init__()
        self.is_header = is_header
        self.is_footer = is_footer
        self.server_name = server
        self.source_labels = list(source_labels)
        self.setAttribute(Qt.WA_StyledBackground, True)

        if is_header:
            self.setObjectName("RefPriceHeader")
            self.setFixedHeight(REF_PRICE_HDR_H)
        elif is_footer:
            self.setObjectName("RefPriceFooter")
            self.setFixedHeight(REF_PRICE_HDR_H)
        else:
            self.setObjectName("StaticCard")
            self.setFixedHeight(REF_PRICE_ROW_H)

        lay = QHBoxLayout(self)
        lay.setContentsMargins(10, 0, 10, 0)
        lay.setSpacing(8)

        if is_header:
            srv_title = "Serveur"
        elif is_footer:
            srv_title = "Total"
        else:
            srv_title = server
        self.lbl_server = QLabel(srv_title)
        self.lbl_server.setMinimumWidth(96)
        _configure_ref_price_label(
            self.lbl_server,
            header=is_header or is_footer,
            bold=700 if (is_header or is_footer) else 600,
        )
        lay.addWidget(self.lbl_server, 1)

        self.price_labels: Dict[str, QLabel] = {}
        for label in source_labels:
            cell = QLabel(label if is_header else "0.000 €")
            cell.setFixedWidth(REF_PRICE_COL_W)
            cell.setAlignment(Qt.AlignRight | Qt.AlignVCenter)
            _configure_ref_price_label(cell, header=is_header)
            lay.addWidget(cell, 0)
            self.price_labels[label] = cell

    def set_prices(
        self,
        prices_by_source: Dict[str, object],
        currency: str = DEFAULT_PRICE_CURRENCY,
    ):
        for label, lbl in self.price_labels.items():
            entry = _normalize_price_entry(prices_by_source.get(label, 0.0))
            lbl.setText(_format_price_amount(entry.get(currency, 0.0), currency))

    def set_footer_amounts(
        self,
        amounts_by_source: Dict[str, float],
        currency: str = DEFAULT_PRICE_CURRENCY,
    ):
        for label, lbl in self.price_labels.items():
            lbl.setText(
                _format_total_amount(float(amounts_by_source.get(label, 0.0)), currency)
            )

    def set_cell_amounts(
        self,
        amounts_by_source: Dict[str, float],
        currency: str = DEFAULT_PRICE_CURRENCY,
        *,
        per_unit: bool = True,
    ):
        for label, lbl in self.price_labels.items():
            amt = float(amounts_by_source.get(label, 0.0))
            if per_unit:
                lbl.setText(_format_price_amount(amt, currency))
            else:
                lbl.setText(_format_total_amount(amt, currency))

    def set_price_color(self, source_label: str, color_hex: str | None):
        lbl = self.price_labels.get(source_label)
        if not lbl:
            return
        _configure_ref_price_label(
            lbl, header=False, color=color_hex or CLR_PRICE_WHITE, bold=700
        )

    def set_all_price_colors(self, colors_by_source: Dict[str, str]):
        for label, color in colors_by_source.items():
            self.set_price_color(label, color)


class ReferencePriceGrid(QWidget):
    """Grille serveur × sources : en-tête et lignes partagent le même gabarit de colonnes."""

    def __init__(self, parent=None):
        super().__init__(parent)
        self.setObjectName("ReferencePriceGrid")
        self.setAttribute(Qt.WA_StyledBackground, True)
        self._source_labels: List[str] = []
        self._currency = DEFAULT_PRICE_CURRENCY
        self._display_mode = DEFAULT_PRICE_DISPLAY_MODE
        self._server_order: List[str] = []
        self._sources: Dict[str, Dict[str, Dict[str, float]]] = {}
        self._holdings: Dict[str, Dict[str, int]] = {"TS": {}, "M": {}}
        self._status_by_source: Dict[str, Dict[str, str]] = {}
        self._rows: Dict[str, ReferencePriceRow] = {}
        self._footer: Optional[ReferencePriceRow] = None
        self._display_data_fp: Optional[tuple] = None

        self._root_lay = QVBoxLayout(self)
        self._root_lay.setContentsMargins(0, 0, 0, 0)
        self._root_lay.setSpacing(REF_PRICE_ROW_GAP)

        self._header = ReferencePriceRow("", [], is_header=True)
        self._root_lay.addWidget(self._header, 0)

        self._body = QWidget()
        self._body.setObjectName("ReferencePriceBody")
        self._body.setAttribute(Qt.WA_StyledBackground, True)
        self._body.setAutoFillBackground(False)
        self._body_lay = QVBoxLayout(self._body)
        self._body_lay.setContentsMargins(0, 0, 0, 0)
        self._body_lay.setSpacing(REF_PRICE_ROW_GAP)
        self._root_lay.addWidget(self._body, 0)

    def source_labels(self) -> List[str]:
        return list(self._source_labels)

    def _grid_height(self, row_count: int) -> int:
        footer_h = REF_PRICE_HDR_H + REF_PRICE_ROW_GAP if row_count >= 0 else 0
        return (
            REF_PRICE_HDR_H
            + max(0, row_count) * REF_PRICE_ROW_H
            + max(0, row_count) * REF_PRICE_ROW_GAP
            + footer_h
            + 4
        )

    def _site_holdings_total(
        self, source_label: str, *, only_available: bool = True
    ) -> float:
        total = 0.0
        site_map = self._sources.get(source_label) or {}
        status_map = self._status_by_source.get(source_label) or {}
        for srv in self._server_order:
            if only_available and _is_stock_complet(status_map.get(srv, "")):
                continue
            qty = _holdings_qty_m(self._holdings, srv)
            if qty <= 0:
                continue
            entry = _normalize_price_entry((site_map or {}).get(srv, 0))
            price = float(entry.get(self._currency, 0) or 0)
            total += qty * price
        return total

    def _cell_display_amount(self, server: str, source_label: str) -> float:
        entry = (self._sources.get(source_label) or {}).get(
            server, _empty_price_triple()
        )
        unit = float(_normalize_price_entry(entry).get(self._currency, 0) or 0)
        if self._display_mode == PRICE_DISPLAY_HOLDINGS:
            return _holdings_qty_m(self._holdings, server) * unit
        return unit

    def _refresh_row_texts(self):
        per_unit = self._display_mode == PRICE_DISPLAY_UNIT
        for srv, row in self._rows.items():
            amounts = {
                lbl: self._cell_display_amount(srv, lbl) for lbl in self._source_labels
            }
            row.set_cell_amounts(amounts, self._currency, per_unit=per_unit)

    def _refresh_display_styles(self):
        """Couleurs : rouge=stock complet, vert=meilleur prix/total, blanc=reste."""
        for srv, row in self._rows.items():
            available_prices: Dict[str, float] = {}
            for lbl in self._source_labels:
                st = (self._status_by_source.get(lbl, {}) or {}).get(srv, "")
                if _is_stock_complet(st):
                    continue
                val = self._cell_display_amount(srv, lbl)
                if val > 0:
                    available_prices[lbl] = val
            best_price = max(available_prices.values()) if available_prices else 0.0

            colors: Dict[str, str] = {}
            for lbl in self._source_labels:
                st = (self._status_by_source.get(lbl, {}) or {}).get(srv, "")
                if _is_stock_complet(st):
                    colors[lbl] = CLR_PRICE_RED
                elif (
                    available_prices.get(lbl, 0) > 0
                    and best_price > 0
                    and available_prices.get(lbl, 0) >= best_price
                ):
                    colors[lbl] = CLR_PRICE_GREEN
                else:
                    colors[lbl] = CLR_PRICE_WHITE
            row.set_all_price_colors(colors)

        if self._footer:
            totals = {
                lbl: self._site_holdings_total(lbl, only_available=True)
                for lbl in self._source_labels
            }
            positive = [v for v in totals.values() if v > 0]
            best_total = max(positive) if positive else 0.0
            footer_colors = {
                lbl: (
                    CLR_PRICE_GREEN
                    if totals.get(lbl, 0) > 0 and totals.get(lbl, 0) >= best_total
                    else CLR_PRICE_WHITE
                )
                for lbl in self._source_labels
            }
            self._footer.set_footer_amounts(totals, self._currency)
            self._footer.set_all_price_colors(footer_colors)

    def _refresh_all_display(self):
        self._refresh_row_texts()
        self._refresh_display_styles()

    def rebuild(
        self,
        server_order: List[str],
        source_labels: List[str],
        sources: Dict[str, Dict[str, Dict[str, float]]],
        currency: str = DEFAULT_PRICE_CURRENCY,
        holdings: Optional[Dict[str, Dict[str, int]]] = None,
        status_by_source: Optional[Dict[str, Dict[str, str]]] = None,
        display_mode: str = DEFAULT_PRICE_DISPLAY_MODE,
    ):
        self._source_labels = list(source_labels)
        self._currency = (
            currency if currency in PRICE_CURRENCIES else DEFAULT_PRICE_CURRENCY
        )
        self._display_mode = (
            display_mode
            if display_mode in (PRICE_DISPLAY_UNIT, PRICE_DISPLAY_HOLDINGS)
            else DEFAULT_PRICE_DISPLAY_MODE
        )
        self._server_order = list(server_order)
        self._sources = sources
        self._holdings = holdings or {"TS": {}, "M": {}}
        self._status_by_source = status_by_source or {}
        self._rows.clear()

        while self._body_lay.count():
            item = self._body_lay.takeAt(0)
            w = item.widget()
            if w:
                w.deleteLater()

        if self._footer:
            self._root_lay.removeWidget(self._footer)
            self._footer.deleteLater()
            self._footer = None

        self._root_lay.removeWidget(self._header)
        self._header.deleteLater()
        self._header = ReferencePriceRow("", source_labels, is_header=True)
        self._root_lay.insertWidget(0, self._header, 0)

        for srv in server_order:
            row = ReferencePriceRow(srv, source_labels, is_header=False)
            self._body_lay.addWidget(row, 0)
            self._rows[srv] = row

        self._footer = ReferencePriceRow("Total", source_labels, is_footer=True)
        self._root_lay.addWidget(self._footer, 0)

        self._refresh_all_display()
        self.setFixedHeight(self._grid_height(len(server_order)))

    def update_prices(
        self,
        sources: Dict[str, Dict[str, Dict[str, float]]],
        currency: str | None = None,
        holdings: Optional[Dict[str, Dict[str, int]]] = None,
        status_by_source: Optional[Dict[str, Dict[str, str]]] = None,
        display_mode: str | None = None,
    ):
        if currency:
            self._currency = (
                currency if currency in PRICE_CURRENCIES else self._currency
            )
        if display_mode:
            self._display_mode = (
                display_mode
                if display_mode in (PRICE_DISPLAY_UNIT, PRICE_DISPLAY_HOLDINGS)
                else self._display_mode
            )
        if holdings is not None:
            self._holdings = holdings
        if status_by_source is not None:
            self._status_by_source = status_by_source
        self._sources = sources
        fp = (
            self._currency,
            self._display_mode,
            tuple(
                sorted(
                    (
                        site,
                        tuple(
                            sorted(
                                (srv, tuple(sorted(vals.items())))
                                for srv, vals in smap.items()
                            )
                        ),
                    )
                    for site, smap in (self._sources or {}).items()
                )
            ),
            tuple(
                sorted(
                    (site, tuple(sorted(st.items())))
                    for site, st in (self._status_by_source or {}).items()
                )
            ),
            tuple(
                sorted(
                    (kind, tuple(sorted((srv, int(qty)) for srv, qty in hm.items())))
                    for kind, hm in (self._holdings or {}).items()
                )
            ),
        )
        if fp == getattr(self, "_display_data_fp", None):
            return
        self._display_data_fp = fp
        self._refresh_all_display()


class StaticPriceRow(QWidget):
    """Ligne immuable 'serveur — montant' (non cliquable), style panel."""

    def __init__(self, server: str, amount_eur: float):
        super().__init__()
        self.setObjectName("StaticCard")
        self.setAttribute(Qt.WA_StyledBackground, True)
        self.setMinimumHeight(30)

        lay = QHBoxLayout(self)
        lay.setContentsMargins(10, 6, 10, 6)
        lay.setSpacing(8)

        self.lbl_server = QLabel(server)
        self.lbl_server.setStyleSheet("font-weight:600;")
        self.lbl_amount = QLabel(f"{amount_eur:.3f} €")
        self.lbl_amount.setAlignment(Qt.AlignRight | Qt.AlignVCenter)
        self.lbl_amount.setStyleSheet("font-weight:700;")

        lay.addWidget(self.lbl_server, 1)
        lay.addWidget(self.lbl_amount, 0)

    def setAmount(self, amount_eur: float):
        self.lbl_amount.setText(f"{amount_eur:.3f} €")

    # >>> AJOUT : couleur du montant selon status
    def setAmountColor(self, color_hex: str | None):
        base = "font-weight:700;"
        if color_hex:
            self.lbl_amount.setStyleSheet(f"{base} color:{color_hex};")
        else:
            self.lbl_amount.setStyleSheet(base)


class BlueClickableCard(QWidget):
    """Carte bleue cliquable (titre à gauche, montant à droite)."""

    clicked = Signal()

    def __init__(self, title: str = "", amount_eur: float = 0.0):
        super().__init__()
        self.setObjectName("BlueCard")
        self.setAttribute(Qt.WA_StyledBackground, True)
        self.setMinimumHeight(56)
        self.setCursor(Qt.PointingHandCursor)

        lay = QHBoxLayout(self)
        lay.setContentsMargins(12, 10, 12, 10)
        lay.setSpacing(8)

        self.lbl_title = QLabel(title)
        self.lbl_title.setStyleSheet("font-weight:700;")
        self.lbl_amount = QLabel(f"{amount_eur:.2f} €")
        self.lbl_amount.setAlignment(Qt.AlignRight | Qt.AlignVCenter)
        self.lbl_amount.setStyleSheet("font-weight:800;")

        self.setAutoFillBackground(True)  # force la peinture du fond
        self.setSizePolicy(QSizePolicy.Expanding, QSizePolicy.Fixed)

        self.lbl_title.setStyleSheet("font-weight:700; background: transparent;")
        self.lbl_amount.setStyleSheet("font-weight:800; background: transparent;")

        lay.addWidget(self.lbl_title, 1)
        lay.addWidget(self.lbl_amount, 0)

    def mousePressEvent(self, e):
        try:
            self.clicked.emit()
        except Exception:
            pass
        return super().mousePressEvent(e)

    def setTitle(self, title: str):
        self.lbl_title.setText(title)

    def setAmount(self, amount_eur: float):
        self.lbl_amount.setText(f"{amount_eur:.2f} €")


class NoFocusDelegate(QStyledItemDelegate):
    def paint(self, painter: QPainter, option, index):
        # Retire l'état "HasFocus" pour empêcher le rectangle pointillé
        if option.state & QStyle.State_HasFocus:
            option.state &= ~QStyle.State_HasFocus
        super().paint(painter, option, index)


# Boutons reset (détail revenus TS / M) — vert, compact
# Taille du texte : modifier font-size ci-dessous (ex. 12px → 13px pour +1pt visuel)
_REVENUE_RESET_BTN_STYLE = (
    "QPushButton { background-color:#15803d; color:#ecfdf5; border:none; "
    "border-radius:5px; padding:0px 5px; font-size:12px; font-weight:600; }"
    "QPushButton:hover { background-color:#16a34a; color:#ffffff; }"
    "QPushButton:pressed { background-color:#14532d; }"
)
_REVENUE_RESET_ALL_BTN_STYLE = (
    "QPushButton { background-color:#15803d; color:#ecfdf5; border:none; "
    "border-radius:8px; padding:4px 10px; font-size:12px; font-weight:600; }"
    "QPushButton:hover { background-color:#16a34a; color:#ffffff; }"
    "QPushButton:pressed { background-color:#14532d; }"
)


class RevenueKindRow(QWidget):
    """Une ligne : Serveur | Reset | Kamas (M) | Valeur € — compacte, bordurée."""

    valueChanged = Signal(str, int)  # (server, new_kamas)

    def __init__(self, server: str, price_per_million: float, kamas_m: int):
        super().__init__()
        self.server = server
        self.price = float(price_per_million)

        self.setObjectName("StaticCard")
        self.setAttribute(Qt.WA_StyledBackground, True)
        self.setMinimumHeight(26)

        # --- colonnes fixes : Reset | Kamas | Euros ---
        KAMAS_COL_W = 60
        EUROS_COL_W = 110
        RESET_COL_W = 58

        # widgets
        self.lbl_server = QLabel(server)
        self.lbl_server.setStyleSheet("font-weight:600;")

        # Champ texte numérique-only, centré, sans menu contextuel si tu veux
        self.edit_kamas = QLineEdit(str(int(kamas_m)))
        self.edit_kamas.setValidator(QIntValidator(0, 1_000_000, self))
        self.edit_kamas.setFixedWidth(60)
        self.edit_kamas.setAlignment(Qt.AlignCenter)
        # Select-all dès qu'on focus (après que Qt ait placé le caret)
        self.edit_kamas.installEventFilter(self)
        # Enter = valider le champ (ne ferme pas la fenêtre)
        self.edit_kamas.returnPressed.connect(self._commit_kamas)
        self.edit_kamas.editingFinished.connect(
            self._commit_kamas
        )  # <-- AJOUT : focus perdu = commit
        # Mise à jour en live de la colonne €
        self.edit_kamas.textChanged.connect(self._on_text_changed)

        self.lbl_value = QLabel(self._fmt_value(self._current_kamas()))
        self.lbl_value.setAlignment(Qt.AlignRight | Qt.AlignVCenter)
        self.lbl_value.setStyleSheet("font-weight:700;")

        # layout
        lay = QHBoxLayout(self)
        lay.setContentsMargins(8, 2, 8, 2)
        lay.setSpacing(8)

        # Colonne Kamas : conteneur largeur fixe, champ centré dedans
        km_holder = QWidget()
        km_holder.setFixedWidth(KAMAS_COL_W)
        km_lay = QHBoxLayout(km_holder)
        km_lay.setContentsMargins(0, 0, 0, 0)
        km_lay.setSpacing(0)
        km_lay.addWidget(self.edit_kamas, 1, Qt.AlignCenter)

        # Colonne Euros à droite : largeur fixe, valeur alignée à droite
        eur_holder = QWidget()
        eur_holder.setFixedWidth(EUROS_COL_W)
        eur_lay = QHBoxLayout(eur_holder)
        eur_lay.setContentsMargins(0, 0, 0, 0)
        eur_lay.setSpacing(0)
        eur_lay.addWidget(self.lbl_value, 1, Qt.AlignRight | Qt.AlignVCenter)

        self.btn_reset = QPushButton("Reset")
        self.btn_reset.setStyleSheet(_REVENUE_RESET_BTN_STYLE)
        self.btn_reset.setFixedWidth(RESET_COL_W)
        # Remplir la hauteur de la ligne : sinon les clics sur la cellule vide
        # au-dessus / en dessous du petit rectangle du bouton ne déclenchent rien.
        self.btn_reset.setMinimumHeight(20)
        self.btn_reset.setSizePolicy(QSizePolicy.Fixed, QSizePolicy.Expanding)
        self.btn_reset.setCursor(Qt.PointingHandCursor)
        self.btn_reset.setToolTip("Remettre les kamas à 0 pour ce serveur")
        self.btn_reset.clicked.connect(self._on_reset_clicked)
        # Sinon Qt met autoDefault sur le 1er bouton du dialogue → Entrée déclenche Reset (ligne Mikhal).
        self.btn_reset.setAutoDefault(False)
        self.btn_reset.setDefault(False)
        self.btn_reset.setFocusPolicy(Qt.ClickFocus)

        reset_holder = QWidget()
        reset_holder.setFixedWidth(RESET_COL_W)
        reset_lay = QHBoxLayout(reset_holder)
        reset_lay.setContentsMargins(0, 0, 0, 0)
        reset_lay.setSpacing(0)
        reset_lay.addWidget(self.btn_reset)

        # Serveur | Reset | Kamas | Euros
        lay.addWidget(self.lbl_server, 1)  # s'étire
        lay.addWidget(reset_holder, 0)
        lay.addWidget(km_holder, 0)
        lay.addWidget(eur_holder, 0)

    # --- helpers ---
    def _current_kamas(self) -> int:
        t = self.edit_kamas.text().strip()
        try:
            return int(t) if t else 0
        except ValueError:
            return 0

    def _fmt_value(self, kamas_m: int) -> str:
        return f"{kamas_m * self.price:.2f} €"

    def _on_text_changed(self, _):
        v = self._current_kamas()
        self.lbl_value.setText(self._fmt_value(v))

    def _commit_kamas(self):
        v = self._current_kamas()
        # En cas de saisie vide/non numérique, on normalise l'affichage
        self.edit_kamas.setText(str(v))
        self.valueChanged.emit(self.server, v)
        # Enlève le focus visuel après validation
        self.edit_kamas.clearFocus()

    def _on_reset_clicked(self):
        if self._current_kamas() == 0:
            return
        self.edit_kamas.setText("0")
        self.lbl_value.setText(self._fmt_value(0))
        self.valueChanged.emit(self.server, 0)

    # Select-All à la prise de focus
    def eventFilter(self, obj, ev):
        if obj is self.edit_kamas and ev.type() == QEvent.FocusIn:
            QTimer.singleShot(0, self.edit_kamas.selectAll)
        return super().eventFilter(obj, ev)

        # --- MAJ depuis l'extérieur (reception d'un update) ---

    def setKamas(self, kamas_m: int, do_flash: bool = True):
        """Met à jour la valeur affichée (champ Kamas + €)."""
        kamas_m = int(kamas_m)
        if self._current_kamas() == kamas_m:
            return
        # MAJ champ et colonne €
        self.edit_kamas.setText(str(kamas_m))
        self.lbl_value.setText(self._fmt_value(kamas_m))
        if do_flash:
            self.flash()

    def flash(self, duration_ms: int = 1000):
        """Petit flash blanc (1s) sur la ligne (type 'bombe flash')."""
        overlay = QWidget(self)
        overlay.setAttribute(Qt.WA_TransparentForMouseEvents, True)
        overlay.setGeometry(self.rect())
        overlay.setStyleSheet("background:#ffffff; border-radius:8px;")
        effect = QGraphicsOpacityEffect(overlay)
        overlay.setGraphicsEffect(effect)
        overlay.show()

        anim = QPropertyAnimation(effect, b"opacity", overlay)
        anim.setDuration(duration_ms)
        anim.setStartValue(0.9)
        anim.setEndValue(0.0)
        anim.setEasingCurve(QEasingCurve.OutCubic)

        # Nettoyage de l'overlay en fin d'anim
        def _cleanup():
            overlay.hide()
            overlay.deleteLater()

        anim.finished.connect(_cleanup)
        anim.start(QPropertyAnimation.DeleteWhenStopped)


class RevenueKindDialog(QDialog):
    """Éditeur des comptes TS / Métier (une ligne par serveur)."""

    def __init__(self, parent, kind: str, servers_ref: dict, holdings: dict):
        super().__init__(parent)
        self.setWindowTitle(f"Détail {kind}")
        self.setMinimumSize(500, 540)
        self.kind = kind
        self.servers_ref = servers_ref  # {"Imagiro":{"TS":..,"M":..}, ...}
        self.holdings = holdings  # {"Imagiro": 152, ...} en millions

        # mêmes largeurs que dans la row
        KAMAS_COL_W = 60
        EUROS_COL_W = 110
        RESET_COL_W = 58

        root = QVBoxLayout(self)
        root.setContentsMargins(8, 8, 8, 8)
        root.setSpacing(6)

        # ---------- Panel "Détail" ----------
        grp = QGroupBox("Détail")
        grp_v = QVBoxLayout(grp)
        grp_v.setContentsMargins(8, 8, 8, 8)
        grp_v.setSpacing(6)

        # En-tête : Serveur | (vide, aligné reset) | Kamas | Euros
        header = QWidget()
        header.setObjectName("StaticCard")
        header.setAttribute(Qt.WA_StyledBackground, True)
        h = QHBoxLayout(header)
        h.setContentsMargins(8, 6, 8, 6)
        h.setSpacing(8)

        lbl_srv = QLabel("Serveur")
        lbl_srv.setStyleSheet("font-weight:700;")

        # Espace réservé sous les boutons Reset (pas de titre de colonne)
        reset_head_holder = QWidget()
        reset_head_holder.setFixedWidth(RESET_COL_W)

        lbl_km = QLabel("Kamas")
        lbl_km.setStyleSheet("font-weight:700;")
        lbl_km.setAlignment(Qt.AlignCenter)
        km_head_holder = QWidget()
        km_head_holder.setFixedWidth(KAMAS_COL_W)
        km_head_lay = QHBoxLayout(km_head_holder)
        km_head_lay.setContentsMargins(0, 0, 0, 0)
        km_head_lay.setSpacing(0)
        km_head_lay.addWidget(lbl_km, 1, Qt.AlignCenter)

        lbl_eur = QLabel("Euros")
        lbl_eur.setStyleSheet("font-weight:700;")
        lbl_eur.setAlignment(Qt.AlignRight | Qt.AlignVCenter)
        eur_head_holder = QWidget()
        eur_head_holder.setFixedWidth(EUROS_COL_W)
        eur_head_lay = QHBoxLayout(eur_head_holder)
        eur_head_lay.setContentsMargins(0, 0, 0, 0)
        eur_head_lay.setSpacing(0)
        eur_head_lay.addWidget(lbl_eur, 1, Qt.AlignRight | Qt.AlignVCenter)

        h.addWidget(lbl_srv, 1)
        h.addWidget(reset_head_holder, 0)
        h.addWidget(km_head_holder, 0)
        h.addWidget(eur_head_holder, 0)
        grp_v.addWidget(header, 0)

        # Liste
        self.list = QListWidget()
        self.list.setSelectionMode(QAbstractItemView.NoSelection)
        self.list.setFrameShape(QListWidget.NoFrame)
        self.list.setFocusPolicy(
            Qt.ClickFocus
        )  # <-- AJOUT : la liste peut prendre le focus au clic
        self.list.viewport().installEventFilter(self)
        self.list.setItemDelegate(NoFocusDelegate(self.list))
        self.list.setSpacing(0)
        grp_v.addWidget(self.list, 1)

        root.addWidget(grp, 1)

        self._rows_by_server = {}

        # Remplir
        for srv in iter_servers_in_display_order(self.servers_ref.keys()):
            ref = self.servers_ref.get(srv)
            price = float(ref) if isinstance(ref, (int, float, str)) else 0.0
            kamas = int(self.holdings.get(srv, 0))
            item = QListWidgetItem()
            item.setSizeHint(QSize(10, 30))
            row = RevenueKindRow(srv, price, kamas)
            row.valueChanged.connect(self._on_row_changed)
            self.list.addItem(item)
            self.list.setItemWidget(item, row)
            self._rows_by_server[srv] = row

        # Pied : Reset All + fermer
        btn_reset_all = QPushButton("Reset All")
        btn_reset_all.setStyleSheet(_REVENUE_RESET_ALL_BTN_STYLE)
        btn_reset_all.setAutoDefault(False)
        btn_reset_all.setDefault(False)
        btn_reset_all.setToolTip("Remettre à 0 les kamas pour tous les serveurs")
        btn_reset_all.setFixedHeight(30)
        btn_reset_all.setCursor(Qt.PointingHandCursor)
        btn_reset_all.clicked.connect(self._on_reset_all)

        btn_close = QPushButton("Fermer")
        btn_close.setAutoDefault(False)
        btn_close.setDefault(False)
        btn_close.clicked.connect(self.accept)
        btn_close.setFixedHeight(32)

        footer = QHBoxLayout()
        footer.addStretch(1)
        footer.addWidget(btn_reset_all)
        footer.addWidget(btn_close)
        root.addLayout(footer)

        # Pas de focus initial sur la 1ère ligne
        self.setFocusPolicy(Qt.NoFocus)
        self.list.setCurrentRow(-1)

        # Écoute les mises à jour globales des revenus
        try:
            bus.revenue_updated.connect(self._on_bus_revenue_updated)
        except Exception:
            pass

        # Sécurité : aucun bouton ne doit être « défaut » pour Entrée (footers déjà False).
        for _b in self.findChildren(QPushButton):
            _b.setAutoDefault(False)
            _b.setDefault(False)

    def _on_reset_all(self):
        """Remet à 0 les kamas pour chaque serveur (type TS ou M courant)."""
        try:
            if not any(
                row._current_kamas() != 0 for row in self._rows_by_server.values()
            ):
                return
        except Exception:
            pass
        kind_lbl = "Métier" if self.kind == "M" else "TS"
        dlg = QDialog(self)
        dlg.setWindowTitle("Tout remettre à zéro")
        dlg.setModal(True)
        root = QVBoxLayout(dlg)
        root.setContentsMargins(16, 16, 16, 16)
        root.setSpacing(14)
        lbl = QLabel(
            f"Remettre à 0 les kamas de tous les serveurs pour le compte « {kind_lbl} » ?\n\n"
            "Cette action est immédiate et enregistrée sur le disque."
        )
        lbl.setWordWrap(True)
        root.addWidget(lbl)
        row_btn = QHBoxLayout()
        cancel_btn = QPushButton("Cancel")
        confirm_btn = QPushButton("Confirm")
        cancel_btn.setStyleSheet(
            "QPushButton { background-color: #dc2626; color: #fef2f2; border: none; "
            "border-radius: 8px; padding: 8px 18px; font-weight: 600; min-width: 88px; }"
            "QPushButton:hover { background-color: #ef4444; }"
        )
        confirm_btn.setStyleSheet(
            "QPushButton { background-color: #15803d; color: #ecfdf5; border: none; "
            "border-radius: 8px; padding: 8px 18px; font-weight: 600; min-width: 88px; }"
            "QPushButton:hover { background-color: #16a34a; }"
        )
        for _btn in (cancel_btn, confirm_btn):
            _btn.setAutoDefault(False)
            _btn.setDefault(False)
        cancel_btn.setDefault(True)
        # Ordre fixe L→R : Cancel (gauche) … Confirm (droite)
        row_btn.addWidget(cancel_btn)
        row_btn.addStretch(1)
        row_btn.addWidget(confirm_btn)
        root.addLayout(row_btn)
        cancel_btn.clicked.connect(dlg.reject)
        confirm_btn.clicked.connect(dlg.accept)
        if dlg.exec() != QDialog.DialogCode.Accepted:
            return

        changed = False
        for srv, row in self._rows_by_server.items():
            try:
                if row._current_kamas() == 0:
                    continue
                row.setKamas(0, do_flash=False)
                self.holdings[srv] = 0
                changed = True
                try:
                    _append_kamas_history_event(self.kind, srv, 0)
                except Exception:
                    pass
            except Exception:
                continue
        if not changed:
            return
        try:
            with _revenue_lock:
                _revenue_data["last_player_update_ts"] = time.time()
        except Exception:
            pass
        try:
            _persist_holdings_to_disk()
        except Exception:
            pass
        try:
            bus.revenue_updated.emit()
        except Exception:
            pass

    def _on_bus_revenue_updated(self):
        """Quand un update arrive, on recharge les holdings et on met à jour les lignes avec un flash."""
        try:
            with _revenue_lock:
                # holdings de ce kind uniquement
                holdings_all = _revenue_data.get("holdings", {})
                holdings_kind = (
                    holdings_all.get(self.kind, {})
                    if isinstance(holdings_all, dict)
                    else {}
                )
        except Exception:
            holdings_kind = {}

        # Applique sur les lignes affichées
        for srv, row in self._rows_by_server.items():
            try:
                if row.edit_kamas.hasFocus():
                    continue
                new_kamas = int(holdings_kind.get(srv, 0))
                row.setKamas(new_kamas, do_flash=True)
            except Exception:
                continue

    def closeEvent(self, e):
        try:
            bus.revenue_updated.disconnect(self._on_bus_revenue_updated)
        except Exception:
            pass
        return super().closeEvent(e)

    def _on_row_changed(self, server: str, new_kamas: int):
        """Saisie manuelle, Reset ligne : MAJ store global + holdings.json + bus."""
        try:
            v = int(new_kamas)
        except Exception:
            v = 0
        try:
            with _revenue_lock:
                _revenue_data.setdefault("holdings", {"TS": {}, "M": {}})
                hm = _revenue_data["holdings"].setdefault(self.kind, {})
                prev_v = hm.get(server)
                try:
                    prev_int = int(prev_v) if prev_v is not None else None
                except Exception:
                    prev_int = None
                if prev_int is not None and prev_int == v:
                    return
                hm[server] = v
                _revenue_data["last_player_update_ts"] = time.time()
        except Exception:
            try:
                prev_v = self.holdings.get(server)
                try:
                    prev_int = int(prev_v) if prev_v is not None else None
                except Exception:
                    prev_int = None
                if prev_int is not None and prev_int == v:
                    return
                self.holdings[server] = v
            except Exception:
                return
        try:
            _append_kamas_history_event(self.kind, server, v)
        except Exception:
            pass
        try:
            _persist_holdings_to_disk()
        except Exception:
            pass
        try:
            bus.revenue_updated.emit()
        except Exception:
            pass

    def showEvent(self, e):
        super().showEvent(e)
        # Enlève tout focus automatique que Qt pourrait mettre
        QTimer.singleShot(0, lambda: self.setFocus(Qt.FocusReason.NoFocusReason))

    def eventFilter(self, obj, ev):
        # Si on clique dans le "fond" de la liste, on lui donne le focus
        if obj is self.list.viewport() and ev.type() == QEvent.MouseButtonPress:
            self.list.setFocus()
        return super().eventFilter(obj, ev)

    def mousePressEvent(self, e):
        # Tout clic sur le fond du dialog enlève le focus à l’éditeur courant
        self.setFocus()
        super().mousePressEvent(e)


class RevenueDialog(QDialog):
    def __init__(self, parent, revenue_data: dict):
        super().__init__(parent)
        self.setWindowTitle("€ générés - Détails")
        self.setMinimumSize(780, 420)

        root = QHBoxLayout(self)
        root.setContentsMargins(8, 8, 8, 8)
        root.setSpacing(8)

        # --------- GAUCHE : grille multi-sources + Refresh -----------
        left_group = QGroupBox("Prix de référence")
        left_v = QVBoxLayout(left_group)
        left_v.setContentsMargins(8, 8, 8, 8)
        left_v.setSpacing(8)

        ctrl_label_style = "color:#9aa4b2; font-size:12px;"

        devise_row = QHBoxLayout()
        devise_row.setSpacing(8)
        lbl_devise = QLabel("Devise")
        lbl_devise.setFixedWidth(72)
        lbl_devise.setStyleSheet(ctrl_label_style)
        devise_row.addWidget(lbl_devise, 0)
        self.cmb_currency = QComboBox()
        for key in PRICE_CURRENCIES:
            self.cmb_currency.addItem(PRICE_CURRENCY_UI_LABELS[key], key)
        _configure_currency_combo(self.cmb_currency)
        try:
            with _revenue_lock:
                saved_cur = _revenue_data.get("price_currency", DEFAULT_PRICE_CURRENCY)
        except Exception:
            saved_cur = DEFAULT_PRICE_CURRENCY
        cur_idx = (
            PRICE_CURRENCIES.index(saved_cur) if saved_cur in PRICE_CURRENCIES else 0
        )
        self.cmb_currency.blockSignals(True)
        self.cmb_currency.setCurrentIndex(cur_idx)
        self.cmb_currency.blockSignals(False)
        self.cmb_currency.currentIndexChanged.connect(self._on_currency_changed)
        devise_row.addWidget(self.cmb_currency, 0, Qt.AlignLeft | Qt.AlignVCenter)
        devise_row.addStretch(1)
        left_v.addLayout(devise_row, 0)

        display_row = QHBoxLayout()
        display_row.setSpacing(8)
        lbl_display = QLabel("Affichage")
        lbl_display.setFixedWidth(72)
        lbl_display.setStyleSheet(ctrl_label_style)
        display_row.addWidget(lbl_display, 0)
        self.chk_holdings_value = QCheckBox("Unitaire / Total")
        self.chk_holdings_value.setCursor(Qt.PointingHandCursor)
        self.chk_holdings_value.setToolTip(
            "Coché : valeur totale de vos kamas (TS + Métier) pour chaque site.\n"
            "Décoché : prix par million affiché pour chaque site."
        )
        try:
            with _revenue_lock:
                saved_mode = _revenue_data.get(
                    "price_display_mode", DEFAULT_PRICE_DISPLAY_MODE
                )
        except Exception:
            saved_mode = DEFAULT_PRICE_DISPLAY_MODE
        self.chk_holdings_value.blockSignals(True)
        self.chk_holdings_value.setChecked(saved_mode == PRICE_DISPLAY_HOLDINGS)
        self.chk_holdings_value.blockSignals(False)
        self.chk_holdings_value.toggled.connect(self._on_display_mode_toggled)
        display_row.addWidget(self.chk_holdings_value, 1)
        left_v.addLayout(display_row, 0)

        self.price_grid = ReferencePriceGrid()
        self.price_grid.setSizePolicy(QSizePolicy.Expanding, QSizePolicy.Fixed)
        left_v.addWidget(self.price_grid, 0)
        # --- Bouton Refresh ---
        self.btn_refresh_prices = QPushButton("Refresh")
        self.btn_refresh_prices.setCursor(Qt.PointingHandCursor)
        self.btn_refresh_prices.setFixedHeight(24)
        self.btn_refresh_prices.clicked.connect(
            self.on_refresh_prices
        )  # handler vide pour l'instant

        left_v.addWidget(self.btn_refresh_prices, 0)
        # Label d’état du dernier scraping
        self.lbl_fetch_status = QLabel("")
        self.lbl_fetch_status.setStyleSheet("color:#9aa4b2; font-size:12px;")
        left_v.addWidget(self.lbl_fetch_status, 0)

        # Affiche la dernière MAJ si elle existe
        try:
            with _revenue_lock:
                ts0 = _revenue_data.get("last_scrape_ts", 0)
            when0 = (
                datetime.fromtimestamp(ts0).strftime("%d/%m/%Y %H:%M") if ts0 else "-"
            )
        except Exception:
            when0 = "-"
        self._set_fetch_status(f"Last update : {when0}", "neutral")

        root.addWidget(left_group, 2)

        # --------- DROITE : Panel "Revenus" avec deux widgets bleus cliquables -------
        right_group = QGroupBox("Revenus")
        right_v = QVBoxLayout(right_group)
        right_v.setContentsMargins(8, 24, 8, 8)
        right_v.setSpacing(10)

        self.card_ts = BlueClickableCard("TS", 0.0)
        self.card_metier = BlueClickableCard("Métier", 0.0)

        right_v.addWidget(self.card_ts)
        right_v.addWidget(self.card_metier)
        right_v.addStretch(1)

        root.addWidget(right_group, 1)

        bus.prices_fetch_finished.connect(self._on_prices_fetch_finished)
        bus.revenue_updated.connect(self._on_bus_revenue_updated)

        # ----- Données & remplissage -----
        self.data = revenue_data or {}
        self.data.setdefault("price_currency", _current_price_currency(self.data))
        self.data.setdefault(
            "price_display_mode", _current_price_display_mode(self.data)
        )
        self.data["servers"] = _servers_eur_for_holdings(self.data)
        servers = self.data.get("servers") or {}
        server_order = list(iter_servers_in_display_order(servers.keys()))
        if not server_order:
            server_order = list(SERVER_KAMAS_DISPLAY_ORDER)

        # --- holdings: millions de kamas par serveur et par type ---
        # structure: self.data["holdings"] = {"TS":{srv:int}, "M":{srv:int}}
        holds = self.data.setdefault("holdings", {"TS": {}, "M": {}})
        servers_all = list(
            iter_servers_in_display_order((self.data.get("servers") or {}).keys())
        )
        for kind in ("TS", "M"):
            for srv in servers_all:
                holds[kind].setdefault(srv, 0)

        self._server_order = server_order
        self._populate_price_grid()

        self._apply_price_grid_styles()

        # Totaux
        self._recompute_totals()

        # Click -> détail
        self.card_ts.clicked.connect(lambda: self._open_kind_editor("TS"))
        self.card_metier.clicked.connect(lambda: self._open_kind_editor("M"))

    def closeEvent(self, e):
        try:
            bus.revenue_updated.disconnect(self._on_bus_revenue_updated)
        except Exception:
            pass
        return super().closeEvent(e)

    def _status_by_source_snapshot(self) -> Dict[str, Dict[str, str]]:
        try:
            with _revenue_lock:
                status_by_source = dict(_revenue_data.get("status_by_source") or {})
                if not status_by_source:
                    legacy = _revenue_data.get("status", {}) or {}
                    if legacy:
                        status_by_source = {PRIMARY_PRICE_SOURCE: legacy}
                return status_by_source
        except Exception:
            return {}

    def _apply_price_grid_styles(self):
        try:
            sources = _price_sources_for_ui(self.data)
            self.price_grid.update_prices(
                sources,
                currency=_current_price_currency(self.data),
                holdings=self.data.get("holdings") or {"TS": {}, "M": {}},
                status_by_source=self._status_by_source_snapshot(),
                display_mode=_current_price_display_mode(self.data),
            )
        except Exception:
            pass

    def _on_bus_revenue_updated(self):
        """Recalcule les totaux TS/Métier dans ce dialog quand holdings/prix changent."""
        try:
            data = self.data  # alias local
            servers = _servers_eur_for_holdings(data)
            holds = data.get("holdings") or {"TS": {}, "M": {}}

            total_ts = 0.0
            total_metier = 0.0
            for srv, price in servers.items():
                p = float(price)
                total_ts += int(holds.get("TS", {}).get(srv, 0)) * p
                total_metier += int(holds.get("M", {}).get(srv, 0)) * p

            try:
                self._refresh_price_grid_from_store()
            except Exception:
                pass

            self.card_ts.setAmount(total_ts)
            self.card_metier.setAmount(total_metier)
        except Exception:
            pass

            # MAJ des montants affichés à gauche

    # def closeEvent(self, e):
    #     try:
    #         bus.revenue_updated.disconnect(self._on_bus_revenue_updated)
    #     except Exception:
    #         pass
    #     super().closeEvent(e)

    def _current_currency(self) -> str:
        try:
            key = self.cmb_currency.currentData()
        except Exception:
            key = None
        return key if key in PRICE_CURRENCIES else _current_price_currency(self.data)

    def _on_currency_changed(self, _index: int = 0):
        cur = self._current_currency()
        self.data["price_currency"] = cur
        try:
            with _revenue_lock:
                _revenue_data["price_currency"] = cur
        except Exception:
            pass
        self._apply_price_grid_styles()

    def _on_display_mode_toggled(self, checked: bool):
        mode = PRICE_DISPLAY_HOLDINGS if checked else PRICE_DISPLAY_UNIT
        self.data["price_display_mode"] = mode
        try:
            with _revenue_lock:
                _revenue_data["price_display_mode"] = mode
        except Exception:
            pass
        self._apply_price_grid_styles()

    def _populate_price_grid(self):
        """Construit la grille serveur × sources de prix."""
        sources = _price_sources_for_ui(self.data)
        source_labels = _price_source_labels_from_data(self.data)
        if not source_labels:
            source_labels = list(sources.keys())
        self.price_grid.rebuild(
            self._server_order,
            source_labels,
            sources,
            currency=_current_price_currency(self.data),
            holdings=self.data.get("holdings") or {"TS": {}, "M": {}},
            status_by_source=self._status_by_source_snapshot(),
            display_mode=_current_price_display_mode(self.data),
        )

    def _refresh_price_grid_from_store(self):
        """Met à jour les prix depuis le store global."""
        try:
            with _revenue_lock:
                snap = {
                    "price_sources": dict(_revenue_data.get("price_sources") or {}),
                    "servers": dict(_revenue_data.get("servers") or {}),
                }
        except Exception:
            snap = {"price_sources": {}, "servers": {}}

        self.data["price_sources"] = snap["price_sources"]
        self.data["servers"] = _servers_eur_for_holdings(self.data)

        sources = _price_sources_for_ui(self.data)
        source_labels = _price_source_labels_from_data(self.data)
        if self.price_grid.source_labels() != source_labels:
            self._populate_price_grid()
            return

        self.price_grid.update_prices(
            sources,
            currency=_current_price_currency(self.data),
            holdings=self.data.get("holdings") or {"TS": {}, "M": {}},
            status_by_source=self._status_by_source_snapshot(),
        )

    def on_refresh_prices(self):
        """Bouton 'Refresh les prix' -> lance le fetch asynchrone et actualise l'UI."""
        try:
            # Bloque le bouton + change son texte
            self.btn_refresh_prices.setEnabled(False)
            self.btn_refresh_prices.setText("Refresh en cours …")
            # Affiche un statut neutre pendant le fetch
            self._set_fetch_status("Refresh en cours …", "neutral")

            def _done():
                # Re-active le bouton et remet le texte dans le thread UI
                QTimer.singleShot(
                    0,
                    lambda: (
                        self.btn_refresh_prices.setEnabled(True),
                        self.btn_refresh_prices.setText("Refresh"),
                    ),
                )

            fetch_reference_prices_async(on_done=_done)
        except Exception:
            self.btn_refresh_prices.setEnabled(True)
            self.btn_refresh_prices.setText("Refresh")

    def _recompute_totals(self):
        """Total € = Σ holdings[s] × prix_moyen_EUR(s) ; prix = moyenne EUR des sites scrapés."""
        servers = _servers_eur_for_holdings(self.data)
        holds = self.data.get("holdings") or {"TS": {}, "M": {}}

        total_ts = 0.0
        total_metier = 0.0
        for srv in iter_servers_in_display_order(servers.keys()):
            p = float(servers.get(srv, 0.0))
            total_ts += int(holds.get("TS", {}).get(srv, 0)) * p
            total_metier += int(holds.get("M", {}).get(srv, 0)) * p

        self.card_ts.setAmount(total_ts)
        self.card_metier.setAmount(total_metier)

    def _open_kind_editor(self, kind: str):
        servers_ref = _servers_eur_for_holdings(self.data)
        holds = (self.data.get("holdings") or {}).setdefault(kind, {})
        for srv in iter_servers_in_display_order(servers_ref.keys()):
            holds.setdefault(srv, 0)

        dlg = RevenueKindDialog(self, kind, servers_ref, holds)  # <-- ok: float
        dlg.exec()
        self._recompute_totals()

    def _set_fetch_status(self, text: str, state: str):
        """state in {'ok','err','neutral'}"""
        color = {"ok": "#22c55e", "err": "#f97316", "neutral": "#9aa4b2"}.get(
            state, "#9aa4b2"
        )
        self.lbl_fetch_status.setText(text)
        self.lbl_fetch_status.setStyleSheet(f"color:{color}; font-size:12px;")

    def _on_prices_fetch_finished(self, success: bool, count: int, err: str):
        # Exécutons la MAJ dans le thread UI
        def _apply():

            # Toujours remettre le bouton dans un état normal à la fin du fetch
            try:
                self.btn_refresh_prices.setEnabled(True)
                self.btn_refresh_prices.setText("Refresh")
            except Exception:
                pass

            if success:
                # 1) Récupérer ts et servers une seule fois (thread-safe)
                try:
                    with _revenue_lock:
                        ts = _revenue_data.get("last_scrape_ts", 0)
                        servers = dict(_revenue_data.get("servers", {}))
                except Exception:
                    ts = 0
                    servers = {}

                # 2) Formatter la date/heure
                try:
                    when = (
                        datetime.fromtimestamp(ts).strftime("%d/%m/%Y %H:%M")
                        if ts
                        else "-"
                    )
                except Exception:
                    when = "-"

                # 3) Afficher le label AVEC la date/heure ✅
                self._set_fetch_status(f"Last update : {when}", "neutral")

                # 4) Mettre à jour le tableau multi-sources
                try:
                    self.data["servers"] = servers
                    with _revenue_lock:
                        self.data["price_sources"] = dict(
                            _revenue_data.get("price_sources") or {}
                        )
                    self._refresh_price_grid_from_store()
                except Exception:
                    pass
            else:
                self._set_fetch_status(f"Échec du scraping : {err or 'inconnu'}", "err")

            # 6) Recalcule les totaux TS/Métier
            try:
                self._recompute_totals()
            except Exception:
                pass

        QTimer.singleShot(0, _apply)

    def closeEvent(self, e):
        try:
            bus.prices_fetch_finished.disconnect(self._on_prices_fetch_finished)
        except Exception:
            pass
        # si tu avais connecté bus.revenue_updated → déconnecte-le ici aussi
        try:
            bus.revenue_updated.disconnect(self._on_bus_revenue_updated)
        except Exception:
            pass
        return super().closeEvent(e)


class CustomButtonDialog(QDialog):
    """Dialogue pour ajouter ou modifier un bouton programmable."""

    def __init__(
        self,
        parent=None,
        title="",
        close_keywords="",
        open_keywords="",
        is_edit=False,
        button_id=None,
    ):
        super().__init__(parent)
        self.button_id = button_id
        self.is_edit = is_edit
        self.setWindowTitle("Modifier un bouton" if is_edit else "Ajouter un bouton")
        self.setMinimumWidth(500)

        layout = QVBoxLayout(self)
        layout.setSpacing(12)
        layout.setContentsMargins(16, 16, 16, 16)

        # Titre
        title_label = QLabel("Titre du bouton :")
        self.title_edit = QLineEdit()
        # self.title_edit.setPlaceholderText("Ex: Vidage rapide (peut être vide)")
        self.title_edit.setText(title)
        self.title_edit.setMaxLength(50)

        # Fermer
        close_label = QLabel("Fermer :")
        self.close_edit = QLineEdit()
        # self.close_edit.setPlaceholderText(
        #     "Ex: Metiers,Halouf (mots-clés séparés par des virgules)"
        # )
        self.close_edit.setText(close_keywords)

        # Lancer
        open_label = QLabel("Lancer :")
        self.open_edit = QLineEdit()
        # self.open_edit.setPlaceholderText(
        #     "Ex: Vidage (mots-clés séparés par des virgules)"
        # )
        self.open_edit.setText(open_keywords)

        # Boutons
        btn_layout = QHBoxLayout()
        if is_edit:
            btn_delete = QPushButton("🗑️ Supprimer")
            btn_delete.setStyleSheet(
                "QPushButton { background-color: #ef4444; } QPushButton:hover { background-color: #dc2626; }"
            )
            btn_delete.clicked.connect(self.on_delete)
            btn_layout.addWidget(btn_delete)
        btn_layout.addStretch()
        btn_ok = QPushButton("OK")
        btn_cancel = QPushButton("Annuler")
        btn_ok.clicked.connect(self.accept)
        btn_cancel.clicked.connect(self.reject)
        btn_layout.addWidget(btn_ok)
        btn_layout.addWidget(btn_cancel)

        layout.addWidget(title_label)
        layout.addWidget(self.title_edit)
        layout.addWidget(close_label)
        layout.addWidget(self.close_edit)
        layout.addWidget(open_label)
        layout.addWidget(self.open_edit)
        layout.addLayout(btn_layout)

        # Focus sur le titre
        self.title_edit.setFocus()

    def on_delete(self):
        """Supprime le bouton."""
        self.delete_requested = True
        self.reject()

    def get_title(self) -> str:
        return self.title_edit.text().strip()

    def get_close_keywords(self) -> str:
        return self.close_edit.text().strip()

    def get_open_keywords(self) -> str:
        return self.open_edit.text().strip()

    def get_code(self) -> str:
        """Génère le code à partir des champs séparés."""
        lines = []
        close = self.get_close_keywords()
        open_kw = self.get_open_keywords()
        if close:
            lines.append(f"close : {close}")
        if open_kw:
            lines.append(f"open : {open_kw}")
        return "\n".join(lines)


class CollapsibleGroupBox(QWidget):
    """QGroupBox réductible avec bouton collapse/expand."""

    toggle = Signal()  # Signal émis lors du toggle

    def __init__(self, title: str, parent=None):
        super().__init__(parent)
        self._expanded = True

        # Définir un objectName pour le style CSS
        self.setObjectName("CollapsibleGroupBox")
        # Forcer le rendu du background
        self.setAttribute(Qt.WA_StyledBackground, True)

        # Définir le fond et la bordure directement via la palette
        from PySide6.QtGui import QPalette, QColor

        palette = self.palette()
        palette.setColor(self.backgroundRole(), QColor("#1e293b"))
        self.setPalette(palette)
        self.setAutoFillBackground(True)

        # Style du widget principal avec cadre harmonisé et fond bleu sobre
        # + style pour rendre transparents les widgets enfants
        self.setStyleSheet(
            "QWidget#CollapsibleGroupBox { "
            "background-color: #1e293b; "
            "border: 1px solid #334155; "
            "border-radius: 10px; "
            "} "
            "QWidget#CollapsibleGroupBox QCheckBox { "
            "background-color: transparent; "
            "spacing: 8px; "
            "color: #e5e7eb; "
            "} "
            "QWidget#CollapsibleGroupBox QCheckBox::indicator { "
            "width: 18px; "
            "height: 18px; "
            "border: 2px solid rgba(255,255,255,0.4); "
            "border-radius: 4px; "
            "background-color: rgba(15,23,42,0.8); "
            "} "
            "QWidget#CollapsibleGroupBox QCheckBox::indicator:hover { "
            "border: 2px solid rgba(59,130,246,0.9); "
            "background-color: rgba(37,99,235,0.3); "
            "} "
            "QWidget#CollapsibleGroupBox QCheckBox::indicator:checked { "
            "background-color: #2563eb; "
            "border: 2px solid #3b82f6; "
            "} "
            "QWidget#CollapsibleGroupBox QCheckBox::indicator:checked:hover { "
            "background-color: #3b82f6; "
            "border: 2px solid #60a5fa; "
            "} "
            "QWidget#CollapsibleGroupBox QPushButton { "
            "background-color: #2563eb; "
            "border: none; "
            "border-radius: 8px; "
            "padding: 6px 12px; "
            "font-weight: 600; "
            "} "
            "QWidget#CollapsibleGroupBox QPushButton:hover { "
            "background-color: #3b82f6; "
            "} "
            "QWidget#CollapsibleGroupBox QPushButton:pressed { "
            "background-color: #1e40af; "
            "} "
            "QWidget#CollapsibleGroupBox QLabel { "
            "background-color: transparent; "
            "} "
            "QWidget#CollapsibleGroupBox QSpinBox { "
            "background-color: transparent; "
            "border: 1px solid rgba(255,255,255,0.2); "
            "}"
        )

        # Layout principal
        main_layout = QVBoxLayout(self)
        main_layout.setContentsMargins(0, 0, 0, 0)
        main_layout.setSpacing(0)

        # Header avec titre et bouton (cliquable)
        self._header = QWidget()
        self._header.setFixedHeight(36)
        self._header.setCursor(Qt.PointingHandCursor)
        self._header.setStyleSheet(
            "QWidget { background-color:transparent; border:none; }"
        )
        # Rendre le header cliquable
        self._header.mousePressEvent = self._on_header_clicked

        header_layout = QHBoxLayout(self._header)
        header_layout.setContentsMargins(12, 8, 12, 8)
        header_layout.setSpacing(8)

        self._toggle_btn = QPushButton("▼")
        self._toggle_btn.setFixedSize(22, 22)
        self._toggle_btn.setCursor(Qt.PointingHandCursor)
        self._toggle_btn.setStyleSheet(
            "QPushButton { "
            "border:none; "
            "background:transparent; "
            "font-size:14px; "
            "color:#93c5fd; "
            "font-weight:bold; "
            "padding:0px; "
            "text-align:center; "
            "} "
            "QPushButton:hover { color:#60a5fa; }"
        )
        self._toggle_btn.clicked.connect(self._on_toggle_clicked)

        self._title_label = QLabel(title)
        self._title_label.setStyleSheet(
            "QLabel { "
            "font-weight:600; "
            "color:#93c5fd; "
            "background:transparent; "
            "}"
        )
        self._title_label.setCursor(Qt.PointingHandCursor)
        # Rendre le label cliquable aussi
        self._title_label.mousePressEvent = self._on_header_clicked

        header_layout.addWidget(self._toggle_btn)
        header_layout.addWidget(self._title_label)
        header_layout.addStretch()

        main_layout.addWidget(self._header)

        # QGroupBox pour le contenu (style cohérent avec l'application)
        self._group_box = QGroupBox()
        self._group_box.setStyleSheet(
            "QGroupBox { "
            "background-color:transparent; "
            "border:none; "
            "border-radius:0px; "
            "margin-top:0px; "
            "padding:0px; "
            "}"
        )
        self._content_layout = QVBoxLayout(self._group_box)
        self._content_layout.setContentsMargins(10, 4, 10, 10)
        self._content_layout.setSpacing(8)

        main_layout.addWidget(self._group_box)

    def _on_header_clicked(self, event):
        """Gère le clic sur le header (titre ou zone vide)."""
        self._on_toggle_clicked()

    def _on_toggle_clicked(self):
        """Gère le clic sur le bouton toggle."""
        self.toggle_state()
        self.toggle.emit()

    def toggle_state(self):
        """Bascule l'état expanded/collapsed."""
        self._expanded = not self._expanded
        self._group_box.setVisible(self._expanded)
        self._toggle_btn.setText("▼" if self._expanded else "▶")

    def setExpanded(self, expanded: bool):
        """Définit l'état expanded/collapsed."""
        if self._expanded != expanded:
            self.toggle_state()

    def isExpanded(self) -> bool:
        """Retourne True si le groupe est étendu."""
        return self._expanded

    def addWidget(self, widget: QWidget):
        """Ajoute un widget au contenu."""
        self._content_layout.addWidget(widget)

    def addLayout(self, layout: QVBoxLayout | QHBoxLayout | QFormLayout | QGridLayout):
        """Ajoute un layout au contenu."""
        self._content_layout.addLayout(layout)

    def addStretch(self, stretch: int = 0):
        """Ajoute un stretch au contenu."""
        self._content_layout.addStretch(stretch)


class OrphanCleanupResultDialog(QDialog):
    """Résultats du Clean orphelins — liste scrollable + actions ciblées."""

    stale_chrome_finished = Signal(object)
    ambiguous_finished = Signal(object)
    all_chrome_finished = Signal(object)
    refresh_finished = Signal(object)

    def __init__(self, parent, report: dict):
        super().__init__(parent)
        self.setWindowTitle("Clean — processus orphelins")
        self.setMinimumSize(980, 520)
        self.resize(1040, 600)
        self._report = report if isinstance(report, dict) else {}
        self._chrome_busy = False
        self._ambiguous_busy = False
        self._all_chrome_busy = False
        self._refresh_busy = False
        self.stale_chrome_finished.connect(self._on_stale_chrome_finished)
        self.ambiguous_finished.connect(self._on_ambiguous_finished)
        self.all_chrome_finished.connect(self._on_all_chrome_finished)
        self.refresh_finished.connect(self._on_refresh_finished)

        root = QVBoxLayout(self)
        root.setContentsMargins(12, 12, 12, 12)
        root.setSpacing(10)

        self.lbl_summary = QLabel()
        self.lbl_summary.setWordWrap(True)
        self.lbl_summary.setStyleSheet("color:#93c5fd; font-weight:600;")
        root.addWidget(self.lbl_summary)

        body = QHBoxLayout()
        body.setSpacing(10)

        self.txt = QTextEdit()
        self.txt.setReadOnly(True)
        self.txt.setLineWrapMode(QTextEdit.NoWrap)
        self.txt.setHorizontalScrollBarPolicy(Qt.ScrollBarAsNeeded)
        self.txt.setStyleSheet(
            "QTextEdit {"
            " background-color:#0b1220; color:#e5e7eb;"
            " border:1px solid rgba(148,163,184,0.28); border-radius:8px;"
            " font-family: Consolas, 'Courier New', monospace; font-size:12px;"
            " padding:8px;"
            "}"
        )
        body.addWidget(self.txt, 1)

        side = QVBoxLayout()
        side.setSpacing(8)

        self.btn_refresh = QPushButton("Refresh")
        self.btn_refresh.setCursor(Qt.PointingHandCursor)
        self.btn_refresh.setMinimumWidth(130)
        self.btn_refresh.setToolTip(
            "Rescanne les process vivants et remplace toute la liste."
        )
        self.btn_refresh.clicked.connect(self._on_refresh)

        self.btn_stale_chrome = QPushButton("Clean Chrome\n> 3 min")
        self.btn_stale_chrome.setCursor(Qt.PointingHandCursor)
        self.btn_stale_chrome.setMinimumWidth(130)
        self.btn_stale_chrome.setToolTip(
            "Termine les navigateurs Chrome liés aux instances,\n"
            "ouverts depuis plus de 3 minutes (même sous une instance active)."
        )
        self.btn_stale_chrome.clicked.connect(self._on_clean_stale_chrome)

        self.btn_ambiguous = QPushButton("Clean ambiguës")
        self.btn_ambiguous.setCursor(Qt.PointingHandCursor)
        self.btn_ambiguous.setMinimumWidth(130)
        self.btn_ambiguous.setToolTip(
            "Termine les processus listés en « Ambiguës »\n"
            "(ex. Chrome sans lanceur Application_v2 confirmé)."
        )
        self.btn_ambiguous.clicked.connect(self._on_clean_ambiguous)

        self.btn_all_chrome = QPushButton("Clean tous\nChrome")
        self.btn_all_chrome.setCursor(Qt.PointingHandCursor)
        self.btn_all_chrome.setMinimumWidth(130)
        self.btn_all_chrome.setToolTip(
            "Termine TOUS les Chrome liés aux instances\n"
            "(y compris protégés) + les ambiguës.\n"
            "Ne touche pas AnkaBot / Application_v2."
        )
        self.btn_all_chrome.clicked.connect(self._on_clean_all_chrome)

        side.addWidget(self.btn_refresh, 0, Qt.AlignTop)
        side.addWidget(self.btn_stale_chrome, 0, Qt.AlignTop)
        side.addWidget(self.btn_ambiguous, 0, Qt.AlignTop)
        side.addWidget(self.btn_all_chrome, 0, Qt.AlignTop)
        side.addStretch(1)
        body.addLayout(side, 0)

        root.addLayout(body, 1)

        bottom = QHBoxLayout()
        bottom.addStretch(1)
        btn_close = QPushButton("Fermer")
        btn_close.setCursor(Qt.PointingHandCursor)
        btn_close.clicked.connect(self.accept)
        bottom.addWidget(btn_close)
        root.addLayout(bottom)

        self._apply_report(self._report)

    def _any_busy(self) -> bool:
        return (
            self._chrome_busy
            or self._ambiguous_busy
            or self._all_chrome_busy
            or self._refresh_busy
        )

    def _update_action_buttons(self):
        busy = self._any_busy()
        stale = self._report.get("stale_chrome") or []
        ambiguous = self._report.get("ambiguous") or []
        self.btn_refresh.setEnabled(not busy)
        self.btn_stale_chrome.setEnabled(bool(stale) and not busy)
        self.btn_ambiguous.setEnabled(bool(ambiguous) and not busy)
        self.btn_all_chrome.setEnabled(not busy)
        if not stale:
            self.btn_stale_chrome.setToolTip(
                "Aucun Chrome > 3 min détecté sous les instances lors du scan."
            )
        else:
            self.btn_stale_chrome.setToolTip(
                "Termine les navigateurs Chrome liés aux instances,\n"
                "ouverts depuis plus de 3 minutes (même sous une instance active)."
            )
        if not ambiguous:
            self.btn_ambiguous.setToolTip("Aucune entrée ambiguë à nettoyer.")
        else:
            self.btn_ambiguous.setToolTip(
                "Termine les processus listés en « Ambiguës »\n"
                "(ex. Chrome sans lanceur Application_v2 confirmé)."
            )

    def _apply_report(self, report: dict, header: str = ""):
        self._report = report if isinstance(report, dict) else {}
        stale = self._report.get("stale_chrome") or []
        ambiguous = self._report.get("ambiguous") or []
        self.lbl_summary.setText(
            f"Clients protégés : {self._report.get('protected_clients', 0)}    |    "
            f"Application_v2 : {self._report.get('scanned_app_v2', 0)}    |    "
            f"Chrome : {self._report.get('scanned_chrome', 0)}    |    "
            f"Chrome > 3 min : {len(stale)}    |    "
            f"Ambiguës : {len(ambiguous)}"
        )
        body = _format_orphan_cleanup_report(self._report)
        if header:
            body = header.rstrip() + "\n\n" + body
        self.txt.setPlainText(body)
        # Remonter en haut pour voir Chrome > 3 min / Ambiguës
        try:
            self.txt.verticalScrollBar().setValue(0)
        except Exception:
            pass
        self._update_action_buttons()

    def _on_refresh(self):
        if self._any_busy():
            return
        self._refresh_busy = True
        self._update_action_buttons()
        self.btn_refresh.setText("…")
        self.txt.setPlainText("Scan en cours…")

        def _worker():
            report = None
            err = None
            try:
                report = cleanup_orphan_processes()
            except Exception as e:
                err = str(e)
            self.refresh_finished.emit({"report": report, "error": err, "header": ""})

        threading.Thread(target=_worker, daemon=True).start()

    def _on_refresh_finished(self, payload):
        self._refresh_busy = False
        self._chrome_busy = False
        self._ambiguous_busy = False
        self._all_chrome_busy = False
        self.btn_refresh.setText("Refresh")
        self.btn_stale_chrome.setText("Clean Chrome\n> 3 min")
        self.btn_ambiguous.setText("Clean ambiguës")
        self.btn_all_chrome.setText("Clean tous\nChrome")
        payload = payload or {}
        err = payload.get("error")
        report = payload.get("report")
        header = payload.get("header") or ""
        if err:
            QMessageBox.warning(self, "Refresh", f"Erreur :\n{err}")
            self._update_action_buttons()
            return
        self._apply_report(report if isinstance(report, dict) else {}, header=header)

    def _on_clean_stale_chrome(self):
        if self._any_busy():
            return
        self._chrome_busy = True
        self._update_action_buttons()
        self.btn_stale_chrome.setText("Clean…")

        def _worker():
            kill_report = None
            err = None
            try:
                kill_report = cleanup_stale_chrome_processes(min_age_s=STALE_CHROME_AGE_S)
                header = (
                    "—— Clean Chrome > 3 min ——\n"
                    + _format_stale_chrome_report(kill_report or {})
                )
                time.sleep(0.25)
                report = cleanup_orphan_processes()
                self.refresh_finished.emit(
                    {"report": report, "error": None, "header": header}
                )
            except Exception as e:
                err = str(e)
                self.stale_chrome_finished.emit({"error": err})

        threading.Thread(target=_worker, daemon=True).start()

    def _on_stale_chrome_finished(self, payload):
        # Erreur uniquement (succès passe par refresh_finished)
        self._chrome_busy = False
        self.btn_stale_chrome.setText("Clean Chrome\n> 3 min")
        err = (payload or {}).get("error")
        if err:
            QMessageBox.warning(self, "Clean Chrome > 3 min", f"Erreur :\n{err}")
        self._update_action_buttons()

    def _on_clean_ambiguous(self):
        if self._any_busy():
            return
        items = list(self._report.get("ambiguous") or [])
        if not items:
            return
        self._ambiguous_busy = True
        self._update_action_buttons()
        self.btn_ambiguous.setText("Clean…")

        def _worker():
            try:
                kill_report = cleanup_ambiguous_processes(items)
                header = (
                    "—— Clean ambiguës ——\n"
                    + _format_ambiguous_cleanup_report(kill_report or {})
                )
                time.sleep(0.25)
                report = cleanup_orphan_processes()
                self.refresh_finished.emit(
                    {"report": report, "error": None, "header": header}
                )
            except Exception as e:
                self.ambiguous_finished.emit({"error": str(e)})

        threading.Thread(target=_worker, daemon=True).start()

    def _on_ambiguous_finished(self, payload):
        self._ambiguous_busy = False
        self.btn_ambiguous.setText("Clean ambiguës")
        err = (payload or {}).get("error")
        if err:
            QMessageBox.warning(self, "Clean ambiguës", f"Erreur :\n{err}")
        self._update_action_buttons()

    def _on_clean_all_chrome(self):
        if self._any_busy():
            return
        self._all_chrome_busy = True
        self._update_action_buttons()
        self.btn_all_chrome.setText("Clean…")

        def _worker():
            try:
                kill_report = cleanup_all_related_chrome_processes()
                header = (
                    "—— Clean tous Chrome ——\n"
                    + _format_all_chrome_cleanup_report(kill_report or {})
                )
                time.sleep(0.25)
                report = cleanup_orphan_processes()
                self.refresh_finished.emit(
                    {"report": report, "error": None, "header": header}
                )
            except Exception as e:
                self.all_chrome_finished.emit({"error": str(e)})

        threading.Thread(target=_worker, daemon=True).start()

    def _on_all_chrome_finished(self, payload):
        self._all_chrome_busy = False
        self.btn_all_chrome.setText("Clean tous\nChrome")
        err = (payload or {}).get("error")
        if err:
            QMessageBox.warning(self, "Clean tous Chrome", f"Erreur :\n{err}")
        self._update_action_buttons()


class HeartbeatHistoryDialog(QDialog):
    """Historique heartbeats d'une instance — refresh manuel, filtres via setHidden (pas de rebuild texte)."""

    _HB_ROW_H = 17  # hauteur fixe compacte (indépendante du thème OS)

    _HB_LIST_STYLE = """
        QListWidget#HbHistoryList {
            background-color: #0b1220;
            color: #cbd5e1;
            border: 1px solid rgba(148,163,184,0.28);
            border-radius: 8px;
            font-family: Consolas, 'Courier New', monospace;
            font-size: 12px;
            outline: 0;
        }
        QListWidget#HbHistoryList::item {
            padding: 0px 6px;
            margin: 0px;
            border: none;
            border-radius: 0px;
            min-height: 17px;
            max-height: 17px;
        }
        QListWidget#HbHistoryList::item:selected {
            background-color: rgba(37,99,235,0.35);
            color: #f8fafc;
            border-radius: 0px;
        }
        QListWidget#HbHistoryList::item:selected:!active {
            background-color: rgba(37,99,235,0.35);
            border-radius: 0px;
        }
        QListWidget#HbHistoryList::item:focus {
            outline: none;
        }
    """

    def __init__(self, parent, title: str):
        super().__init__(parent)
        self.title = title
        self.setObjectName("HeartbeatHistoryDialog")
        self.setWindowTitle(f"Heartbeats — {title}")
        self.setMinimumSize(760, 480)
        self._sub_filter_boxes: Dict[str, QCheckBox] = {}
        self._filter_subs_key: Optional[frozenset] = None
        self._building_filters = False
        self._show_all_history = False
        self._show_all_anim = None
        self._lbl_range_default_style = "color: #94a3b8; font-size: 12px;"

        root = QVBoxLayout(self)
        root.setContentsMargins(12, 12, 12, 12)
        root.setSpacing(10)

        filter_group = QGroupBox("Filtres sous-contrôleurs")
        filter_group.setObjectName("HbFilterGroup")
        filter_outer = QVBoxLayout(filter_group)
        filter_outer.setContentsMargins(8, 8, 8, 8)
        filter_outer.setSpacing(6)

        all_row = QHBoxLayout()
        self.chk_filter_all = QCheckBox("Tous")
        self.chk_filter_all.setChecked(True)
        self.chk_filter_all.setCursor(Qt.PointingHandCursor)
        self.chk_filter_all.stateChanged.connect(self._on_filter_all_changed)
        all_row.addWidget(self.chk_filter_all)
        all_row.addStretch(1)
        filter_outer.addLayout(all_row)

        self._filter_scroll = QScrollArea()
        self._filter_scroll.setWidgetResizable(True)
        self._filter_scroll.setFrameShape(QFrame.NoFrame)
        self._filter_scroll.setHorizontalScrollBarPolicy(Qt.ScrollBarAlwaysOff)
        self._filter_scroll.setMaximumHeight(72)
        self._filter_host = QWidget()
        self._filter_layout = QHBoxLayout(self._filter_host)
        self._filter_layout.setContentsMargins(0, 0, 0, 0)
        self._filter_layout.setSpacing(8)
        self._filter_layout.addStretch(1)
        self._filter_scroll.setWidget(self._filter_host)
        filter_outer.addWidget(self._filter_scroll)
        root.addWidget(filter_group)

        hist_header = QHBoxLayout()
        hist_header.setSpacing(8)
        self.lbl_range = QLabel("—")
        self.lbl_range.setObjectName("HbRangeLabel")
        self.lbl_range.setStyleSheet(self._lbl_range_default_style)
        self.btn_show_all = QPushButton("Afficher TOUT")
        self.btn_show_all.setCheckable(True)
        self.btn_show_all.setCursor(Qt.PointingHandCursor)
        self.btn_show_all.setToolTip(
            "Affiche l'intégralité de l'historique en mémoire (max 1000 lignes).\n"
            "Par défaut seules les 500 dernières sont chargées (plus léger)."
        )
        self.btn_show_all.toggled.connect(self._on_show_all_toggled)
        hist_header.addWidget(self.lbl_range, 1)
        hist_header.addWidget(self.btn_show_all, 0)
        root.addLayout(hist_header)

        self.tabs = QTabWidget()
        self.tabs.setObjectName("HbHistoryTabs")
        self.list_launch = self._make_history_list()
        self.list_session = self._make_history_list()
        self.tabs.addTab(self.list_launch, "Dernière instance")
        self.tabs.addTab(self.list_session, "All")
        root.addWidget(self.tabs, 1)

        btn_row = QHBoxLayout()
        btn_row.addStretch(1)
        self.btn_refresh = QPushButton("Actualiser")
        self.btn_clear = QPushButton("Vider l'historique")
        self.btn_clear.setObjectName("HbClearBtn")
        self.btn_close = QPushButton("Fermer")
        for b in (self.btn_refresh, self.btn_clear, self.btn_close):
            b.setCursor(Qt.PointingHandCursor)
        self.btn_clear.setToolTip(
            "Efface définitivement l'historique en mémoire (irréversible)."
        )
        self.btn_refresh.clicked.connect(self.refresh)
        self.btn_clear.clicked.connect(self.clear_history)
        self.btn_close.clicked.connect(self.close)
        btn_row.addWidget(self.btn_clear)
        btn_row.addWidget(self.btn_refresh)
        btn_row.addWidget(self.btn_close)
        root.addLayout(btn_row)

        self.setStyleSheet(
            """
            QDialog#HeartbeatHistoryDialog {
                background-color: #0f172a;
            }
            QGroupBox#HbFilterGroup {
                color: #94a3b8;
                border: 1px solid rgba(148,163,184,0.28);
                border-radius: 8px;
                margin-top: 8px;
                font-weight: 600;
            }
            QGroupBox#HbFilterGroup::title {
                subcontrol-origin: margin;
                left: 10px;
                padding: 0 4px;
            }
            QTabWidget#HbHistoryTabs::pane {
                border: 1px solid rgba(59,130,246,0.45);
                border-radius: 8px;
                background: #0b1220;
                top: -1px;
            }
            QTabWidget#HbHistoryTabs QTabBar::tab {
                background: #1e293b;
                color: #94a3b8;
                border: 1px solid rgba(148,163,184,0.22);
                border-bottom: none;
                border-top-left-radius: 6px;
                border-top-right-radius: 6px;
                padding: 5px 12px;
                margin-right: 4px;
                min-width: 0;
                font-size: 12px;
                font-weight: 600;
            }
            QTabWidget#HbHistoryTabs QTabBar::tab:selected {
                background: #2563eb;
                color: #ffffff;
                border: 1px solid #3b82f6;
                border-bottom: 2px solid #60a5fa;
            }
            QTabWidget#HbHistoryTabs QTabBar::tab:hover:!selected {
                background: #334155;
                color: #e2e8f0;
            }
            QPushButton#HbShowAllBtn:checked {
                background-color: #1d4ed8;
                border: 1px solid #60a5fa;
            }
            QPushButton#HbClearBtn {
                background-color: #dc2626;
                color: #fef2f2;
                border: none;
                border-radius: 10px;
                padding: 6px 10px;
                font-weight: 600;
            }
            QPushButton#HbClearBtn:hover {
                background-color: #ef4444;
            }
            QPushButton#HbClearBtn:pressed {
                background-color: #b91c1c;
            }
            """
            + self._HB_LIST_STYLE
        )
        self.btn_show_all.setObjectName("HbShowAllBtn")
        self.refresh()

    @staticmethod
    def _make_history_list() -> QListWidget:
        lst = QListWidget()
        lst.setObjectName("HbHistoryList")
        lst.setSelectionMode(QAbstractItemView.ExtendedSelection)
        lst.setUniformItemSizes(True)
        lst.setSpacing(0)
        lst.setHorizontalScrollBarPolicy(Qt.ScrollBarAsNeeded)
        lst.setVerticalScrollBarPolicy(Qt.ScrollBarAsNeeded)
        return lst

    def _make_list_item(self, line: HeartbeatSubLine) -> QListWidgetItem:
        it = QListWidgetItem(line.line_text)
        it.setData(Qt.UserRole, line)
        it.setSizeHint(QSize(0, self._HB_ROW_H))
        if line.is_reset:
            it.setForeground(QColor(CLR_YELLOW))
        else:
            it.setForeground(QColor(CLR_GREEN if line.is_green else CLR_RED))
        return it

    def _collect_subs_from_lines(self, lines: List[HeartbeatSubLine]) -> List[str]:
        subs: set = set()
        for ln in lines:
            if ln.is_reset:
                continue
            if ln.filter_key:
                subs.add(ln.filter_key)
        return sorted(subs, key=str.lower)

    def _sync_filter_checkboxes(self, lines: List[HeartbeatSubLine]) -> None:
        subs = self._collect_subs_from_lines(lines)
        new_key = frozenset(subs)
        if new_key == self._filter_subs_key:
            return
        self._filter_subs_key = new_key
        self._building_filters = True
        try:
            while self._filter_layout.count() > 1:
                item = self._filter_layout.takeAt(0)
                w = item.widget()
                if w:
                    w.deleteLater()
            self._sub_filter_boxes.clear()
            default_checked = self.chk_filter_all.isChecked()
            for sub in subs:
                chk = QCheckBox(sub)
                chk.setChecked(default_checked)
                chk.setCursor(Qt.PointingHandCursor)
                chk.stateChanged.connect(self._on_sub_filter_changed)
                self._sub_filter_boxes[sub] = chk
                self._filter_layout.insertWidget(self._filter_layout.count() - 1, chk)
            self.chk_filter_all.setEnabled(bool(subs))
            if not subs:
                self.chk_filter_all.setChecked(True)
        finally:
            self._building_filters = False

    def _selected_sub_filters(self) -> Optional[frozenset]:
        if self.chk_filter_all.isChecked() or not self._sub_filter_boxes:
            return None
        selected = {
            name for name, chk in self._sub_filter_boxes.items() if chk.isChecked()
        }
        return frozenset(selected) if selected else frozenset()

    def _line_visible(
        self, line: HeartbeatSubLine, allowed: Optional[frozenset]
    ) -> bool:
        if line.is_reset:
            return True
        if allowed is None:
            return True
        if not allowed:
            return False
        return line.filter_key in allowed

    def _apply_filters(self) -> None:
        if self._building_filters:
            return
        allowed = self._selected_sub_filters()
        for lst in (self.list_launch, self.list_session):
            for i in range(lst.count()):
                it = lst.item(i)
                line = it.data(Qt.UserRole)
                if isinstance(line, HeartbeatSubLine):
                    it.setHidden(not self._line_visible(line, allowed))

    def _on_sub_filter_changed(self, _state=0) -> None:
        if self._building_filters:
            return
        if self._sub_filter_boxes:
            all_checked = all(c.isChecked() for c in self._sub_filter_boxes.values())
            self._building_filters = True
            try:
                self.chk_filter_all.blockSignals(True)
                self.chk_filter_all.setChecked(all_checked)
                self.chk_filter_all.blockSignals(False)
            finally:
                self._building_filters = False
        self._apply_filters()

    def _on_filter_all_changed(self, _state) -> None:
        all_on = self.chk_filter_all.isChecked()
        self._building_filters = True
        try:
            for chk in self._sub_filter_boxes.values():
                chk.blockSignals(True)
                chk.setEnabled(True)
                chk.setChecked(all_on)
                chk.blockSignals(False)
        finally:
            self._building_filters = False
        self._apply_filters()

    def _scroll_lists_to_bottom(self) -> None:
        for lst in (self.list_launch, self.list_session):
            if lst.count() > 0:
                lst.scrollToItem(lst.item(lst.count() - 1))

    @staticmethod
    def _pick_display_lines(
        lines: List[HeartbeatSubLine], show_all: bool
    ) -> Tuple[List[HeartbeatSubLine], str]:
        total = len(lines)
        if total == 0:
            return [], "Aucune ligne en mémoire"

        if show_all or total <= HEARTBEAT_HISTORY_DISPLAY_DEFAULT:
            start = 1
            end = total
            if show_all and total > HEARTBEAT_HISTORY_DISPLAY_DEFAULT:
                text = f"1-{end} toutes les lignes ({total} au total)"
            else:
                text = f"{start}-{end} dernières lignes ({total} au total)"
            return lines, text

        chunk = lines[-HEARTBEAT_HISTORY_DISPLAY_DEFAULT:]
        start = total - len(chunk) + 1
        end = total
        text = f"{start}-{end} dernières lignes ({total} au total)"
        return chunk, text

    def _update_show_all_button(self, total: int) -> None:
        can_expand = total > HEARTBEAT_HISTORY_DISPLAY_DEFAULT
        self.btn_show_all.blockSignals(True)
        if not can_expand:
            self._show_all_history = False
            self.btn_show_all.setChecked(False)
        self.btn_show_all.setEnabled(can_expand)
        self.btn_show_all.blockSignals(False)

    def _reset_range_label_style(self) -> None:
        self.lbl_range.setStyleSheet(self._lbl_range_default_style)

    def _play_show_all_animation(self) -> None:
        """Flash léger du compteur + fondu court de la liste (uniquement au clic « TOUT »)."""
        self.lbl_range.setStyleSheet(
            "color: #34d399; font-size: 12px; font-weight: 600;"
        )
        QTimer.singleShot(450, self._reset_range_label_style)

        target = self.tabs
        eff = QGraphicsOpacityEffect(target)
        eff.setOpacity(0.4)
        target.setGraphicsEffect(eff)
        anim = QPropertyAnimation(eff, b"opacity", self)
        anim.setDuration(320)
        anim.setStartValue(0.4)
        anim.setEndValue(1.0)
        anim.setEasingCurve(QEasingCurve.OutCubic)

        def _cleanup():
            try:
                target.setGraphicsEffect(None)
            except Exception:
                pass

        anim.finished.connect(_cleanup)
        self._show_all_anim = anim
        anim.start()

    def _on_show_all_toggled(self, checked: bool) -> None:
        self._show_all_history = bool(checked)
        self.refresh(animate_show_all=checked)

    def refresh(self, *, animate_show_all: bool = False) -> None:
        with _state_lock:
            inst = _instances.get(self.title)
            if not inst:
                lines: List[HeartbeatSubLine] = []
                last_reset = 0.0
            else:
                lines = list(inst.hb_history)
                last_reset = float(getattr(inst, "last_reset", 0.0) or 0.0)

        total = len(lines)
        self._update_show_all_button(total)
        self._sync_filter_checkboxes(lines)

        display_lines, range_text = self._pick_display_lines(
            lines, self._show_all_history
        )
        self.lbl_range.setText(range_text)

        self.list_launch.clear()
        self.list_session.clear()

        for ln in display_lines:
            self.list_session.addItem(self._make_list_item(ln))
            if ln.show_in_launch_tab and ln.batch_ts >= last_reset:
                self.list_launch.addItem(self._make_list_item(ln))

        if not display_lines:
            self.lbl_range.setText("Aucune ligne en mémoire")
            placeholder = (
                "Aucun heartbeat enregistré — cliquez sur Actualiser après réception."
            )
            for lst in (self.list_launch, self.list_session):
                ph = QListWidgetItem(placeholder)
                ph.setFlags(Qt.NoItemFlags)
                ph.setForeground(QColor("#64748b"))
                lst.addItem(ph)
        else:
            self._apply_filters()
            self._scroll_lists_to_bottom()
            if animate_show_all:
                QTimer.singleShot(0, self._play_show_all_animation)

    def clear_history(self) -> None:
        reply = QMessageBox.question(
            self,
            "Vider l'historique",
            f"Effacer tout l'historique heartbeats de « {self.title} » ?",
            QMessageBox.Yes | QMessageBox.No,
            QMessageBox.No,
        )
        if reply != QMessageBox.Yes:
            return
        with _state_lock:
            inst = _instances.get(self.title)
            if inst:
                inst.hb_history.clear()
                inst._hb_dedup_key = None
                inst._hb_dedup_ts = 0.0
        self._filter_subs_key = None
        self._show_all_history = False
        self.btn_show_all.blockSignals(True)
        self.btn_show_all.setChecked(False)
        self.btn_show_all.blockSignals(False)
        self._sync_filter_checkboxes([])
        self.lbl_range.setText("Aucune ligne en mémoire")
        self.list_launch.clear()
        self.list_session.clear()
        placeholder = "Historique vidé."
        for lst in (self.list_launch, self.list_session):
            ph = QListWidgetItem(placeholder)
            ph.setFlags(Qt.NoItemFlags)
            ph.setForeground(QColor("#64748b"))
            lst.addItem(ph)


class InstanceItemWidget(QWidget):
    requestFocus = Signal(str)
    requestRelaunch = Signal(str)
    requestKill = Signal(str)
    requestReset = Signal(str)
    requestDelete = Signal(str)
    requestHistory = Signal(str)

    def __init__(self, title: str):
        super().__init__()
        self.title_id = title
        self.setObjectName("InstanceCard")
        self.setAttribute(Qt.WA_StyledBackground, True)

        # Aura / glow (créé à la demande si animations activées dans les prefs)
        self._active = False
        self._glow_mode = "none"  # "green", "yellow", "red", "purple", "blue" ou "none"
        self._glow_effect = None
        self._glow_anim = None
        # Cache pour éviter repaint / unpolish+polish si rien n'a changé (timer 1s)
        self._cached_color: Optional[str] = None
        self._cached_extra: Optional[str] = None
        self._cached_sev: Optional[str] = None
        self._cached_anim_on: Optional[bool] = None

        lay = QHBoxLayout(self)
        lay.setContentsMargins(8, 0, 8, 0)
        lay.setSpacing(8)
        self._compact = False

        self.dot = StatusDot(10)
        # Clics / double-clics gérés par la carte (sélection, focus), pas par les enfants
        self.dot.setAttribute(Qt.WA_TransparentForMouseEvents, True)
        lay.addWidget(self.dot, 0, Qt.AlignVCenter)

        textcol = QVBoxLayout()
        textcol.setSpacing(0)
        textcol.setAlignment(Qt.AlignVCenter)
        self.lbl_title = QLabel(title)
        self.lbl_title.setObjectName("CardTitle")
        self.lbl_title.setAttribute(Qt.WA_TransparentForMouseEvents, True)
        self.lbl_extra = QLabel("")
        self.lbl_extra.setObjectName("ExtraLabel")
        self.lbl_extra.setAttribute(Qt.WA_TransparentForMouseEvents, True)
        textcol.addWidget(self.lbl_title)
        textcol.addWidget(self.lbl_extra)
        lay.addLayout(textcol, 1)

        self.btns_host = QWidget()
        self.btns_host.setObjectName("InstanceCardButtons")
        btns = QHBoxLayout(self.btns_host)
        btns.setContentsMargins(0, 0, 0, 0)
        btns.setSpacing(5)
        # Boutons actions : on privilégie les icônes (issues des prefs),
        # avec fallback en emojis si les fichiers ne sont pas disponibles.
        self.btn_focus = QPushButton("")
        self.btn_reload = QPushButton("")
        self.btn_kill = QPushButton("")
        self.btn_del = QPushButton("")
        for b in (self.btn_focus, self.btn_reload, self.btn_kill, self.btn_del):
            b.setCursor(Qt.PointingHandCursor)
            # Fixe une taille carrée pour que l'icône n'agrandisse pas le bouton
            b.setFixedSize(32, 32)

        self.btn_focus.setToolTip("Mettre au premier plan")
        self.btn_reload.setToolTip("Lancer l'instance")
        self.btn_kill.setToolTip("Terminer le processus")
        self.btn_del.setToolTip("Supprimer le widget")

        # Icônes depuis les préférences (chemins) avec fallback en texte
        focus_icon = get_icon("focus")
        if not focus_icon.isNull():
            self.btn_focus.setIcon(focus_icon)
            self.btn_focus.setIconSize(QSize(20, 20))
        else:
            self.btn_focus.setText("👁")

        play_icon = get_icon("play")
        if not play_icon.isNull():
            self.btn_reload.setIcon(play_icon)
            self.btn_reload.setIconSize(QSize(20, 20))
        else:
            self.btn_reload.setText("▶")

        stop_icon = get_icon("stop")
        if not stop_icon.isNull():
            self.btn_kill.setIcon(stop_icon)
            self.btn_kill.setIconSize(QSize(20, 20))
        else:
            self.btn_kill.setText("⛔")

        trash_icon = get_icon("trash")
        if not trash_icon.isNull():
            self.btn_del.setIcon(trash_icon)
            self.btn_del.setIconSize(QSize(20, 20))
        else:
            self.btn_del.setText("🗑️")

        btns.addWidget(self.btn_focus)
        btns.addWidget(self.btn_reload)
        btns.addWidget(self.btn_kill)
        btns.addWidget(self.btn_del)
        lay.addWidget(self.btns_host, 0)

        self.btn_focus.clicked.connect(lambda: self.requestFocus.emit(self.title_id))
        self.btn_reload.clicked.connect(
            lambda: self.requestRelaunch.emit(self.title_id)
        )
        self.btn_kill.clicked.connect(lambda: self.requestKill.emit(self.title_id))
        self.btn_del.clicked.connect(lambda: self.requestDelete.emit(self.title_id))

        self.setContextMenuPolicy(Qt.CustomContextMenu)
        self.customContextMenuRequested.connect(self._show_context_menu)
        self.setToolTip(
            "Double-clic : mettre au premier plan\n"
            "Shift+clic (stoppée) : lancer l'instance\n"
            "Suppr : terminer le process"
        )
        # Évite que la carte impose ~320px de largeur min à toute la fenêtre
        self.setMinimumWidth(0)
        self.setSizePolicy(QSizePolicy.Expanding, QSizePolicy.Fixed)

    def mouseDoubleClickEvent(self, event):
        if event.button() == Qt.LeftButton:
            self.requestFocus.emit(self.title_id)
            event.accept()
            return
        super().mouseDoubleClickEvent(event)

    def _show_context_menu(self, pos):
        """Menu clic droit : actions de la carte + historique heartbeats."""
        menu = QMenu(self)
        menu.setObjectName("InstanceCardMenu")
        menu.setStyleSheet(
            """
            QMenu#InstanceCardMenu {
                background-color: #0f172a;
                color: #e2e8f0;
                border: 1px solid rgba(148,163,184,0.35);
                border-radius: 8px;
                padding: 4px;
            }
            QMenu#InstanceCardMenu::item {
                padding: 6px 18px 6px 10px;
                border-radius: 5px;
                background: transparent;
            }
            QMenu#InstanceCardMenu::item:selected {
                background-color: rgba(37,99,235,0.45);
                color: #f8fafc;
            }
            QMenu#InstanceCardMenu::item:disabled {
                color: #64748b;
            }
            QMenu#InstanceCardMenu::separator {
                height: 1px;
                background: rgba(148,163,184,0.25);
                margin: 4px 6px;
            }
            """
        )

        def _icon_or_empty(key: str) -> QIcon:
            try:
                ic = get_icon(key)
                return ic if ic is not None and not ic.isNull() else QIcon()
            except Exception:
                return QIcon()

        act_focus = QAction(_icon_or_empty("focus"), "Mettre au premier plan", menu)
        act_focus.triggered.connect(lambda: self.requestFocus.emit(self.title_id))

        act_reload = QAction(_icon_or_empty("play"), "Lancer l'instance", menu)
        act_reload.setEnabled(self.btn_reload.isEnabled())
        act_reload.setToolTip(self.btn_reload.toolTip() or "")
        act_reload.triggered.connect(lambda: self.requestRelaunch.emit(self.title_id))

        act_kill = QAction(_icon_or_empty("stop"), "Terminer le processus", menu)
        act_kill.triggered.connect(lambda: self.requestKill.emit(self.title_id))

        act_reset = QAction(get_reset_action_icon(16), "Reset", menu)
        act_reset.setToolTip("Terminer puis lancer l'instance")
        act_reset.triggered.connect(lambda: self.requestReset.emit(self.title_id))

        act_del = QAction(_icon_or_empty("trash"), "Supprimer le widget", menu)
        act_del.triggered.connect(lambda: self.requestDelete.emit(self.title_id))

        act_history = QAction("Historique heartbeats", menu)
        act_history.triggered.connect(lambda: self.requestHistory.emit(self.title_id))

        menu.addAction(act_focus)
        menu.addAction(act_reload)
        menu.addAction(act_kill)
        menu.addAction(act_reset)
        menu.addAction(act_del)
        menu.addSeparator()
        menu.addAction(act_history)
        menu.exec(self.mapToGlobal(pos))

    def set_compact_mode(self, compact: bool):
        """Masque les boutons d'action et réduit la largeur utile de la carte."""
        compact = bool(compact)
        if self._compact == compact:
            return
        self._compact = compact
        self.btns_host.setVisible(not compact)
        lay = self.layout()
        if lay is not None:
            if compact:
                lay.setContentsMargins(6, 0, 6, 0)
                lay.setSpacing(6)
            else:
                lay.setContentsMargins(8, 0, 8, 0)
                lay.setSpacing(8)
        self.updateGeometry()

    def card_width(self) -> int:
        return CARD_WIDTH_COMPACT if self._compact else CARD_WIDTH

    def minimumSizeHint(self):
        return QSize(0, MIN_CARD_HEIGHT - 2)  # QListWidget réserve 1 px de chaque côté.

    def sizeHint(self):
        return QSize(self.card_width(), instance_card_height())

    def _init_glow_widgets(self):
        """Crée l'effet d'ombre et l'animation (une seule fois par carte)."""
        if self._glow_effect is not None:
            return
        self._glow_effect = QGraphicsDropShadowEffect(self)
        self._glow_effect.setOffset(0, 0)
        self._glow_effect.setBlurRadius(0)
        self._glow_effect.setColor(QColor(0, 0, 0, 0))
        self._glow_anim = QPropertyAnimation(self._glow_effect, b"color", self)
        self._glow_anim.setDuration(1700)
        self._glow_anim.setEasingCurve(QEasingCurve.InOutSine)
        self._glow_anim.setLoopCount(-1)

    def _clear_card_glow(self):
        """Arrête l'animation et retire l'ombre (mode bordure statique uniquement)."""
        try:
            if self._glow_anim is not None:
                self._glow_anim.stop()
            self.setGraphicsEffect(None)
            if self._glow_effect is not None:
                self._glow_effect.setBlurRadius(0)
                self._glow_effect.setColor(QColor(0, 0, 0, 0))
            self._active = False
            self._glow_mode = "none"
        except Exception:
            pass

    @staticmethod
    def _sev_from_color(color_hex: str) -> str:
        if not color_hex:
            return "none"
        ch = color_hex.lower()
        if ch == CLR_GREEN.lower():
            return "green"
        if ch == CLR_YELLOW.lower():
            return "yellow"
        if ch == CLR_RED.lower():
            return "red"
        if ch == CLR_PURPLE.lower():
            return "purple"
        if ch == CLR_BLUE.lower():
            return "blue"
        if ch == CLR_TURQUOISE.lower():
            return "turquoise"
        return "none"

    def _status_unchanged(
        self, color_hex: str, extra_text: str, sev: str, anim_on: bool
    ) -> bool:
        if self._cached_color != color_hex:
            return False
        if self._cached_extra != extra_text:
            return False
        if self._cached_sev != sev:
            return False
        if self._cached_anim_on != anim_on:
            return False
        if anim_on:
            if sev in ("green", "yellow", "red", "purple", "blue", "turquoise"):
                return self._glow_mode == sev
            return self._glow_mode == "none"
        return self.graphicsEffect() is None and self._glow_mode == "none"

    def _remember_status_cache(
        self, color_hex: str, extra_text: str, sev: str, anim_on: bool
    ) -> None:
        self._cached_color = color_hex
        self._cached_extra = extra_text
        self._cached_sev = sev
        self._cached_anim_on = anim_on

    def update_status(
        self, color_hex: str, extra_text: str = "", *, force: bool = False
    ):
        if not (color_hex or "").strip():
            color_hex = CLR_GREY
        extra_text = extra_text or ""
        sev = self._sev_from_color(color_hex)
        anim_on = card_animations_enabled()

        if not force and self._status_unchanged(color_hex, extra_text, sev, anim_on):
            return

        self.dot.set_color(color_hex)
        if self.lbl_extra.text() != extra_text:
            self.lbl_extra.setText(extra_text)

        try:
            style_dirty = False
            for prop, val in (
                ("state", sev),
                ("active", "true" if sev == "green" else "false"),
                ("warning", "true" if sev == "yellow" else "false"),
                ("error", "true" if sev == "red" else "false"),
            ):
                if str(self.property(prop) or "") != val:
                    self.setProperty(prop, val)
                    style_dirty = True

            if not anim_on:
                if self._glow_mode != "none" or self.graphicsEffect() is not None:
                    self._clear_card_glow()
                    style_dirty = True
            elif sev != self._glow_mode:
                if self._glow_anim is not None:
                    self._glow_anim.stop()

                if sev in ("green", "yellow", "red", "purple", "blue", "turquoise"):
                    self._init_glow_widgets()
                    if sev == "green":
                        base_color = QColor(74, 222, 128, 28)
                        peak_color = QColor(52, 211, 153, 150)
                    elif sev == "yellow":
                        base_color = QColor(252, 211, 77, 28)
                        peak_color = QColor(250, 204, 21, 150)
                    elif sev == "red":
                        base_color = QColor(248, 113, 113, 28)
                        peak_color = QColor(239, 68, 68, 150)
                    elif sev == "purple":
                        base_color = QColor(196, 181, 253, 28)
                        peak_color = QColor(167, 139, 250, 150)
                    elif sev == "turquoise":
                        base_color = QColor(113, 63, 18, 35)
                        peak_color = QColor(69, 26, 3, 160)
                    else:  # blue
                        base_color = QColor(96, 165, 250, 28)
                        peak_color = QColor(59, 130, 246, 150)

                    self._glow_anim.setStartValue(base_color)
                    self._glow_anim.setKeyValueAt(0.5, peak_color)
                    self._glow_anim.setEndValue(base_color)
                    self._glow_effect.setBlurRadius(26)
                    self.setGraphicsEffect(self._glow_effect)
                    self._glow_anim.start()
                    self._active = True
                    self._glow_mode = sev
                    style_dirty = True
                else:
                    self._clear_card_glow()
                    style_dirty = True

            if style_dirty:
                self.style().unpolish(self)
                self.style().polish(self)

            self._remember_status_cache(color_hex, extra_text, sev, anim_on)
        except Exception:
            pass

    def set_title(self, title: str):
        self.title_id = title
        if self.lbl_title.text() != title:
            self.lbl_title.setText(title)

    def set_selected(self, selected: bool):
        sel = "true" if selected else "false"
        if str(self.property("selected") or "false") == sel:
            return
        self.setProperty("selected", sel)
        self.style().unpolish(self)
        self.style().polish(self)


class SubctrlItemWidget(QWidget):
    requestDelete = Signal(str)
    """
    Widget simple : point de statut à gauche (centré verticalement), puis une colonne verticale contenant :
      ID (ligne 1, bold)
      Alias (ligne 2, bold/colorée, police réduite)
      Last Update (ligne 3, petit, aligné à gauche)
    """

    def __init__(self, alias: str, sid: str, last_ts: float):
        super().__init__()
        self.sid = sid  # <--- AJOUT obligatoire
        self.setObjectName("SubsCard")
        self.setAttribute(Qt.WA_StyledBackground, True)  # <-- AJOUT

        lay = QHBoxLayout(self)
        lay.setContentsMargins(4, 6, 4, 6)  # Marges réduites pour maximiser l'espace
        lay.setSpacing(8)  # Espacement réduit entre le dot et le texte

        # dot (centré verticalement)
        self.dot = StatusDot(10, CLR_GREY)
        # <-- ALIGNMENT CHANGE: center the dot vertically so it no longer sits at the top
        lay.addWidget(self.dot, 0, Qt.AlignVCenter)

        # colonne verticale : id / alias / last
        col = QVBoxLayout()
        col.setSpacing(2)
        col.setContentsMargins(0, 0, 0, 0)  # Pas de marges internes pour le texte

        self.lbl_id = QLabel()
        self.lbl_id.setObjectName("CardTitle")
        self.lbl_id.setTextFormat(Qt.PlainText)
        self.lbl_id.setWordWrap(False)
        # id en gras (utilise le style défini pour CardTitle)
        self.lbl_id.setStyleSheet("font-weight:700;")

        self.lbl_alias = QLabel()
        self.lbl_alias.setObjectName("CardSubtitle")
        self.lbl_alias.setTextFormat(Qt.PlainText)
        self.lbl_alias.setWordWrap(True)
        # alias en gras et couleur secondaire, police réduite (~25% smaller than base 14px)
        # ajuste '11px' pour augmenter/diminuer la réduction (ex: 12px ~ -14%, 10px ~ -29%)
        self.lbl_alias.setStyleSheet("font-weight:700; color:#93c5fd; font-size:11px;")

        self.lbl_last = QLabel()
        self.lbl_last.setObjectName("ExtraLabel")
        self.lbl_last.setTextFormat(Qt.PlainText)
        self.lbl_last.setWordWrap(False)
        self.lbl_last.setAlignment(Qt.AlignLeft | Qt.AlignVCenter)

        col.addWidget(self.lbl_id)
        col.addWidget(self.lbl_alias)
        col.addWidget(self.lbl_last)

        lay.addLayout(col, 1)

        # hauteur optimisée pour tenir 3 lignes tout en restant compact
        self.setMinimumHeight(64)
        self.setMaximumHeight(100)

        # initialisation
        self.set(alias, sid, last_ts)

    def set(self, alias: str, sid: str, last_ts: float):
        """
        Note: on n'échappe plus '<' ou '>' — QLabel est en PlainText donc il n'interprétera pas du HTML.
        On remplace seulement '_' -> ':' comme demandé.
        """
        try:
            # ne pas échapper '<' '>' (cela provoquait =&gt;), uniquement remplacer '_' -> ':'
            alias_txt = alias or ""
            sid_txt = sid or ""
            alias_txt = alias_txt.replace("_", ":")
            sid_txt = sid_txt.replace("_", ":")
        except Exception:
            alias_txt = alias or ""
            sid_txt = sid or ""

        self.lbl_id.setText(sid_txt)
        self.lbl_alias.setText(alias_txt)

        try:
            if not last_ts or last_ts <= 0:
                last_text = "-"
            else:
                last_text = datetime.fromtimestamp(float(last_ts)).strftime("%H:%M")
            # affichage compact et localisé
            self.lbl_last.setText(
                f"Last Update : {last_text}" if last_text != "-" else "-"
            )
        except Exception:
            self.lbl_last.setText("-")

    def update_live(self, alias: str, sid: str, last_ts: float, color_hex: str):
        """Met à jour texte + voyant sans reconstruire le widget."""
        self.set(alias, sid, last_ts)
        self.dot.set_color(color_hex)


class InstancesFilterTabBar(QTabBar):
    """Barre d'onglets instances : Actives se teinte en vert s'il y a ≥1 instance active."""

    def __init__(self, parent=None, *, active_tab_index: int = 1):
        super().__init__(parent)
        self._active_tab_index = int(active_tab_index)
        self._has_running = False
        self.setProperty("hasRunning", "false")

    def set_has_running(self, value: bool) -> bool:
        value = bool(value)
        if self._has_running == value:
            return False
        self._has_running = value
        self.setProperty("hasRunning", "true" if value else "false")
        self.style().unpolish(self)
        self.style().polish(self)
        self.update()
        return True

    def paintEvent(self, event):
        painter = QPainter(self)
        painter.setRenderHint(QPainter.Antialiasing, True)
        option = QStyleOptionTab()
        for index in range(self.count()):
            self.initStyleOption(option, index)
            if (
                index == self._active_tab_index
                and index != self.currentIndex()
                and self._has_running
            ):
                self._paint_active_tab_idle(painter, option)
            else:
                self.style().drawControl(QStyle.CE_TabBarTab, option, painter, self)

    def _paint_active_tab_idle(self, painter: QPainter, option: QStyleOptionTab):
        """Fond vert + libellé via le style Qt (même police que les autres onglets)."""
        rect = option.rect.adjusted(0, 1, -1, 0)
        radius = 9.0
        path = QPainterPath()
        path.moveTo(rect.left(), rect.bottom())
        path.lineTo(rect.left(), rect.top() + radius)
        path.quadTo(rect.left(), rect.top(), rect.left() + radius, rect.top())
        path.lineTo(rect.right() - radius, rect.top())
        path.quadTo(rect.right(), rect.top(), rect.right(), rect.top() + radius)
        path.lineTo(rect.right(), rect.bottom())
        path.closeSubpath()

        hovered = bool(option.state & QStyle.State_MouseOver)
        fill = QColor(22, 70, 40) if hovered else QColor(15, 46, 28)
        painter.fillPath(path, QBrush(fill))
        painter.setPen(QPen(QColor(74, 222, 128, 130 if hovered else 100), 1.0))
        painter.drawPath(path)

        # Même rendu de texte que les autres onglets (police / graisse QSS)
        self.style().drawControl(QStyle.CE_TabBarTabLabel, option, painter, self)


class _NoFocusItemDelegate(QStyledItemDelegate):
    """Empêche le cadre de focus / fond de sélection natif (bordure carrée Windows)."""

    def paint(self, painter, option, index):
        opt = QStyleOptionViewItem(option)
        opt.state &= ~(QStyle.State_HasFocus | QStyle.State_Selected)
        super().paint(painter, opt, index)


class ItemPerWidgetList(QListWidget):
    """
    QListWidget des instances : molette = défilement horizontal fluide (px par cran).
    """

    orderChanged = Signal(list)

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.setVerticalScrollMode(QAbstractItemView.ScrollPerPixel)
        self.setMinimumWidth(0)
        self.setSizePolicy(QSizePolicy.Expanding, QSizePolicy.Expanding)
        self.setItemDelegate(_NoFocusItemDelegate(self))

        # DnD natif pour réordonner
        self.setDragEnabled(True)
        self.setAcceptDrops(True)
        self.setDefaultDropAction(Qt.MoveAction)
        self.setDragDropMode(QAbstractItemView.InternalMove)
        self.setDropIndicatorShown(True)

    def minimumSizeHint(self):
        # Ne pas bloquer le rétrécissement de la fenêtre sur la largeur des cartes
        return QSize(0, 0)

    def sizeHint(self):
        return QSize(200, 200)

    def wheelEvent(self, event):
        pixel = event.pixelDelta().y()
        if pixel != 0:
            delta_px = -pixel
        else:
            angle = event.angleDelta().y()
            if angle == 0:
                event.ignore()
                return
            delta_px = -(angle / 120.0) * INSTANCES_H_SCROLL_WHEEL_STEP
        sb = self.horizontalScrollBar()
        new_val = int(sb.value() + delta_px)
        new_val = max(sb.minimum(), min(sb.maximum(), new_val))
        sb.setValue(new_val)
        event.accept()

    def dropEvent(self, event):
        super().dropEvent(event)
        titles = []
        for i in range(self.count()):
            it = self.item(i)
            if it is not None:
                titles.append(it.data(Qt.UserRole))
        self.orderChanged.emit(titles)

    def mousePressEvent(self, event):
        # On mémorise le mode multi-sélection par défaut
        if not hasattr(self, "_default_sel_mode"):
            self._default_sel_mode = QAbstractItemView.ExtendedSelection

        if event.button() == Qt.LeftButton:
            item = self.itemAt(event.pos())
            mods = event.modifiers()

            if item is not None:
                # Clic sur un widget
                if mods & (Qt.ControlModifier | Qt.ShiftModifier):
                    # On garde ExtendedSelection pour permettre toggle / range
                    self.setSelectionMode(self._default_sel_mode)
                else:
                    # Clic simple → on passe en SingleSelection pour autoriser le drag propre
                    self.setSelectionMode(QAbstractItemView.SingleSelection)
            else:
                # Clic dans une zone vide → rubber band de sélection multiple
                self.setSelectionMode(self._default_sel_mode)

        super().mousePressEvent(event)

    def mouseReleaseEvent(self, event):
        # Toujours restaurer le mode étendu après le clic, pour ne JAMAIS casser Ctrl/Shift
        if hasattr(self, "_default_sel_mode"):
            self.setSelectionMode(self._default_sel_mode)
        super().mouseReleaseEvent(event)


# ======================== Custom Widgets =============================
class CustomSpinBox(QWidget):
    """Stepper compact horizontal : [−] valeur [+] (hauteur réduite, largeur limitée)."""

    valueChanged = Signal(int)

    _BTN_W = 26
    _H = 26
    _W = 96

    def __init__(
        self, parent=None, min_value=0, max_value=600, initial_value=0, suffix=""
    ):
        super().__init__(parent)
        self.setObjectName("CompactSpinBox")
        self._min = min_value
        self._max = max_value
        self._value = initial_value
        self._suffix = suffix
        self._is_processing = False

        self.setFixedHeight(self._H)
        self.setFixedWidth(self._W)
        self.setSizePolicy(QSizePolicy.Fixed, QSizePolicy.Fixed)

        layout = QHBoxLayout(self)
        layout.setContentsMargins(0, 0, 0, 0)
        layout.setSpacing(0)

        self.btn_minus = QPushButton("−")
        self.btn_minus.setObjectName("CompactSpinMinus")
        self.btn_minus.setFixedSize(self._BTN_W, self._H)
        self.btn_minus.setCursor(Qt.PointingHandCursor)
        self.btn_minus.setFocusPolicy(Qt.NoFocus)
        self.btn_minus.clicked.connect(self._decrement)

        self.value_edit = QLineEdit()
        self.value_edit.setAlignment(Qt.AlignCenter)
        self.value_edit.setValidator(QIntValidator(min_value, max_value))
        self.value_edit.setFixedHeight(self._H)
        self.value_edit.setMinimumWidth(40)
        self.value_edit.setSizePolicy(QSizePolicy.Expanding, QSizePolicy.Fixed)

        self.btn_plus = QPushButton("+")
        self.btn_plus.setObjectName("CompactSpinPlus")
        self.btn_plus.setFixedSize(self._BTN_W, self._H)
        self.btn_plus.setCursor(Qt.PointingHandCursor)
        self.btn_plus.setFocusPolicy(Qt.NoFocus)
        self.btn_plus.clicked.connect(self._increment)

        self.setStyleSheet(
            """
            QWidget#CompactSpinBox {
                background: transparent;
            }
            QWidget#CompactSpinBox QLineEdit {
                background: rgba(15,23,42,0.55);
                border: 1px solid rgba(148,163,184,0.28);
                border-left: none;
                border-right: none;
                border-radius: 0px;
                padding: 0px 4px;
                color: #e5e7eb;
                font-size: 12px;
                font-weight: 600;
                selection-background-color: #2563eb;
            }
            QWidget#CompactSpinBox QLineEdit:focus {
                background: rgba(15,23,42,0.75);
                border-top: 1px solid rgba(59,130,246,0.65);
                border-bottom: 1px solid rgba(59,130,246,0.65);
            }
            QWidget#CompactSpinBox QPushButton {
                background-color: rgba(37,99,235,0.72);
                color: #f8fafc;
                border: 1px solid rgba(59,130,246,0.45);
                font-size: 14px;
                font-weight: 700;
                padding: 0px;
            }
            QWidget#CompactSpinBox QPushButton#CompactSpinMinus {
                border-top-left-radius: 7px;
                border-bottom-left-radius: 7px;
                border-top-right-radius: 0px;
                border-bottom-right-radius: 0px;
                border-right: none;
            }
            QWidget#CompactSpinBox QPushButton#CompactSpinPlus {
                border-top-left-radius: 0px;
                border-bottom-left-radius: 0px;
                border-top-right-radius: 7px;
                border-bottom-right-radius: 7px;
                border-left: none;
            }
            QWidget#CompactSpinBox QPushButton:hover {
                background-color: rgba(59,130,246,0.92);
            }
            QWidget#CompactSpinBox QPushButton:pressed {
                background-color: rgba(30,64,175,0.95);
            }
            QWidget#CompactSpinBox QPushButton:disabled {
                background-color: rgba(30,58,138,0.35);
                color: #64748b;
                border-color: rgba(148,163,184,0.18);
            }
            """
        )

        self._update_display()
        self.value_edit.returnPressed.connect(self._on_manual_input)
        self.value_edit.editingFinished.connect(self._on_editing_finished)

        layout.addWidget(self.btn_minus)
        layout.addWidget(self.value_edit, 1)
        layout.addWidget(self.btn_plus)

        self.setMouseTracking(True)
        self._update_buttons_state()

    def _update_display(self):
        """Met à jour l'affichage de la valeur."""
        text = f"{self._value}{self._suffix}"
        self.value_edit.setText(text)

    def _on_manual_input(self):
        """Gère la saisie manuelle de la valeur (touche Entrée)."""
        if self._is_processing:
            return

        self._is_processing = True

        try:
            text = self.value_edit.text().strip()
            if self._suffix and text.endswith(self._suffix):
                text = text[: -len(self._suffix)].strip()

            try:
                new_value = int(text)
                new_value = max(self._min, min(self._max, new_value))

                if new_value != self._value:
                    self._value = new_value
                    self._update_display()
                    self._update_buttons_state()
                    self.valueChanged.emit(self._value)
                else:
                    self._update_display()
            except ValueError:
                self._update_display()
        finally:
            QTimer.singleShot(100, self._reset_processing_flag)

    def _on_editing_finished(self):
        """Gère la perte de focus du champ (mais pas si Entrée a déjà été pressée)."""
        if not self._is_processing:
            self._on_manual_input()

    def _reset_processing_flag(self):
        """Réinitialise le flag de traitement."""
        self._is_processing = False

    def _update_buttons_state(self):
        """Met à jour l'état des boutons selon les limites min/max."""
        self.btn_plus.setEnabled(self._value < self._max)
        self.btn_minus.setEnabled(self._value > self._min)

    def _increment(self):
        """Incrémente la valeur."""
        if self._value < self._max:
            self._value += 1
            self._update_display()
            self._update_buttons_state()
            self.valueChanged.emit(self._value)

    def _decrement(self):
        """Décrémente la valeur."""
        if self._value > self._min:
            self._value -= 1
            self._update_display()
            self._update_buttons_state()
            self.valueChanged.emit(self._value)

    def wheelEvent(self, event):
        """Gère le scroll de la souris pour modifier la valeur."""
        delta = event.angleDelta().y()
        if delta > 0:
            self._increment()
        elif delta < 0:
            self._decrement()
        event.accept()

    def value(self):
        """Retourne la valeur actuelle."""
        return self._value

    def setValue(self, value):
        """Définit la valeur."""
        value = max(self._min, min(self._max, int(value)))
        if value != self._value:
            self._value = value
            self._update_display()
            self._update_buttons_state()
            self.valueChanged.emit(self._value)

    def setRange(self, min_value, max_value):
        """Définit les limites min et max."""
        self._min = int(min_value)
        self._max = int(max_value)
        self.value_edit.setValidator(QIntValidator(self._min, self._max))
        self._value = max(self._min, min(self._max, self._value))
        self._update_display()
        self._update_buttons_state()

    def setSuffix(self, suffix):
        """Définit le suffixe à afficher."""
        self._suffix = suffix
        self._update_display()


# ======================== GUI =============================
class SnowMasterGUI(QWidget):
    # Signal pour demander un relaunch depuis un thread d'arrière-plan
    relaunch_requested = Signal(str)

    def __init__(self):
        super().__init__()
        self._bg_executor = ThreadPoolExecutor(
            max_workers=4, thread_name_prefix="ankaworker"
        )
        # Connecter le signal à un slot qui relance de manière asynchrone
        # Cela garantit l'exécution dans le thread principal mais sans bloquer
        self.relaunch_requested.connect(self._on_relaunch_requested)
        self._auto_relaunch_scan_lock = threading.Lock()
        # self.setWindowTitle("❄️ SnowMaster")
        self.setWindowTitle(APP_DISPLAY_NAME)
        # Pas de taille minimale bloquante : la fenetre peut se retracte librement
        self.setMinimumSize(0, 0)
        self._restore_window_geometry()

        # --- État interne pour le voyant global / alertes ---
        self._last_global_color = CLR_GREY  # dernière couleur vue du voyant global
        self._first_global_dot_update = (
            True  # pour ignorer l'alerte au tout premier update
        )
        self._tray_icon = None

        # Icône systray pour les notifications Windows
        try:
            if QSystemTrayIcon.isSystemTrayAvailable():
                self._tray_icon = QSystemTrayIcon(self)
                self._tray_icon.setToolTip(APP_DISPLAY_NAME)

                # Essaie de réutiliser l'icône de l'application si elle existe
                try:
                    app = QApplication.instance()
                    if app is not None and (not app.windowIcon().isNull()):
                        self._tray_icon.setIcon(app.windowIcon())
                except Exception:
                    pass

                self._tray_icon.show()
        except Exception:
            self._tray_icon = None

        # Flags / state
        self.auto_relaunch_enabled = True  # relance crash toujours active
        self.auto_reddot_relaunch_enabled = bool(
            _prefs.get("autoReddotRelaunch", AUTO_REDDOT_RELAUNCH_DEFAULT)
        )
        self.reddot_relaunch_delay_s = int(
            _prefs.get("reddotRelaunchDelay", AUTO_REDDOT_RELAUNCH_DELAY_DEFAULT)
        )
        # Discord alert (voyant global rouge) : piloté par discord.enabled dans settings.json
        discord_cfg = _prefs.get("discord", {})
        self.discord_alert_enabled = bool(discord_cfg.get("enabled", False))
        self._last_auto_relaunch_attempt: Dict[str, float] = {}  # title -> ts
        self._last_auto_reddot_relaunch_attempt: Dict[str, float] = {}  # title -> ts
        self._reddot_since: Dict[str, float] = {}  # title -> ts début reddot
        self._reddot_log_cache: Dict[str, float] = (
            {}
        )  # title -> ts dernier reset reddot (miroir reddot.log)
        self._reddot_block_until: Dict[str, float] = (
            {}
        )  # title -> ts fin cooldown 30 min
        self._reddot_blocked_logged: set = set()  # évite de spammer les logs scan
        self._pending_resets: List[str] = []  # Queue de titres à reset
        self._hb_history_dialogs: Dict[str, HeartbeatHistoryDialog] = {}
        self._init_reddot_log_state()

        # Autopilot state
        ap = _prefs.get("autopilot", {})
        self.autopilot_enabled = bool(ap.get("enabled", False))
        self.autopilot_mode = str(ap.get("mode", "load_only"))
        self.autopilot_schedules: List[dict] = list(ap.get("schedules", []))
        self._last_autopilot_active_key = None
        self._autopilot_status_text = "-"

        self.global_dot = StatusDot(12, CLR_GREY)

        # Le montant conserve sa largeur naturelle avec le léger retrait du style.
        self.panel_euros = ClickablePanel("0.00 €")
        self.panel_euros.setObjectName("EuroBigCounter")
        self.panel_euros.setAlignment(Qt.AlignCenter)
        self.panel_euros.setMargin(0)
        self.panel_euros.setIndent(0)
        self.panel_euros.setCursor(Qt.PointingHandCursor)
        self.panel_euros.setToolTip("Voir le détail des € générés")
        self.panel_euros.clicked.connect(self.open_revenue_window)
        if static_shadows_enabled():
            try:
                shadow = QGraphicsDropShadowEffect(self.panel_euros)
                shadow.setBlurRadius(16)
                shadow.setXOffset(0)
                shadow.setYOffset(4)
                shadow.setColor(QColor(16, 185, 129, 80))
                self.panel_euros.setGraphicsEffect(shadow)
            except Exception:
                pass

        # Compteur d'instances actives (ex-dock config) → header, non cliquable
        self.lbl_instances_big = QLabel("0 instances")
        self.lbl_instances_big.setObjectName("InstancesBigCount")
        self.lbl_instances_big.setAlignment(Qt.AlignCenter)
        self.lbl_instances_big.setToolTip("Nombre d'instances actives")

        self.btn_new = QPushButton("＋ Nouvelle instance")
        self.btn_launch_empty = QPushButton("＋ Vide")
        self.btn_all_reload = QPushButton("Lancer tout")
        self.btn_all_kill = QPushButton("Terminer tout")
        self.btn_clean = QPushButton("🧹 Clean")
        self.btn_all_del = QPushButton("Supprimer tout")
        self._bulk_launch_active = False
        self._bulk_launch_done = 0
        self._bulk_launch_total = 0
        self._bulk_launch_gen = 0
        self._bulk_launch_pending = set()
        for b in (
            self.btn_new,
            self.btn_launch_empty,
            self.btn_all_reload,
            self.btn_all_kill,
            self.btn_clean,
            self.btn_all_del,
        ):
            b.setCursor(Qt.PointingHandCursor)

        self.btn_launch_empty.setToolTip(
            "Lancer une instance vide (exécutable sans automatisation)"
        )
        self.btn_launch_empty.clicked.connect(self.on_launch_empty_instance)

        # Icônes configurables pour les actions globales (relancer / terminer / supprimer tout)
        play_icon_bulk = get_icon("play")
        if not play_icon_bulk.isNull():
            self.btn_all_reload.setIcon(play_icon_bulk)
            self.btn_all_reload.setIconSize(QSize(18, 18))

        stop_icon_bulk = get_icon("stop")
        if not stop_icon_bulk.isNull():
            self.btn_all_kill.setIcon(stop_icon_bulk)
            self.btn_all_kill.setIconSize(QSize(18, 18))

        trash_icon_bulk = get_icon("trash")
        if not trash_icon_bulk.isNull():
            self.btn_all_del.setIcon(trash_icon_bulk)
            self.btn_all_del.setIconSize(QSize(18, 18))

        self.btn_new.clicked.connect(self.on_new_instance)
        self.btn_all_reload.clicked.connect(self.on_bulk_reload)
        self.btn_all_kill.clicked.connect(self.on_bulk_kill)
        self.btn_clean.setToolTip(
            "Nettoyer les processus orphelins (Application_v2 / Chrome abandonnés).\n"
            "Exécuté uniquement à la demande."
        )
        self.btn_clean.clicked.connect(self.on_clean_orphans)
        self.btn_all_del.clicked.connect(self.on_bulk_delete)

        # Toggles panneaux (config centrale / droite)
        try:
            cfg_visible = bool(_prefs.get("ui", {}).get("config_panel_visible", True))
        except Exception:
            cfg_visible = True
        try:
            right_visible = bool(_prefs.get("ui", {}).get("right_panel_visible", True))
        except Exception:
            right_visible = True
        try:
            compact_instances = bool(
                _prefs.get("ui", {}).get("compact_instances", False)
            )
        except Exception:
            compact_instances = False
        self._compact_instances = compact_instances

        def panel_toggle(kind, label, checked, slot):
            button = QPushButton()
            button.setProperty("panelToggle", True)
            button.setAccessibleName(label)
            button.setToolTip(label)
            button.setIcon(_panel_toggle_icon(kind))
            button.setIconSize(QSize(21, 21))
            button.setFixedWidth(36)
            button.setCursor(Qt.PointingHandCursor)
            button.setCheckable(True)
            button.setChecked(checked)
            button.toggled.connect(slot)
            return button

        self.btn_toggle_config = panel_toggle(
            "config", "Configurations et boutons", cfg_visible, self.on_toggle_config_panel
        )
        self.btn_toggle_right = panel_toggle(
            "details", "Sous-contrôleurs et détails", right_visible,
            self.on_toggle_right_panel,
        )
        self.btn_toggle_compact = panel_toggle(
            "compact", "Mode compact", compact_instances, self.on_toggle_compact_instances
        )
        self._update_compact_tooltip()
        self.header = NavigationBar(
            counters=(self.global_dot, self.lbl_instances_big, self.panel_euros),
            actions=(self.btn_launch_empty, self.btn_all_reload, self.btn_all_kill, self.btn_clean),
            toggles=(self.btn_toggle_config, self.btn_toggle_right, self.btn_toggle_compact),
        )
        self.panel_euros.setVisible(euro_counter_visible())

        group = QWidget()
        group.setObjectName("InstancesPanel")
        group.setMinimumWidth(0)
        group.setSizePolicy(QSizePolicy.Expanding, QSizePolicy.Expanding)
        group_layout = QVBoxLayout(group)
        group_layout.setSizeConstraint(QVBoxLayout.SetNoConstraint)
        # Marges internes : on supprime la marge droite pour maximiser l'espace horizontal des cartes
        # Marges internes : droite à 0, bas à 0
        group_layout.setContentsMargins(8, 4, 0, 0)
        group_layout.setSpacing(0)

        tabs_row = QHBoxLayout()
        tabs_row.setContentsMargins(0, 0, 8, 0)
        tabs_row.setSpacing(0)
        self.instances_filter_tabs = InstancesFilterTabBar(active_tab_index=1)
        self.instances_filter_tabs.setObjectName("InstancesFilterTabs")
        self.instances_filter_tabs.setExpanding(False)
        self.instances_filter_tabs.setDrawBase(False)
        self.instances_filter_tabs.setUsesScrollButtons(False)
        self.instances_filter_tabs.setCursor(Qt.PointingHandCursor)
        self.instances_filter_tabs.addTab("Tout")
        self.instances_filter_tabs.addTab("Actives")
        self.instances_filter_tabs.addTab("Auto")
        self.instances_filter_tabs.addTab("Mano")
        self.instances_filter_tabs.setTabToolTip(0, "Toutes les instances")
        self.instances_filter_tabs.setTabToolTip(
            1, "Instances actives (auto ou manuelles)"
        )
        self.instances_filter_tabs.setTabToolTip(
            2, "Instances automatisées"
        )
        self.instances_filter_tabs.setTabToolTip(
            3, "Instances manuelles (ouvertes à la main)"
        )
        self.instances_filter_tabs.setProperty("filterMode", "all")
        self.instances_filter_tabs.currentChanged.connect(
            self._on_instances_filter_changed
        )
        tabs_row.addWidget(self.instances_filter_tabs, 0, Qt.AlignLeft | Qt.AlignBottom)
        tabs_row.addStretch(1)
        group_layout.addLayout(tabs_row)

        body = QFrame()
        body.setObjectName("InstancesPanelBody")
        body_layout = QVBoxLayout(body)
        body_layout.setContentsMargins(0, 6, 0, 0)
        body_layout.setSpacing(0)

        # self.list = QListWidget()
        self.list = ItemPerWidgetList()
        self.list.setObjectName("instancesList")
        # s'assurer que les petits pas de la scrollbar sont ceux d'un widget
        self.list.verticalScrollBar().setSingleStep(instance_card_height())
        self.list.setFocusPolicy(Qt.StrongFocus)
        # self.list.setSelectionMode(QAbstractItemView.SingleSelection)
        self.list.setSelectionMode(
            QAbstractItemView.ExtendedSelection
        )  # <--- ALLOWS CTRL+CLICK
        self.list.setSelectionBehavior(QAbstractItemView.SelectItems)

        # --- IMPORTANT : layout en colonnes ---
        # flow TopToBottom + wrapping True  => remplit une colonne top->bottom puis passe à la suivante
        self.list.setViewMode(QListView.ListMode)
        self.list.setFlow(QListView.TopToBottom)
        self.list.setWrapping(True)
        self.list.setResizeMode(QListView.Adjust)
        self.list.setUniformItemSizes(False)
        # self.list.setHorizontalScrollBarPolicy(Qt.ScrollBarAlwaysOff)
        self.list.setHorizontalScrollBarPolicy(Qt.ScrollBarAsNeeded)
        self.list.setHorizontalScrollMode(QAbstractItemView.ScrollPerPixel)
        self.list.horizontalScrollBar().setSingleStep(INSTANCES_H_SCROLL_WHEEL_STEP)

        self.list.currentItemChanged.connect(self.on_select_instance)
        self.list.installEventFilter(self)
        # Suppr / Delete : terminer le(s) process des instances sélectionnées
        self._sc_kill_selected = QShortcut(QKeySequence(Qt.Key_Delete), self.list)
        self._sc_kill_selected.setContext(Qt.WidgetWithChildrenShortcut)
        self._sc_kill_selected.activated.connect(self._on_delete_key_kill_selected)
        body_layout.addWidget(self.list)
        group_layout.addWidget(body, 1)

        # Dock config (modifié : ajoute "délai entre lancements" + "mode")
        self.btn_save_cfg = QPushButton("💾 Enregistrer config")
        self.btn_load_cfg = QPushButton("📂 Charger config")
        for b in (self.btn_save_cfg, self.btn_load_cfg):
            b.setCursor(Qt.PointingHandCursor)
        self.btn_save_cfg.clicked.connect(self.on_save_config)
        self.btn_load_cfg.clicked.connect(self.on_load_config)

        self.chk_auto_reddot_relaunch = QCheckBox("Relance auto reddot")
        self.chk_auto_reddot_relaunch.setChecked(self.auto_reddot_relaunch_enabled)
        self.chk_auto_reddot_relaunch.setToolTip(
            "Si coché : reset automatique des instances dont le voyant est rouge "
            "depuis plus longtemps que le délai configuré."
        )
        self.chk_auto_reddot_relaunch.stateChanged.connect(
            self.on_toggle_auto_reddot_relaunch
        )

        self.chk_hb_history = QCheckBox("Stocker historique")
        self.chk_hb_history.setChecked(hb_history_storage_enabled())
        self.chk_hb_history.setToolTip(
            "Coché : enregistre l'historique heartbeats en mémoire (popup clic droit).\n"
            "Décoché : aucun stockage — léger gain si vous n'utilisez pas cette fonction."
        )
        self.chk_hb_history.stateChanged.connect(self.on_toggle_hb_history)

        self.chk_euro_counter = QCheckBox("Alertes Discord")
        self.chk_euro_counter.setChecked(euro_counter_visible())
        self.chk_euro_counter.setToolTip(
            "Coché : affiche le bouton vert des revenus (€) dans le header.\n"
            "Décoché : le masque pour travailler sans distraction."
        )
        self.chk_euro_counter.stateChanged.connect(self.on_toggle_euro_counter)

        try:
            always_on_top = bool(_prefs.get("ui", {}).get("always_on_top", False))
        except Exception:
            always_on_top = False
        self.chk_always_on_top = QCheckBox("Épingler au premier plan")
        self.chk_always_on_top.setChecked(always_on_top)
        self.chk_always_on_top.setToolTip(
            "Coché : SnowMaster reste au-dessus des autres fenêtres.\n"
            "Décoché : comportement Windows normal."
        )
        self.chk_always_on_top.stateChanged.connect(self.on_toggle_always_on_top)

        # Lecture initiale des prefs pour les instances
        instances_prefs = _prefs.get("instances", {})
        default_delay = int(instances_prefs.get("launch_delay", 1))
        default_inst_mode = instances_prefs.get("mode", "load_and_launch")

        # Widget personnalisé pour le délai entre lancements (secondes)
        self.spin_launch_delay = CustomSpinBox(
            self, min_value=0, max_value=600, initial_value=default_delay, suffix=""
        )
        self.spin_launch_delay.setToolTip(
            "Délai entre deux relances lors de 'Lancer tout' (en secondes). Utilisez la molette de la souris pour modifier."
        )
        self.spin_launch_delay.valueChanged.connect(self.on_change_launch_delay)

        # Widget pour le délai du reddot (heartbeat timeout)
        default_reddot = int(_prefs.get("reddot", 480))
        self.spin_reddot = CustomSpinBox(
            self, min_value=60, max_value=3600, initial_value=default_reddot, suffix=""
        )
        self.spin_reddot.setToolTip(
            "Délai avant qu'un voyant passe au ROUGE en l'absence de heartbeat (en secondes). Utilisez la molette de la souris pour modifier."
        )
        self.spin_reddot.valueChanged.connect(self.on_change_reddot)

        default_reddot_relaunch_delay = int(
            _prefs.get("reddotRelaunchDelay", AUTO_REDDOT_RELAUNCH_DELAY_DEFAULT)
        )
        self.spin_reddot_relaunch_delay = CustomSpinBox(
            self,
            min_value=60,
            max_value=3600,
            initial_value=default_reddot_relaunch_delay,
            suffix="",
        )
        self.spin_reddot_relaunch_delay.setToolTip(
            "Délai (en secondes) pendant lequel une instance peut rester en reddot "
            "avant d'être reset automatiquement. Utilisez la molette de la souris pour modifier."
        )
        self.spin_reddot_relaunch_delay.valueChanged.connect(
            self.on_change_reddot_relaunch_delay
        )

        default_screen_to_use = screen_to_use()
        self.spin_screen_to_use = CustomSpinBox(
            self,
            min_value=1,
            max_value=16,
            initial_value=default_screen_to_use,
            suffix="",
        )
        self.spin_screen_to_use.setToolTip(
            "Écran des lancements manuels, programmés et de la mise au premier plan.\n"
            "1 = écran tout à gauche, 2 = celui à sa droite, etc."
        )
        self.spin_screen_to_use.valueChanged.connect(self.on_change_screen_to_use)

        self.spin_card_height = CustomSpinBox(
            self, min_value=MIN_CARD_HEIGHT, max_value=MAX_CARD_HEIGHT,
            initial_value=instance_card_height(),
        )
        self.spin_card_height.setToolTip(
            f"Hauteur des cartes en mode normal et compact ({MIN_CARD_HEIGHT} à "
            f"{MAX_CARD_HEIGHT} px, par défaut {DEFAULT_CARD_HEIGHT} px)."
        )
        self.spin_card_height.valueChanged.connect(self.on_change_card_height)

        # ComboBox : Mode pour le chargement d'une config (load_only / load_and_launch)
        self.chk_instance_launch = QCheckBox("Load and launch")
        self.chk_instance_launch.setChecked(str(default_inst_mode) == "load_and_launch")
        self.chk_instance_launch.setToolTip(
            "Coché : load_and_launch — Décoché : load_only"
        )
        self.chk_instance_launch.stateChanged.connect(
            self.on_toggle_instance_launch_mode
        )

        # Widgets autopilote (seront ajoutés au CollapsibleGroupBox)
        self.chk_autopilot = QCheckBox("Activer l'autopilote")
        self.chk_autopilot.setChecked(self.autopilot_enabled)
        self.chk_autopilot.stateChanged.connect(self.on_toggle_autopilot)

        # Checkbox : décoché = load_only, coché = load_and_launch
        self.chk_autopilot_launch = QCheckBox("Load and launch")
        self.chk_autopilot_launch.setChecked(
            str(self.autopilot_mode) == "load_and_launch"
        )
        self.chk_autopilot_launch.setToolTip(
            "Coché : load_and_launch — Décoché : load_only"
        )
        self.chk_autopilot_launch.stateChanged.connect(self.on_toggle_autopilot_mode)

        self.lbl_autopilot_status = QLabel("-")
        self.lbl_autopilot_status.setObjectName("ExtraLabel")

        self.btn_ap_load_plan = QPushButton("📂 Charger planning")
        self.btn_ap_save_plan = QPushButton("💾 Enregistrer planning")
        self.btn_ap_force_eval = QPushButton("⚡ Forcer évaluation")
        for b in (self.btn_ap_load_plan, self.btn_ap_save_plan, self.btn_ap_force_eval):
            b.setCursor(Qt.PointingHandCursor)
        self.btn_ap_load_plan.clicked.connect(self.on_autopilot_load_plan)
        self.btn_ap_save_plan.clicked.connect(self.on_autopilot_save_plan)
        self.btn_ap_force_eval.clicked.connect(self.evaluate_autopilot_now)

        # --- Nouveau: empêcher l'autopilote d'écraser les instances ---
        self.chk_autopilot_overwrite = QCheckBox("Overwrite")
        try:
            init_ap_overwrite = bool(
                _prefs.get("autopilot", {}).get("overwrite", False)
            )
        except Exception:
            init_ap_overwrite = False
        self.chk_autopilot_overwrite.setChecked(init_ap_overwrite)
        self.chk_autopilot_overwrite.stateChanged.connect(
            self.on_toggle_autopilot_overwrite
        )

        self.configDock = QWidget()
        self.configDock.setObjectName("ConfigDock")
        dock_layout = QVBoxLayout(self.configDock)
        dock_layout.setContentsMargins(8, 6, 8, 8)
        dock_layout.setSpacing(10)

        # Laisser les réglages défiler plutôt que de superposer leurs boutons.
        config_scroll = QScrollArea()
        config_scroll.setFrameShape(QFrame.NoFrame)
        config_scroll.setWidgetResizable(True)
        config_scroll.setHorizontalScrollBarPolicy(Qt.ScrollBarAlwaysOff)
        config_scroll.setStyleSheet(
            "QScrollBar:vertical { width: 10px; margin: 4px 2px; }"
        )
        config_content = QWidget()
        config_content.setMinimumWidth(1)
        cfg_v = QVBoxLayout(config_content)
        cfg_v.setContentsMargins(0, 0, 0, 0)
        cfg_v.setSpacing(10)
        config_scroll.setWidget(config_content)
        dock_layout.addWidget(config_scroll, 1)

        # Groupes réductibles avec sauvegarde des préférences
        inst_group_collapsible = CollapsibleGroupBox("Configs")
        try:
            inst_expanded = bool(_prefs.get("ui", {}).get("instances_expanded", True))
        except Exception:
            inst_expanded = True
        inst_group_collapsible.setExpanded(inst_expanded)
        inst_group_collapsible.toggle.connect(
            lambda: self._save_collapse_pref(
                "instances_expanded", inst_group_collapsible.isExpanded()
            )
        )

        inst_group_collapsible.addWidget(self.chk_auto_reddot_relaunch)
        inst_group_collapsible.addWidget(self.chk_hb_history)
        inst_group_collapsible.addWidget(self.chk_euro_counter)
        inst_group_collapsible.addWidget(self.chk_always_on_top)
        # inst_group_collapsible.addWidget(self.btn_save_cfg)
        # inst_group_collapsible.addWidget(self.btn_load_cfg)
        # Checkbox: overwrite existing instances when loading a config
        # self.chk_overwrite_instances = QCheckBox("Overwrite")
        # récupérer valeur initiale depuis les prefs (par défaut True)
        # try:
        #     init_overwrite = bool(
        #         _prefs.get("instances", {}).get("overwrite_on_load", True)
        #     )
        # except Exception:
        #     init_overwrite = True
        # self.chk_overwrite_instances.setChecked(init_overwrite)
        # self.chk_overwrite_instances.stateChanged.connect(
        #     self.on_toggle_overwrite_instances
        # )
        # inst_group_collapsible.addWidget(self.chk_overwrite_instances)

        # nouveaux champs pour instances (label + stepper sur une seule ligne)
        def _add_spin_row(label_text: str, spin: CustomSpinBox):
            row = QHBoxLayout()
            row.setContentsMargins(0, 0, 0, 0)
            row.setSpacing(8)
            lbl = QLabel(label_text)
            lbl.setStyleSheet("color:#cbd5e1; font-size:12px;")
            lbl.setWordWrap(True)
            lbl.setToolTip(spin.toolTip())
            row.addWidget(lbl, 1)
            row.addWidget(spin, 0, Qt.AlignRight | Qt.AlignVCenter)
            inst_group_collapsible.addLayout(row)

        _add_spin_row("Entre lancements (s)", self.spin_launch_delay)
        _add_spin_row("Seuil reddot (s)", self.spin_reddot)
        _add_spin_row("Relance reddot (s)", self.spin_reddot_relaunch_delay)
        _add_spin_row("Écran premier plan", self.spin_screen_to_use)
        _add_spin_row("Hauteur carte (px)", self.spin_card_height)
        # inst_group_collapsible.addWidget(self.chk_instance_launch)

        ap_group_collapsible = CollapsibleGroupBox("Autopilote")
        try:
            ap_expanded = bool(_prefs.get("ui", {}).get("autopilot_expanded", True))
        except Exception:
            ap_expanded = True
        ap_group_collapsible.setExpanded(ap_expanded)
        ap_group_collapsible.toggle.connect(
            lambda: self._save_collapse_pref(
                "autopilot_expanded", ap_group_collapsible.isExpanded()
            )
        )

        # Déplacer le contenu de ap_group vers ap_group_collapsible
        ap_group_collapsible.addWidget(self.chk_autopilot)
        ap_group_collapsible.addWidget(self.chk_autopilot_overwrite)
        ap_group_collapsible.addWidget(self.lbl_autopilot_status)
        ap_group_collapsible.addWidget(self.btn_ap_load_plan)
        # ap_group_collapsible.addWidget(self.btn_ap_save_plan)
        ap_group_collapsible.addWidget(self.btn_ap_force_eval)
        ap_group_collapsible.addWidget(self.chk_autopilot_launch)

        cfg_v.addWidget(inst_group_collapsible)
        cfg_v.addWidget(ap_group_collapsible)

        # GroupBox "Boutons" pour les boutons programmables
        buttons_group_collapsible = CollapsibleGroupBox("Boutons")
        try:
            buttons_expanded = bool(_prefs.get("ui", {}).get("buttons_expanded", True))
        except Exception:
            buttons_expanded = True
        buttons_group_collapsible.setExpanded(buttons_expanded)
        buttons_group_collapsible.toggle.connect(
            lambda: self._save_collapse_pref(
                "buttons_expanded", buttons_group_collapsible.isExpanded()
            )
        )

        # Conteneur pour les boutons programmables
        self.custom_buttons_container = QWidget()
        self.custom_buttons_layout = QVBoxLayout(self.custom_buttons_container)
        self.custom_buttons_layout.setContentsMargins(0, 0, 0, 0)
        self.custom_buttons_layout.setSpacing(6)

        # Bouton "Ajouter un bouton"
        self.btn_add_custom = QPushButton("➕ Ajouter un bouton")
        self.btn_add_custom.setCursor(Qt.PointingHandCursor)
        self.btn_add_custom.clicked.connect(self.on_add_custom_button)
        # Style plus sombre pour différencier des boutons programmables
        self.btn_add_custom.setStyleSheet(
            """
            QPushButton {
                background-color: #1e293b;
                color: #94a3b8;
                border: 1px solid #334155;
                border-radius: 10px;
                padding: 6px 10px;
                font-weight: 600;
            }
            QPushButton:hover {
                background-color: #334155;
                color: #cbd5e1;
                border: 1px solid #475569;
            }
            QPushButton:pressed {
                background-color: #0f172a;
            }
        """
        )

        buttons_group_collapsible.addWidget(self.custom_buttons_container)
        buttons_group_collapsible.addWidget(self.btn_add_custom)

        cfg_v.addWidget(buttons_group_collapsible)

        # Charger les boutons sauvegardés
        self._load_custom_buttons()

        # Stretch pour pousser les éléments fixes en bas
        cfg_v.addStretch(1)

        # Zone fixe en bas : bouton Panic TS (toggle fichier panic.txt)
        self.btn_panic = QPushButton("Activer Panic TS")
        self.btn_panic.setCursor(Qt.PointingHandCursor)
        self._panic_style_off = """
            QPushButton {
                background-color: #15803d;
                color: #f0fdf4;
                border-radius: 10px;
                border: 1px solid #166534;
                padding: 6px 10px;
                font-weight: 700;
            }
            QPushButton:hover {
                background-color: #16a34a;
                border-color: #15803d;
            }
            QPushButton:pressed {
                background-color: #166534;
            }
        """
        self._panic_style_on = """
            QPushButton {
                background-color: #b91c1c;
                color: #f9fafb;
                border-radius: 10px;
                border: 1px solid #7f1d1d;
                padding: 6px 10px;
                font-weight: 700;
            }
            QPushButton:hover {
                background-color: #dc2626;
                border-color: #991b1b;
            }
            QPushButton:pressed {
                background-color: #7f1d1d;
            }
        """
        self.btn_panic.clicked.connect(self.on_panic_toggle)
        self._refresh_panic_button()
        dock_layout.addWidget(self.btn_panic)

        # ----- Données & remplissage -----
        # On utilise le store global _revenue_data (protégé par _revenue_lock)
        with _revenue_lock:
            # si le fichier a déjà des valeurs (demo dans l'ancien code), on ne les perd pas :
            if not _revenue_data["servers"]:
                _revenue_data["servers"] = {
                    "Mikhal": 0.0,
                    "Dakal": 0.0,
                    "Kourial": 0.0,
                    "Rafal": 0.0,
                    "Salar": 0.0,
                    "Brial": 0.0,
                    "Draconiros": 0.0,
                    "Imagiro": 0.0,
                    "Orukam": 0.0,
                    "Hell Mina": 0.0,
                    "Tylezia": 0.0,
                    "Ombre": 0.0,
                    "Tal Kasha": 0.0,
                }
            # ensure holds exist
            _revenue_data.setdefault("holdings", {"TS": {}, "M": {}})
            for kind in ("TS", "M"):
                for s in iter_servers_in_display_order(_revenue_data["servers"].keys()):
                    _revenue_data["holdings"][kind].setdefault(s, 0)

        # expose local handle to the shared data (kept in sync via bus.revenue_updated)
        self.revenue_data = _revenue_data

        # Calcul initial
        self.update_revenue_counter()

        self.configDock.setMinimumWidth(230)
        self.configDock.setMaximumWidth(480)
        self.configDock.setSizePolicy(QSizePolicy.Preferred, QSizePolicy.Expanding)
        self.configDock.setStyleSheet(
            "#ConfigDock QPushButton { padding:5px 8px; font-size:13px; } "
            "#ConfigDock { font-size:13px; }"
        )

        # Right column
        right = QVBoxLayout()
        right.setContentsMargins(8, 6, 8, 8)
        cap2 = QLabel("Sous-contrôleurs")
        cap2.setStyleSheet("color:#93c5fd; font-weight:600;")
        right.addWidget(cap2)
        self.subs_list = QListWidget()
        self.subs_list.setObjectName("subsList")
        self.subs_list.setHorizontalScrollBarPolicy(Qt.ScrollBarAlwaysOff)
        self.subs_list.setSelectionMode(QAbstractItemView.NoSelection)
        # Réduire les marges internes du QListWidget pour maximiser l'espace des items
        self.subs_list.setContentsMargins(0, 0, 0, 0)
        right.addWidget(self.subs_list, 1)

        self.details = QGroupBox("Détails de l'instance")
        form = QFormLayout()
        # self.lbl_title       = QLabel("-")
        self.edit_title = QLineEdit()
        self.edit_title.setPlaceholderText("Nom de l'instance")
        self.edit_title.setClearButtonEnabled(True)
        self.edit_title.setMaxLength(120)
        self.edit_title.editingFinished.connect(self.on_instance_rename)
        form.addRow("Titre :", self.edit_title)
        # form.addRow("Titre :", self.edit_title)

        self.lbl_script = QLabel("-")
        self.lbl_exe = QLabel("-")
        self.lbl_last_reset = QLabel("-")  # <-- NOUVEAU
        self.lbl_status = QLabel("-")
        self.lbl_pid = QLabel("-")
        self.lbl_subs = QLabel("-")

        # form.addRow("Titre :", self.lbl_title)
        form.addRow("Script :", self.lbl_script)
        form.addRow("Exécutable :", self.lbl_exe)
        form.addRow("Last Update :", self.lbl_status)
        form.addRow(
            "Last Reset :", self.lbl_last_reset
        )  # <-- NOUVEAU (avant Last Update)

        form.addRow("PID :", self.lbl_pid)
        # form.addRow("Sous-contrôleurs :", self.lbl_subs)

        grid_btns = QGridLayout()
        grid_btns.setHorizontalSpacing(8)
        grid_btns.setVerticalSpacing(6)

        # Boutons de la fiche détail : icônes issues des prefs (ICONS) + libellés explicites
        self.btn_focus_d = QPushButton("Premier plan")
        self.btn_reload_d = QPushButton("Relancer")
        self.btn_kill_d = QPushButton("Terminer")
        self.btn_del_d = QPushButton("Supprimer")

        for b in (self.btn_focus_d, self.btn_reload_d, self.btn_kill_d, self.btn_del_d):
            b.setCursor(Qt.PointingHandCursor)
            b.setIconSize(QSize(16, 16))
            b.setMinimumWidth(0)
            b.setSizePolicy(QSizePolicy.Expanding, QSizePolicy.Fixed)

        # Appliquer les icônes configurables aux boutons de détail (si disponibles)
        focus_icon_d = get_icon("focus")
        if not focus_icon_d.isNull():
            self.btn_focus_d.setIcon(focus_icon_d)

        play_icon_d = get_icon("play")
        if not play_icon_d.isNull():
            self.btn_reload_d.setIcon(play_icon_d)

        stop_icon_d = get_icon("stop")
        if not stop_icon_d.isNull():
            self.btn_kill_d.setIcon(stop_icon_d)

        trash_icon_d = get_icon("trash")
        if not trash_icon_d.isNull():
            self.btn_del_d.setIcon(trash_icon_d)

        grid_btns.addWidget(self.btn_focus_d, 0, 0)
        grid_btns.addWidget(self.btn_reload_d, 0, 1)
        grid_btns.addWidget(self.btn_kill_d, 1, 0)
        grid_btns.addWidget(self.btn_del_d, 1, 1)

        grid_btns.setColumnStretch(0, 1)
        grid_btns.setColumnStretch(1, 1)

        form.addRow(grid_btns)
        self.details.setLayout(form)
        right.addWidget(self.details, 0)

        right_w = QWidget()
        right_w.setObjectName("DetailsPanel")
        right_w.setLayout(right)
        right_w.setMinimumWidth(240)
        right_w.setMaximumWidth(640)
        right_w.setSizePolicy(QSizePolicy.Preferred, QSizePolicy.Expanding)

        self.right_panel = right_w

        # Splitter redimensionnable (instances | config | détails)
        self.main_splitter = QSplitter(Qt.Horizontal)
        self.main_splitter.setObjectName("MainSplitter")
        # La largeur minimale du bandeau reste indépendante des panneaux ouverts.
        self.main_splitter.setSizePolicy(QSizePolicy.Ignored, QSizePolicy.Ignored)
        self.main_splitter.setChildrenCollapsible(False)
        self.main_splitter.setHandleWidth(8)
        self.main_splitter.addWidget(group)
        self.main_splitter.addWidget(self.configDock)
        self.main_splitter.addWidget(right_w)

        self.main_splitter.setStretchFactor(0, 1)
        self.main_splitter.setStretchFactor(1, 0)
        self.main_splitter.setStretchFactor(2, 0)
        self.main_splitter.setCollapsible(0, False)
        self.main_splitter.setCollapsible(1, False)
        self.main_splitter.setCollapsible(2, False)
        self._restore_splitter_sizes()
        try:
            self.main_splitter.splitterMoved.connect(
                lambda *_: self._schedule_save_splitter_sizes()
            )
        except Exception:
            pass

        # Appliquer la visibilité des panneaux (prefs / boutons header)
        self.configDock.setVisible(self.btn_toggle_config.isChecked())
        self.right_panel.setVisible(self.btn_toggle_right.isChecked())

        root = QVBoxLayout(self)
        root.setContentsMargins(8, 0, 8, 6)
        root.setSpacing(6)
        root.addWidget(self.header)
        root.addWidget(self.main_splitter, 1)

        # Timer / autopilot
        self._list_widths_dirty = True
        self._last_selection_key: Optional[frozenset] = None
        self._subs_list_title: Optional[str] = None
        self._subs_list_fp: Optional[str] = None
        self._details_cache_key: Optional[tuple] = None
        self._instances_count_cache: Optional[str] = None
        self._cached_total_eur: float = 0.0
        self._cached_active_count: int = 0
        self._cached_reddot_count: int = 0
        self._pending_bus_titles: set = set()
        self._scan_pid_light_counter = 0

        self.timer = QTimer(self)
        self.timer.timeout.connect(self.refresh_cards_and_details)
        self._sync_refresh_timer_interval()

        self.timer_autopilot = QTimer(self)
        self.timer_autopilot.timeout.connect(self.evaluate_autopilot_periodic)
        self.timer_autopilot.start(30000)

        scan_ms = int(_prefs.get("instances", {}).get("scan_pid_interval_ms", 30000))
        self.timer_pid_scan = QTimer(self)
        self.timer_pid_scan.timeout.connect(self._scan_pids_periodic)
        self.timer_pid_scan.start(max(5000, scan_ms))

        coalesce_ms = int(_prefs.get("ui", {}).get("bus_coalesce_ms", 300))
        self._bus_coalesce_timer = QTimer(self)
        self._bus_coalesce_timer.setSingleShot(True)
        self._bus_coalesce_timer.timeout.connect(self._flush_bus_coalesced_updates)
        self._bus_coalesce_timer.setInterval(max(50, coalesce_ms))

        self._global_dot_debounce_timer = QTimer(self)
        self._global_dot_debounce_timer.setSingleShot(True)
        self._global_dot_debounce_timer.timeout.connect(self.update_global_dot)
        self._global_dot_debounce_timer.setInterval(200)

        bus.new_instance.connect(self._queue_bus_update)
        bus.instance_updated.connect(self._queue_bus_update)
        bus.instance_removed.connect(self.on_bus_remove)
        # NOUVEAU : reset => kill + relaunch
        bus.reset_instance.connect(self.on_bus_reset_instance)
        bus.goodbye_kill.connect(self.on_bus_goodbye_kill)  # NEW
        bus.orphan_cleanup_finished.connect(self._on_orphan_cleanup_finished)

        # connect bus signal pour recevoir les mises à jour venant de Flask / fetch
        bus.revenue_updated.connect(self._on_revenue_updated)

        self.btn_focus_d.clicked.connect(
            lambda: self.on_card_focus(self.selected_title() or "")
        )
        self.btn_reload_d.clicked.connect(
            lambda: self.on_card_relaunch(self.selected_title() or "")
        )
        self.btn_kill_d.clicked.connect(
            lambda: self.on_card_kill(self.selected_title() or "")
        )
        self.btn_del_d.clicked.connect(
            lambda: self.on_card_delete(self.selected_title() or "")
        )

        # Charger ordre existant (sinon liste vide).
        # On conserve l'ordre pour le DnD, mais on ne pré-remplit plus _instances
        # afin de n'afficher par défaut que les instances définies dans Instances.json
        # (via la préférence "autoload_instances_file").
        self.instance_order: List[str] = list(
            _prefs.get("instances", {}).get("order", [])
        )

        # brancher le signal DnD
        self.list.orderChanged.connect(self.on_instances_reordered)
        self.list.itemSelectionChanged.connect(self.update_card_selection_styles)

        # self.refresh_list_full()
        self.update_card_selection_styles()
        self.update_instances_count()
        self.update_global_dot()
        self.update_autopilot_state_label()
        self.refresh_list_full()

        try:
            autoload_file = get_autoload_instances_file(_prefs)
            if autoload_file and os.path.exists(autoload_file):
                with open(autoload_file, "r", encoding="utf-8") as f:
                    autos = json.load(f)

                if isinstance(autos, list):
                    for inst_data in autos:
                        title = inst_data.get("title")
                        ctrl = inst_data.get("controller")

                        if not title or not ctrl:
                            continue

                        rec = self._normalize_instance_record(inst_data)

                        with _state_lock:
                            # Déjà présente (souvent via restore process) :
                            # on complète controller/exe manquants, on ne recrée pas.
                            if title in _instances:
                                inst = _instances[title]
                                apply_disk_record_to_instance(inst, rec)
                                _instances[title] = inst
                                continue

                        inst = InstanceState(title)
                        inst.controller_path = rec.get("controller") or ctrl
                        if rec.get("exe"):
                            exe_cand = rec["exe"]
                            if os.path.exists(exe_cand):
                                inst.exe_path = exe_cand
                            else:
                                resolved = resolve_path_from_bot_root(
                                    _prefs, exe_cand, exe_cand
                                )
                                inst.exe_path = (
                                    resolved
                                    if resolved and os.path.exists(resolved)
                                    else exe_cand
                                )
                        if rec.get("images"):
                            inst.images_dir = rec["images"]
                        try:
                            inst.ratio = float(rec.get("ratio") or 0.5)
                        except Exception:
                            inst.ratio = 0.5

                        # Force état ARRETÉ propre
                        inst.pid = None
                        inst.last_heartbeat = 0
                        inst.stopped = True  # <--- IMPORTANT : couleur = gris
                        inst.awaiting_first_hb = False  # <--- sinon jaune
                        inst.restored_recently = False  # <--- évite violet au lancement

                        # On enregistre l'instance
                        _instances[title] = inst

                        # création du widget visuel (sur thread GUI)
                        QTimer.singleShot(
                            0, lambda t=title, i=inst: self._ensure_item(t, i)
                        )

                QTimer.singleShot(
                    0,
                    lambda: (
                        self.refresh_list_full(),
                        self.update_global_dot(),
                        self.update_instances_count(),
                    ),
                )

        except Exception as e:
            print("Autoload instances failed:", e)

        self._start_hourly_state_webhook_scheduler()

        # Démarrage du bot Discord si activé dans les préférences
        try:
            global _discord_bot
            discord_bot_cfg = _prefs.get("discord_bot", {})
            if discord_bot_cfg.get("enabled", False):
                token = discord_bot_cfg.get("token", "")
                channel_id = discord_bot_cfg.get("channel_id", 0)

                if token and channel_id:
                    _discord_bot.start(token, channel_id)
                    app_log_info(f"Bot Discord démarré : channel_id={channel_id}")
                else:
                    app_log_warn(
                        "Bot Discord activé mais token ou channel_id manquant dans les préférences"
                    )
        except Exception as e:
            app_log_error(f"Erreur lors du démarrage du bot Discord: {e}")

        # Appliquer l'épingle au premier plan si demandé (avant le premier show)
        if self.chk_always_on_top.isChecked():
            try:
                self.setWindowFlags(self.windowFlags() | Qt.WindowStaysOnTopHint)
            except Exception:
                pass

    def eventFilter(self, obj, event):
        if obj is self.list and event.type() == QEvent.Resize:
            self._list_widths_dirty = True
            self._adjust_item_widths()
        return super().eventFilter(obj, event)

    def on_instance_rename(self):
        """Renomme une instance lorsqu'on modifie le champ 'Titre' dans le panneau de détails."""
        if not hasattr(self, "edit_title"):
            return

        new_title = self.edit_title.text().strip()
        if not new_title:
            return

        old_title = getattr(self, "current_instance_title", None)
        if not old_title or new_title == old_title:
            return

        # Ne jamais afficher de QMessageBox sous _state_lock (deadlock/crash)
        with _state_lock:
            inst = _instances.pop(old_title, None)
        if not inst:
            QMessageBox.warning(
                self, "Erreur", f"L'instance '{old_title}' n'existe plus."
            )
            return

        with _state_lock:
            new_title_exists = new_title in _instances
        if new_title_exists:
            with _state_lock:
                _instances[old_title] = inst
            QMessageBox.warning(
                self, "Erreur", f"Une instance '{new_title}' existe déjà."
            )
            self.edit_title.setText(old_title)
            return

        # 1) maj instance + ordre
        with _state_lock:
            inst.title = new_title
            _instances[new_title] = inst
            self.current_instance_title = new_title
            try:
                if hasattr(self, "instance_order") and self.instance_order:
                    self.instance_order = [
                        new_title if t == old_title else t for t in self.instance_order
                    ]
                    _prefs.setdefault("instances", {})["order"] = list(
                        self.instance_order
                    )
                    save_prefs(_prefs)
            except Exception:
                pass

        # 2) rafraîchir la liste + resélectionner le nouvel item
        self.refresh_list_full()
        try:
            it = self._get_item_by_title(new_title)
            if it:
                self.list.setCurrentItem(it)
        except Exception:
            pass

        self.update_selected_details()
        app_log_info(f"Instance renommée : {old_title} -> {new_title}")

    def _on_revenue_updated(self):
        """Handler appelé quand _revenue_data a changé (Flask ou fetch)."""
        try:
            # recharge la référence locale (pointer vers le store global)
            with _revenue_lock:
                self.revenue_data = _revenue_data
            # met à jour le compteur (UI thread)
            QTimer.singleShot(0, self.update_revenue_counter)
        except Exception:
            pass

    def _update_card_buttons_state(
        self, title: str, inst: InstanceState, card_widget: QWidget
    ):
        """Active/désactive les boutons de la carte selon l'état courant."""
        try:
            running = self._is_instance_running(inst)
            if getattr(card_widget, "_last_reload_running", None) == running:
                return
            card_widget._last_reload_running = running
            if hasattr(card_widget, "btn_reload") and card_widget.btn_reload:
                card_widget.btn_reload.setEnabled(not running)
                card_widget.btn_reload.setToolTip(
                    "L'instance tourne déjà (heartbeat/PID/HWND OK)"
                    if running
                    else "Relancer l'instance arrêtée"
                )
        except Exception:
            pass

    def _reset_instance_order(self):
        """Vide l'ordre des instances côté mémoire + prefs, puis persiste."""
        try:
            self.instance_order.clear()  # vide la liste en mémoire
        except AttributeError:
            self.instance_order = []

        _prefs.setdefault("instances", {})["order"] = []
        save_prefs(_prefs)

    def _card_width(self) -> int:
        return (
            CARD_WIDTH_COMPACT
            if getattr(self, "_compact_instances", False)
            else CARD_WIDTH
        )

    def _adjust_item_widths(self):
        if not getattr(self, "_list_widths_dirty", True):
            return
        self._list_widths_dirty = False
        size = QSize(self._card_width(), instance_card_height())
        for i in range(self.list.count()):
            it = self.list.item(i)
            if it and it.sizeHint() != size:
                it.setSizeHint(size)

    def _sync_refresh_timer_interval(self):
        try:
            ui = _prefs.setdefault("ui", {})
            # Migrer d'anciennes valeurs (1s / 2.5s / 15s) → 5s
            _old_refresh = {1000, 2500, 15000}
            if ui.get("refresh_interval_active_ms") in _old_refresh:
                ui["refresh_interval_active_ms"] = 5000
            if ui.get("refresh_interval_inactive_ms") in _old_refresh:
                ui["refresh_interval_inactive_ms"] = 5000
            if self.isMinimized() or not self.isActiveWindow():
                ms = int(ui.get("refresh_interval_inactive_ms", 5000))
            else:
                ms = int(ui.get("refresh_interval_active_ms", 5000))
        except Exception:
            ms = 5000
        ms = max(500, ms)
        if self.timer.interval() != ms:
            self.timer.setInterval(ms)
        if not self.timer.isActive():
            self.timer.start(ms)

    def changeEvent(self, event):
        super().changeEvent(event)
        try:
            if event.type() in (
                QEvent.Type.WindowStateChange,
                QEvent.Type.ActivationChange,
            ):
                self._sync_refresh_timer_interval()
        except Exception:
            pass

    def _schedule_global_dot_update(self):
        try:
            if not self._global_dot_debounce_timer.isActive():
                self._global_dot_debounce_timer.start()
        except Exception:
            self.update_global_dot()

    def _queue_bus_update(self, title: str):
        if title:
            self._pending_bus_titles.add(title)
        try:
            if not self._bus_coalesce_timer.isActive():
                ms = int(_prefs.get("ui", {}).get("bus_coalesce_ms", 300))
                self._bus_coalesce_timer.start(max(50, ms))
        except Exception:
            self._flush_bus_coalesced_updates()

    def _flush_bus_coalesced_updates(self):
        titles = list(self._pending_bus_titles)
        self._pending_bus_titles.clear()
        if not titles:
            return
        selected = self.selected_title()
        need_details = False
        need_subs = False
        for t in titles:
            with _state_lock:
                inst = _instances.get(t)
            if inst:
                self._ensure_item(t, inst)
            if t == selected:
                need_details = True
                need_subs = True
        if need_details:
            self.update_selected_details(force=True)
        if need_subs:
            self.update_sub_list()
        self._schedule_global_dot_update()
        self.update_instances_count()

    @staticmethod
    def fmt_last_update(ts: float, with_label: bool = False) -> str:
        if not ts or ts <= 0:
            return "Last Update : -" if with_label else "-"
        try:
            hhmm = datetime.fromtimestamp(ts).strftime("%H:%M")
            return f"Last Update : {hhmm}" if with_label else hhmm
        except Exception:
            return "Last Update : -" if with_label else "-"

    @staticmethod
    def _effective_last_update_ts(inst: InstanceState) -> float:
        """
        Timestamp pour « Last Update » (carte + panneau détails) :
        avec sous-contrôleurs → plus ancienne ts parmi eux (celui le plus en retard) ;
        sinon heartbeat principal de l'instance.
        """
        try:
            sm = getattr(inst, "sub_map", None) or {}
            if not sm:
                return float(getattr(inst, "last_heartbeat", 0) or 0)
            subs_ts = []
            for _, info in sm.items():
                try:
                    ts = (
                        float(info.get("ts"))
                        if isinstance(info, dict) and info.get("ts") is not None
                        else float(info)
                    )
                    if ts > 0:
                        subs_ts.append(ts)
                except Exception:
                    continue
            if subs_ts:
                return float(min(subs_ts))
            return float(getattr(inst, "last_heartbeat", 0) or 0)
        except Exception:
            return float(getattr(inst, "last_heartbeat", 0) or 0)

    def _age_to_red(self, age_s: float, stopped: bool) -> bool:
        if stopped:
            return False
        return age_s >= HEARTBEAT_RED_S

    def instance_color(self, inst: InstanceState) -> str:
        # File d'attente "Lancer tout" : turquoise tant que pas encore lancé
        try:
            title = getattr(inst, "title", None) or ""
            if title and title in getattr(self, "_bulk_launch_pending", set()):
                return CLR_TURQUOISE
        except Exception:
            pass
        # instance "vide" : jaune pendant attente fenêtre, bleu une fois détectée, gris si stoppée
        if getattr(inst, "manual_empty", False):
            if inst.stopped:
                return CLR_GREY
            if getattr(inst, "awaiting_first_hb", False):
                return CLR_YELLOW
            return CLR_BLUE

        if inst.stopped:
            return CLR_GREY
        # restored_recently doit primer pour montrer violet
        if getattr(inst, "restored_recently", False):
            return CLR_PURPLE
        if inst.awaiting_first_hb:
            return CLR_YELLOW
        now = time.time()
        age_main = (now - inst.last_heartbeat) if inst.last_heartbeat else 1e9
        worst_red = self._age_to_red(age_main, inst.stopped)
        # sub_map values are dicts {"alias":..., "ts": ...}
        for _, info in inst.sub_map.items():
            try:
                ts = (
                    float(info.get("ts"))
                    if isinstance(info, dict) and info.get("ts") is not None
                    else float(info)
                )
            except Exception:
                ts = 0.0
            age = (now - ts) if ts else 1e9
            if self._age_to_red(age, inst.stopped):
                worst_red = True
                break
        return CLR_RED if worst_red else CLR_GREEN

    def sub_status_color(self, last_ts: float, stopped: bool) -> str:
        if stopped:
            return CLR_GREY
        now = time.time()
        age = (now - last_ts) if last_ts else 1e9
        return CLR_RED if self._age_to_red(age, stopped) else CLR_GREEN

    def _is_instance_running(self, inst: InstanceState) -> bool:
        """Considère l'instance 'en cours' si (non stoppée) et (PID/HWND vivants ou HB récent)."""
        try:
            if inst.stopped:
                return False
            pid_ok = is_pid_alive(inst.pid)
            hwnd_ok = is_hwnd_valid(inst.hwnd)
            hb_ok = False
            if inst.last_heartbeat and inst.last_heartbeat > 0:
                hb_ok = (time.time() - float(inst.last_heartbeat)) < float(
                    HEARTBEAT_RED_S
                )
            return pid_ok or hwnd_ok or hb_ok
        except Exception:
            return False

    def instance_severity(self, inst: InstanceState) -> int:
        if inst.stopped:
            return 3
        if inst.awaiting_first_hb:
            return 1
        now = time.time()
        age_main = (now - inst.last_heartbeat) if inst.last_heartbeat else 1e9
        if self._age_to_red(age_main, inst.stopped):
            return 2
        for _, info in inst.sub_map.items():
            try:
                ts = (
                    float(info.get("ts"))
                    if isinstance(info, dict) and info.get("ts") is not None
                    else float(info)
                )
            except Exception:
                ts = 0.0
            age = (now - ts) if ts else 1e9
            if self._age_to_red(age, inst.stopped):
                return 2
        return 0

    def global_status_color(self) -> str:
        with _state_lock:
            if not _instances:
                return CLR_GREY
            any_red = False
            any_yellow = False
            all_grey = True
            has_non_empty_instance = (
                False  # Tracker si on a au moins une instance non-vide
            )
            for inst in _instances.values():
                # Ignorer les instances vides (voyant bleu) pour le calcul du statut global
                if getattr(inst, "manual_empty", False):
                    continue
                has_non_empty_instance = True
                sev = self.instance_severity(inst)
                if sev != 3:
                    all_grey = False
                if sev == 2:
                    any_red = True
                    break
                elif sev == 1:
                    any_yellow = True
            # Si toutes les instances sont vides, retourner gris
            if not has_non_empty_instance:
                return CLR_GREY
            if any_red:
                return CLR_RED
            if any_yellow:
                return CLR_YELLOW
            if all_grey:
                return CLR_GREY
            return CLR_GREEN

    def update_global_dot(self):
        """
        Met à jour le voyant global AnkaMaster.
        Si le voyant passe au ROUGE, déclenche une alerte (flash + notif).
        Si le voyant passe au VERT (depuis ROUGE uniquement), déclenche l'action Discord.
        Note : Le passage JAUNE → VERT ne déclenche rien.
        """
        try:
            new_color = self.global_status_color()
        except Exception:
            # Très défensif : ne jamais casser la boucle d'update
            try:
                self.global_dot.set_color(self.global_status_color())
            except Exception:
                pass
            return

        # Applique toujours la nouvelle couleur
        try:
            self.global_dot.set_color(new_color)
        except Exception:
            pass

        old_color = getattr(self, "_last_global_color", CLR_GREY)
        first = getattr(self, "_first_global_dot_update", False)

        # Aucun changement de couleur → rien à logger / aucune action
        if (not first) and new_color == old_color:
            return

        # Transition vers ROUGE (on ignore la toute première mise à jour au démarrage)
        if (not first) and new_color == CLR_RED and old_color != CLR_RED:
            try:
                self._on_global_red_alert()
            except Exception as e:
                print(f"[ALERT] erreur alerte rouge globale: {e}")

        # Transition vers VERT (UNIQUEMENT depuis ROUGE) - Action Discord
        # Note : Le passage JAUNE → VERT ne déclenche RIEN côté Discord, mais on le log
        if (not first) and new_color == CLR_GREEN and old_color == CLR_RED:
            app_log_info(
                f"🔄 Transition ROUGE → VERT détectée (old={old_color}, new={new_color})"
            )
            try:
                self._on_global_green_recovery()
            except Exception as e:
                app_log_error(f"[RECOVERY] erreur lors de la récupération verte: {e}")
        elif (not first) and new_color == CLR_GREEN and old_color == CLR_YELLOW:
            app_log_info(
                f"ℹ️ Transition JAUNE → VERT (old={old_color}, new={new_color})"
            )

        self._last_global_color = new_color
        self._first_global_dot_update = False

    def _on_global_red_alert(self):
        """
        Appelé une seule fois à chaque transition du voyant global vers ROUGE.
        - Si la fenêtre AnkaMaster n'est pas active, on fait clignoter le bouton
          dans la barre des tâches via FlashWindowEx.
        - On affiche également une notification système (systray) si possible.
        """
        # 1) Flash dans la barre des tâches si la fenêtre n'a pas le focus
        try:
            if not self.isActiveWindow():
                try:
                    hwnd = int(self.winId())
                except Exception:
                    hwnd = 0
                if hwnd:
                    flash_master_window(hwnd)
        except Exception as e:
            print(f"[ALERT] flash window failed: {e}")

        # 2) Notification systray (optionnelle)
        try:
            if getattr(self, "_tray_icon", None) is not None:
                self._tray_icon.showMessage(
                    f"{APP_DISPLAY_NAME} - alerte",
                    "Au moins une instance est en ROUGE (plus de heartbeat / sous-contrôleur).",
                    QSystemTrayIcon.Warning,
                    5000,  # ms
                )
        except Exception as e:
            print(f"[ALERT] systray notification failed: {e}")

        # 3) Envoi optionnel d'un webhook Discord (simple)
        try:
            if getattr(self, "discord_alert_enabled", False):
                send_discord_hook()
        except Exception as e:
            print(f"[ALERT] discord hook failed: {e}")

        # 4) Envoi de l'alerte via le bot Discord (si activé)
        # Permet au bot d'éditer le message plus tard (un bot ne peut éditer que ses propres messages)
        try:
            global _discord_bot
            discord_bot_enabled = _prefs.get("discord_bot", {}).get("enabled", False)

            if discord_bot_enabled and _discord_bot.is_running:
                # Collecter les instances en rouge pour l'alerte
                red_instances = []
                now_ts = datetime.now().strftime("%d/%m/%Y %H:%M:%S")
                now = time.time()

                try:
                    with _state_lock:
                        for title, inst in _instances.items():
                            if inst.stopped:
                                continue
                            age_main = (
                                (now - inst.last_heartbeat)
                                if inst.last_heartbeat
                                else 1e9
                            )
                            is_red = age_main >= HEARTBEAT_RED_S
                            if not is_red:
                                for _, info in inst.sub_map.items():
                                    try:
                                        ts = (
                                            float(info.get("ts"))
                                            if isinstance(info, dict)
                                            and info.get("ts") is not None
                                            else float(info)
                                        )
                                    except Exception:
                                        ts = 0.0
                                    age = (now - ts) if ts else 1e9
                                    if age >= HEARTBEAT_RED_S:
                                        is_red = True
                                        break
                            if is_red:
                                red_instances.append(title)
                except Exception:
                    pass

                red_count = len(red_instances)
                instances_list = (
                    ", ".join(red_instances[:20]) if red_instances else "Aucune"
                )
                if len(red_instances) > 20:
                    instances_list += f" ... (+{len(red_instances)-20} autres)"

                # Envoyer l'alerte via le bot
                _discord_bot.send_red_alert(red_count, instances_list, now_ts)
        except Exception as e:
            app_log_error(f"Erreur lors de l'envoi de l'alerte via le bot Discord: {e}")

    def _on_global_green_recovery(self):
        """
        Appelé une seule fois à chaque transition du voyant global vers VERT.
        Vérifie d'abord si le dernier message Discord est une alerte rouge avant d'agir.
        """
        global _discord_bot
        global _prefs

        app_log_info("🟢 Transition vers VERT détectée, vérification Discord...")

        try:
            if getattr(self, "discord_alert_enabled", False):
                send_discord_hook_success()
        except Exception as e:
            print(f"[ALERT] discord hook failed: {e}")

        # try:
        #     # Vérifier si le bot Discord est activé dans les préférences
        #     discord_bot_enabled = _prefs.get("discord_bot", {}).get("enabled", False)
        #     app_log_info(f"   discord_bot_enabled = {discord_bot_enabled}")

        #     if _discord_bot:
        #         app_log_info(f"   _discord_bot.is_running = {_discord_bot.is_running}")
        #     else:
        #         app_log_info(f"   _discord_bot = None")

        #     if discord_bot_enabled and _discord_bot and _discord_bot.is_running:
        #         # Récupérer le mode de récupération (par défaut: "edit_and_notify")
        #         recovery_mode = _prefs.get("discord_bot", {}).get("recovery_mode", "edit_and_notify")
        #         limit = _prefs.get("discord_bot", {}).get("clear_limit", 100)

        #         app_log_info(f"✅ Conditions remplies, appel de check_and_resolve_alert (mode={recovery_mode})")

        #         # NOUVELLE LOGIQUE : Vérifier d'abord si le dernier message est une alerte rouge
        #         _discord_bot.check_and_resolve_alert(recovery_mode, limit)

        #     else:
        #         app_log_info("❌ Bot Discord non activé ou non démarré, pas d'action")

        # except Exception as e:
        #     app_log_error(f"❌ Erreur lors de la récupération verte: {e}")
        #     import traceback
        #     app_log_error(f"   Traceback: {traceback.format_exc()}")

    def update_instances_count(self):
        """Met à jour le grand label 'Instances' avec total + actives."""
        try:
            with _state_lock:
                instances_snapshot = list(_instances.values())
        except Exception:
            instances_snapshot = []

        active = 0
        reddot = 0
        for inst in instances_snapshot:
            try:
                if self._is_instance_running(inst):
                    active += 1
                if self._is_instance_reddot(inst):
                    reddot += 1
            except Exception:
                continue

        self._cached_active_count = active
        self._cached_reddot_count = reddot
        self._sync_actives_tab_highlight(active > 0)

        active_label = "instance" if active == 1 else "instances"
        txt = f"{active} {active_label}"

        if txt == getattr(self, "_instances_count_cache", None):
            return
        self._instances_count_cache = txt
        try:
            self.lbl_instances_big.setText(txt)
        except Exception:
            pass

    def _sync_actives_tab_highlight(self, has_running: bool):
        """Vert sur l'onglet Actives seulement s'il existe ≥1 instance active."""
        bar = getattr(self, "instances_filter_tabs", None)
        if bar is None:
            return
        if isinstance(bar, InstancesFilterTabBar):
            bar.set_has_running(has_running)
            return
        flag = "true" if has_running else "false"
        if str(bar.property("hasRunning")) == flag:
            return
        bar.setProperty("hasRunning", flag)
        bar.style().unpolish(bar)
        bar.style().polish(bar)
        bar.update()

    def update_revenue_counter(self):
        """Total € = Σ (kamas_TS + kamas_M) × prix_moyen_EUR/M (moyenne des sites scrapés)."""
        try:
            with _revenue_lock:
                snap = {
                    "price_sources": dict(_revenue_data.get("price_sources") or {}),
                    "servers": dict(_revenue_data.get("servers") or {}),
                }
                holds = _revenue_data.get("holdings") or {"TS": {}, "M": {}}

            servers = _servers_eur_for_holdings(snap)
            total = 0.0
            for srv, price in servers.items():
                p = float(price)
                qty = int(holds.get("TS", {}).get(srv, 0)) + int(
                    holds.get("M", {}).get(srv, 0)
                )
                total += qty * p

            self._cached_total_eur = total
            self.panel_euros.setText(f"{total:.2f} €")
        except Exception:
            self._cached_total_eur = 0.0
            self.panel_euros.setText("0 €")

    def _start_hourly_state_webhook_scheduler(self):
        """Planifie l'envoi du webhook état à chaque heure à :01."""
        self._schedule_next_hourly_state_webhook()

    def _schedule_next_hourly_state_webhook(self):
        now = datetime.now()
        next_tick = now.replace(minute=1, second=0, microsecond=0)
        if now >= next_tick:
            next_tick += timedelta(hours=1)
        delay_ms = max(1000, int((next_tick - now).total_seconds() * 1000))
        QTimer.singleShot(delay_ms, self._on_hourly_state_webhook_tick)

    def _on_hourly_state_webhook_tick(self):
        try:
            send_discord_hook_state(
                self._cached_total_eur,
                self._cached_active_count,
                self._cached_reddot_count,
            )
        except Exception as e:
            print(f"[DISCORD STATE] tick failed: {e}")
        self._schedule_next_hourly_state_webhook()

    def open_revenue_window(self):
        """Ouvre la fenêtre de détails €."""
        try:
            dlg = RevenueDialog(self, self.revenue_data)
            dlg.exec()
        except Exception as e:
            QMessageBox.warning(
                self, "Erreur", f"Impossible d'ouvrir la fenêtre €:\n{e}"
            )

    def _get_item_by_title(self, title: str) -> Optional[QListWidgetItem]:
        for i in range(self.list.count()):
            it = self.list.item(i)
            if it.data(Qt.UserRole) == title:
                return it
        return None

    def _instances_filter_mode(self) -> str:
        """Retourne 'all' | 'active' | 'auto' | 'manual' selon l'onglet actif."""
        try:
            idx = int(self.instances_filter_tabs.currentIndex())
        except Exception:
            return "all"
        modes = ("all", "active", "auto", "manual")
        return modes[idx] if 0 <= idx < len(modes) else "all"

    def _sync_instances_filter_tab_style(self):
        """Applique le style vert sélectionné seulement si Actives + ≥1 instance active."""
        bar = getattr(self, "instances_filter_tabs", None)
        if bar is None:
            return
        mode = self._instances_filter_mode()
        has_running = bool(getattr(self, "_cached_active_count", 0))
        if isinstance(bar, InstancesFilterTabBar):
            has_running = bool(bar._has_running)
        bar.setProperty("filterMode", mode)
        bar.setProperty("hasRunning", "true" if has_running else "false")
        # Force le recalcul du QSS (propriété dynamique)
        bar.style().unpolish(bar)
        bar.style().polish(bar)
        bar.update()

    def _instance_matches_filter(
        self, inst: Optional[InstanceState], mode: Optional[str] = None
    ) -> bool:
        if not inst:
            return False
        if mode is None:
            mode = self._instances_filter_mode()
        if mode == "all":
            return True
        if mode == "active":
            try:
                return self._is_instance_running(inst)
            except Exception:
                return False
        is_manual = bool(getattr(inst, "manual_empty", False))
        if mode == "manual":
            return is_manual
        if mode == "auto":
            return not is_manual
        return True

    def _apply_instances_filter(self):
        """Affiche/masque les cartes selon l'onglet Tout / Actives / Auto / Mano."""
        if not hasattr(self, "list") or self.list is None:
            return
        mode = self._instances_filter_mode()
        titles = []
        for i in range(self.list.count()):
            it = self.list.item(i)
            if it and it.data(Qt.UserRole):
                titles.append(it.data(Qt.UserRole))
        with _state_lock:
            snap = {t: _instances.get(t) for t in titles}
        changed = False
        for i in range(self.list.count()):
            it = self.list.item(i)
            if not it:
                continue
            title = it.data(Qt.UserRole)
            visible = self._instance_matches_filter(snap.get(title), mode)
            if it.isHidden() == (not visible):
                continue
            it.setHidden(not visible)
            changed = True
            if not visible and it.isSelected():
                it.setSelected(False)
        if changed:
            self._list_widths_dirty = True

    def _on_instances_filter_changed(self, _index: int = 0):
        self._sync_instances_filter_tab_style()
        self._apply_instances_filter()
        self._adjust_item_widths()
        self.update_card_selection_styles()
        self.update_selected_details()
        self.update_sub_list()

    def _ensure_item(self, title: str, inst: InstanceState):
        it = self._get_item_by_title(title)
        if it is None:
            it = QListWidgetItem()
            it.setData(Qt.UserRole, title)
            it.setSizeHint(QSize(self._card_width(), instance_card_height()))

            card = InstanceItemWidget(title=inst.title)
            card.set_compact_mode(getattr(self, "_compact_instances", False))

            # def _bind_click(ev, _it=it, _card=card):
            #     if ev.button() == Qt.LeftButton:
            #         sm  = self.list.selectionModel()
            #         idx = self.list.indexFromItem(_it)
            #         mods = QApplication.keyboardModifiers()

            #         if mods & Qt.ControlModifier:
            #             # Toggle uniquement, ne touche pas aux autres
            #             sm.select(idx, QItemSelectionModel.Toggle)
            #             # on change l'item courant sans toucher à la sélection existante
            #             self.list.setCurrentItem(_it, QItemSelectionModel.NoUpdate)

            #         elif mods & Qt.ShiftModifier:
            #             # Sélection en plage, on ajoute sans effacer l’existant
            #             cur = self.list.currentRow()
            #             new = self.list.row(_it)
            #             if cur < 0:
            #                 self.list.setCurrentItem(_it)
            #                 sm.select(idx, QItemSelectionModel.Select)
            #             else:
            #                 start, end = sorted((cur, new))
            #                 for r in range(start, end + 1):
            #                     sm.select(self.list.indexFromItem(self.list.item(r)),
            #                             QItemSelectionModel.Select)
            #                 self.list.setCurrentRow(new)

            #         else:
            #             # Clic simple : Clear + Select
            #             self.list.clearSelection()
            #             sm.select(idx, QItemSelectionModel.ClearAndSelect)
            #             self.list.setCurrentItem(_it)

            #         # >>> INDISPENSABLE : on consomme l’event pour éviter que Qt re-traite la sélection
            #         ev.accept()

            #         # Mets à jour visuel + panneau détails tout de suite
            #         self.update_card_selection_styles()
            #         self.update_selected_details()
            #         return

            #     # Autres boutons : comportement par défaut
            #     QWidget.mousePressEvent(_card, ev)

            # def _bind_click(ev, _it=it, _card=card, self=self):
            #     # CLIC GAUCHE sur la carte :
            #     # -> on délègue TOTALEMENT à la QListWidget pour qu’elle gère
            #     #    sélection (Ctrl/Shift OK) + drag&drop (InternalMove).
            #     if ev.button() == Qt.LeftButton:
            #         # Position du clic convertie dans les coords de la viewport de la liste
            #         vp_pos = self.list.viewport().mapFromGlobal(_card.mapToGlobal(ev.pos()))
            #         forwarded = QMouseEvent(
            #             ev.type(), vp_pos, ev.globalPosition().toPoint(),
            #             ev.button(), ev.buttons(), ev.modifiers()
            #         )
            #         # On envoie l’event à la viewport de la QListWidget
            #         QCoreApplication.sendEvent(self.list.viewport(), forwarded)
            #         return  # surtout pas ev.accept(), on laisse Qt poursuivre le flux

            #     # Pour les autres boutons (droit, milieu...), comportement par défaut du widget
            #     QWidget.mousePressEvent(_card, ev)

            def _bind_click(ev, _it=it, _card=card, self=self):
                if ev.button() == Qt.LeftButton:
                    # Pour que Suppr/Delete atteigne la liste
                    try:
                        self.list.setFocus(Qt.MouseFocusReason)
                    except Exception:
                        pass
                    # 1) Sélection immédiate (sans attendre le cycle Qt)
                    mods = ev.modifiers()
                    sm = self.list.selectionModel()
                    idx = self.list.indexFromItem(_it)

                    if mods & Qt.ControlModifier:
                        # Toggle immédiat
                        if _it.isSelected():
                            sm.select(idx, QItemSelectionModel.Deselect)
                        else:
                            sm.select(idx, QItemSelectionModel.Select)
                        self.list.setCurrentItem(_it, QItemSelectionModel.NoUpdate)
                        # Ne PAS renvoyer le clic à la QListWidget : sinon Qt
                        # re-traite la sélection et annule le toggle (Ctrl+clic « mort »).
                        self.update_card_selection_styles()
                        self.update_selected_details()
                        ev.accept()
                        return

                    if mods & Qt.ShiftModifier:
                        # Shift+clic sur une instance stoppée → la lancer
                        title = getattr(_card, "title_id", None) or (
                            _it.data(Qt.UserRole) if _it is not None else None
                        )
                        is_stopped = False
                        if title:
                            with _state_lock:
                                inst = _instances.get(title)
                                is_stopped = bool(inst and inst.stopped)
                        if is_stopped:
                            self.list.clearSelection()
                            sm.select(idx, QItemSelectionModel.ClearAndSelect)
                            self.list.setCurrentItem(_it)
                            self.update_card_selection_styles()
                            self.update_selected_details()
                            # Ne pas peindre jaune avant spawn : on_card_relaunch le fait
                            # après les checks (évite jaune fantôme si abort / race).
                            QTimer.singleShot(
                                0, lambda t=title: self.on_card_relaunch(t)
                            )
                            ev.accept()
                            return

                        # Sinon : sélection en plage (on ajoute sans effacer)
                        cur = self.list.currentRow()
                        new = self.list.row(_it)
                        if cur < 0:
                            self.list.setCurrentItem(_it)
                            sm.select(idx, QItemSelectionModel.Select)
                        else:
                            start, end = sorted((cur, new))
                            for r in range(start, end + 1):
                                sm.select(
                                    self.list.indexFromItem(self.list.item(r)),
                                    QItemSelectionModel.Select,
                                )
                            self.list.setCurrentRow(new)
                        self.update_card_selection_styles()
                        self.update_selected_details()
                        ev.accept()
                        return

                    # Clic simple : Clear + Select
                    self.list.clearSelection()
                    sm.select(idx, QItemSelectionModel.ClearAndSelect)
                    self.list.setCurrentItem(_it)

                    # 2) MAJ immédiate du style et du panneau de détails
                    self.update_card_selection_styles()
                    self.update_selected_details()

                    # 3) Forward à la viewport pour laisser Qt gérer un éventuel DnD
                    vp_pos = self.list.viewport().mapFromGlobal(
                        _card.mapToGlobal(ev.pos())
                    )
                    forwarded = QMouseEvent(
                        ev.type(),
                        vp_pos,
                        ev.globalPosition().toPoint(),
                        ev.button(),
                        ev.buttons(),
                        ev.modifiers(),
                    )
                    QCoreApplication.sendEvent(self.list.viewport(), forwarded)
                    return  # très important : on coupe ici

                # Boutons non gauche : comportement par défaut
                QWidget.mousePressEvent(_card, ev)

            card.mousePressEvent = _bind_click
            card.requestFocus.connect(self.on_card_focus)
            card.requestRelaunch.connect(self.on_card_relaunch)
            card.requestKill.connect(self.on_card_kill)
            card.requestReset.connect(self.on_bus_reset_instance)
            card.requestDelete.connect(self.on_card_delete)
            card.requestHistory.connect(self.on_card_show_history)

            self.list.addItem(it)
            self.list.setItemWidget(it, card)
            self._list_widths_dirty = True

        card: InstanceItemWidget = self.list.itemWidget(it)
        if card:
            if not getattr(card, "_hb_history_connected", False):
                card.requestHistory.connect(self.on_card_show_history)
                card._hb_history_connected = True
            card.set_title(inst.title)
            color = self.instance_color(inst)
            extra = self.fmt_last_update(
                self._effective_last_update_ts(inst), with_label=True
            )
            card.update_status(color, extra)
            self._update_card_buttons_state(title, inst, card)

        it.setHidden(not self._instance_matches_filter(inst))

        if title not in self.instance_order:
            self.instance_order.append(title)
            _prefs.setdefault("instances", {})["order"] = list(self.instance_order)
            save_prefs(_prefs)

        self.update_card_selection_styles()

    def _ordered_titles_snapshot(self) -> List[str]:
        """Compose l’ordre final : prefs d’abord, puis titres restants."""
        with _state_lock:
            existing = list(_instances.keys())
        ordered = [t for t in self.instance_order if t in existing]
        for t in existing:
            if t not in ordered:
                ordered.append(t)
        return ordered

    def _refresh_one_card(self, title: str):
        """Rafraîchit l'affichage d'une seule carte (voyant + texte)."""
        try:
            with _state_lock:
                inst = _instances.get(title)
            if inst:
                self._ensure_item(title, inst)
                self.update_card_selection_styles()
        except Exception:
            pass

    def refresh_list_full(self):
        self._list_widths_dirty = True
        self._last_selection_key = None
        self._subs_list_title = None
        self._subs_list_fp = None
        self.list.clear()
        for title in self._ordered_titles_snapshot():
            with _state_lock:
                inst = _instances.get(title)
            if inst:
                self._ensure_item(title, inst)
                # mise à jour visuelle de la sélection
        for i in range(self.list.count()):
            it = self.list.item(i)
            w = self.list.itemWidget(it)
            if not w:
                continue
            w.set_selected(it.isSelected())
        self._apply_instances_filter()
        self._adjust_item_widths()
        self.update_selected_details()
        self.update_sub_list()
        self.update_card_selection_styles()
        self.update_instances_count()
        self.update_global_dot()

    def refresh_cards_and_details(self):
        try:
            self._sync_refresh_timer_interval()
            try:
                self._refresh_panic_button()
            except Exception:
                pass
            titles = []
            for i in range(self.list.count()):
                it = self.list.item(i)
                if not it:
                    continue
                t = it.data(Qt.UserRole)
                if t:
                    titles.append(t)

            instances_snapshot = []
            with _state_lock:
                for t in titles:
                    inst = _instances.get(t)
                    if inst:
                        instances_snapshot.append((t, inst))

            for title, inst in instances_snapshot:
                self._ensure_item(title, inst)

            self._apply_instances_filter()
            self._adjust_item_widths()
            self.update_selected_details()
            self.update_sub_list()
            self.update_card_selection_styles()
            self.update_instances_count()
            self._schedule_global_dot_update()

        except Exception as e:
            print("Timer refresh error:", e)

    def selected_title(self) -> Optional[str]:
        it = self.list.currentItem()
        return it.data(Qt.UserRole) if it else None

    def selected_titles(self) -> list:
        # Récupère le titre stocké dans Qt.UserRole pour chaque item sélectionné
        return [it.data(Qt.UserRole) for it in self.list.selectedItems() if it]

    def _on_delete_key_kill_selected(self):
        """Raccourci Suppr/Delete : terminer le process des instances sélectionnées."""
        titles = self.selected_titles()
        if not titles:
            return
        for t in titles:
            self.on_card_kill(t)
        self.update_global_dot()

    def on_select_instance(self, cur, prev):
        self.update_selected_details()
        self.update_sub_list()
        self.update_card_selection_styles()

    def update_card_selection_styles(self):
        sel_key = frozenset(
            (it.data(Qt.UserRole), it.isSelected())
            for i in range(self.list.count())
            if (it := self.list.item(i)) and it.data(Qt.UserRole)
        )
        if sel_key == getattr(self, "_last_selection_key", None):
            return
        self._last_selection_key = sel_key
        for i in range(self.list.count()):
            it = self.list.item(i)
            card = self.list.itemWidget(it)
            if not card:
                continue
            card.set_selected(it.isSelected())

    def update_selected_details(self, force: bool = False):
        """Met à jour le panneau 'Détails de l’instance' selon l’instance sélectionnée."""
        if not hasattr(self, "lbl_script"):
            return

        title = self.selected_title()
        self.selected_instance_title = title

        if not title:
            if hasattr(self, "lbl_title"):
                self.lbl_title.setText("-")
            if hasattr(self, "edit_title"):
                self.edit_title.setText("")
            self.lbl_script.setText("-")
            if hasattr(self, "lbl_exe"):
                self.lbl_exe.setText("-")
                self.lbl_exe.setToolTip("")
            self.lbl_pid.setText("-")
            self.lbl_status.setText("-")
            self.lbl_subs.setText("-")
            self.lbl_last_reset.setText("-")
            if hasattr(self, "btn_rename_instance"):
                self.btn_rename_instance.setEnabled(False)
            self._details_cache_key = None
            return

        with _state_lock:
            inst = _instances.get(title)
            if not inst:
                return

        try:
            last_reset = getattr(inst, "last_reset", 0.0)
            last_reset_txt = (
                "-"
                if not last_reset
                else datetime.fromtimestamp(float(last_reset)).strftime("%H:%M")
            )
        except Exception:
            last_reset_txt = "-"

        script_name = (
            os.path.basename(inst.controller_path) if inst.controller_path else "-"
        )
        effective_exe = (getattr(inst, "exe_path", None) or "").strip() or (EXE or "")
        exe_dir_txt = self._format_exe_dir_label(effective_exe)
        status_txt = self.fmt_last_update(
            self._effective_last_update_ts(inst), with_label=False
        )
        pid_txt = str(inst.pid) if inst.pid else "-"
        try:
            running = self._is_instance_running(inst)
        except Exception:
            running = False

        cache_key = (
            title,
            inst.title,
            script_name,
            exe_dir_txt,
            effective_exe,
            pid_txt,
            status_txt,
            last_reset_txt,
            running,
        )
        if not force and cache_key == getattr(self, "_details_cache_key", None):
            return
        self._details_cache_key = cache_key

        if hasattr(self, "lbl_title") and self.lbl_title.text() != inst.title:
            self.lbl_title.setText(inst.title)
        if hasattr(self, "edit_title") and self.edit_title.text() != inst.title:
            self.edit_title.blockSignals(True)
            self.edit_title.setText(inst.title)
            self.edit_title.setCursorPosition(len(inst.title))
            self.edit_title.blockSignals(False)

        if self.lbl_script.text() != script_name:
            self.lbl_script.setText(script_name)
        if hasattr(self, "lbl_exe"):
            if self.lbl_exe.text() != exe_dir_txt:
                self.lbl_exe.setText(exe_dir_txt)
            tip = effective_exe if effective_exe else ""
            if self.lbl_exe.toolTip() != tip:
                self.lbl_exe.setToolTip(tip)
        if self.lbl_pid.text() != pid_txt:
            self.lbl_pid.setText(pid_txt)
        if self.lbl_last_reset.text() != last_reset_txt:
            self.lbl_last_reset.setText(last_reset_txt)
        if self.lbl_status.text() != status_txt:
            self.lbl_status.setText(status_txt)

        try:
            self.btn_reload_d.setEnabled(not running)
            tip = (
                "L'instance tourne déjà (heartbeat/PID/HWND OK)"
                if running
                else "Relancer l'instance arrêtée"
            )
            if self.btn_reload_d.toolTip() != tip:
                self.btn_reload_d.setToolTip(tip)
        except Exception:
            pass

        if hasattr(self, "btn_rename_instance"):
            self.btn_rename_instance.setEnabled(True)

    # def update_selected_details(self):
    #     title = self.selected_title()
    #     self.selected_instance_title = title  # mémorise le titre courant pour on_rename_instance()
    #     if not title:
    #         self.lbl_title.setText("-"); self.lbl_script.setText("-"); self.lbl_pid.setText("-")
    #         self.lbl_status.setText("-"); self.lbl_subs.setText("-")
    #         return
    #     with _state_lock:
    #         inst = _instances.get(title)
    #         if not inst: return
    #         self.lbl_title.setText(inst.title)
    #         script_name = os.path.basename(inst.controller_path) if inst.controller_path else "-"
    #         self.lbl_script.setText(script_name)
    #         self.lbl_pid.setText(str(inst.pid) if inst.pid else "-")

    #         # NOUVEAU : Last Reset
    #         try:
    #             self.lbl_last_reset.setText(
    #                 "-" if not getattr(inst, "last_reset", 0.0) else datetime.fromtimestamp(float(inst.last_reset)).strftime("%H:%M")
    #             )
    #         except Exception:
    #             self.lbl_last_reset.setText("-")

    #         # Last Update (comme avant)
    #         self.lbl_status.setText(self.fmt_last_update(inst.last_heartbeat, with_label=False))

    #         try:
    #             running = self._is_instance_running(inst)
    #             self.btn_reload_d.setEnabled(not running)
    #             self.btn_reload_d.setToolTip(
    #                 "L'instance tourne déjà (heartbeat/PID/HWND OK)" if running else "Relancer l'instance arrêtée"
    #             )
    #         except Exception:
    #             pass
    #         # self.lbl_subs.setText(", ".join(sorted((v.get("alias") or k) for k,v in inst.sub_map.items())) if inst.sub_map else "-")
    #         # if inst.sub_map:
    #         #     subs_list = []
    #         #     for k, v in inst.sub_map.items():
    #         #         alias_raw = (v.get("alias") or k)
    #         #         alias_clean = str(alias_raw).replace("_", ":")
    #         #         subs_list.append(alias_clean)
    #         #     self.lbl_subs.setText(", ".join(sorted(subs_list)))
    #         # else:
    #         #     self.lbl_subs.setText("-")

    def remove_subcontroller_widget(self, sid: str):
        """Supprime le widget sous-contrôleur pour self.selected_instance_title."""
        title = self.selected_instance_title
        if not title:
            return

        with _state_lock:
            inst = _instances.get(title)
            if not inst:
                return

            # Retirer du state interne
            if sid in inst.sub_map:
                inst.sub_map.pop(sid, None)

        # Retirer de la liste GUI
        for i in range(self.subs_list.count()):
            item = self.subs_list.item(i)
            w = self.subs_list.itemWidget(item)
            if hasattr(w, "sid") and w.sid == sid:
                self.subs_list.takeItem(i)
                break
        self._subs_list_fp = None

        # Met à jour les voyants / états de l'instance
        try:
            bus.instance_updated.emit(title)
        except:
            pass

        # Refresh UI si nécessité
        self.update_selected_details()
        # self.refresh_instance_cards()
        self.refresh_cards_and_details()

    def update_sub_list(self, force: bool = False):
        title = self.selected_title()
        if not title:
            self._subs_list_title = None
            self._subs_list_fp = None
            if self.subs_list.count():
                self.subs_list.clear()
            return
        with _state_lock:
            inst = _instances.get(title)
            if not inst:
                return
            fp = _sub_map_fingerprint(inst.sub_map)
            stopped = inst.stopped

        if (
            not force
            and title == getattr(self, "_subs_list_title", None)
            and fp == getattr(self, "_subs_list_fp", None)
        ):
            with _state_lock:
                inst_live = _instances.get(title)
                if not inst_live:
                    return
                sub_snapshot = dict(inst_live.sub_map)
                stopped_live = inst_live.stopped
            for i in range(self.subs_list.count()):
                it = self.subs_list.item(i)
                w = self.subs_list.itemWidget(it)
                if not isinstance(w, SubctrlItemWidget):
                    continue
                info = sub_snapshot.get(w.sid)
                if info is None:
                    continue
                try:
                    ts = (
                        float(info.get("ts"))
                        if isinstance(info, dict) and info.get("ts") is not None
                        else float(info)
                    )
                    alias = (
                        str(info.get("alias", w.sid))
                        if isinstance(info, dict)
                        else str(w.sid)
                    )
                except Exception:
                    ts = 0.0
                    alias = str(w.sid)
                color = self.sub_status_color(ts, stopped_live)
                w.update_live(alias, w.sid, ts, color)
            return

        self._subs_list_title = title
        self._subs_list_fp = fp
        self.subs_list.clear()
        with _state_lock:
            inst = _instances.get(title)
            if not inst:
                return
            items = sorted(inst.sub_map.items(), key=lambda kv: str(kv[0]).lower())
            for sid, info in items:
                it = QListWidgetItem()
                # larger item height so alias + id fit
                # it.setSizeHint(QSize(self.subs_list.viewport().width() - 10, 60))
                it.setSizeHint(QSize(self.subs_list.viewport().width() - 10, 80))
                try:
                    # info should be dict {"alias":..., "ts":...}
                    alias = str(sid)
                    ts = 0.0
                    if isinstance(info, dict):
                        # prefer stored alias (may change) but sid remains the key
                        alias = str(info.get("alias") or sid)
                        try:
                            ts = float(info.get("ts") or 0.0)
                        except Exception:
                            ts = 0.0
                    else:
                        try:
                            ts = float(info)
                        except Exception:
                            ts = 0.0

                    # create widget: alias shown bold, sid shown below (stable id)
                    w = SubctrlItemWidget(alias=alias, sid=sid, last_ts=ts)
                    # color the dot by recency
                    w.dot.set_color(self.sub_status_color(ts, inst.stopped))
                    # w.requestDelete.connect(self.remove_subcontroller_widget)
                    w.requestDelete.connect(
                        lambda sid, t=title: self.remove_subcontroller_widget(sid)
                    )

                    # # ensure the name label can wrap if long
                    # try:
                    #     w.lbl_name.setWordWrap(True)
                    # except Exception:
                    #     pass

                    self.subs_list.addItem(it)
                    self.subs_list.setItemWidget(it, w)
                except Exception:
                    # ignore faulty entries
                    continue

    def _maybe_auto_relaunch(self, title: str, inst: InstanceState):
        # ANCIEN SYSTÈME DÉSACTIVÉ - Remplacé par _scan_pids_periodic qui scanne toutes les minutes
        # Ce système était trop lent car il dépendait de la sévérité de l'instance (voyant rouge)
        # Le nouveau système vérifie directement les PID toutes les minutes, indépendamment du heartbeat
        pass

    def on_card_focus(self, title: str):
        if not title:
            return

        # --- première chose : sélectionner le widget correspondant dans la liste ---
        it = self._get_item_by_title(title)
        if it:
            try:
                self.list.setCurrentItem(it)
            except Exception:
                pass

        with _state_lock:
            inst = _instances.get(title)
            if not inst:
                return
            hwnd = inst.hwnd
            if (not hwnd) and inst.pid:
                try:
                    hwnd = get_main_hwnd(int(inst.pid))
                    inst.hwnd = hwnd
                except:
                    hwnd = None

        if inst and inst.hwnd:
            bring_to_front(inst.hwnd)

    def on_card_kill(self, title: str):
        if not title:
            return
        with _state_lock:
            inst = _instances.get(title)
        if inst and inst.pid:
            try:
                terminate_process_tree(int(inst.pid), timeout=3.0)
            except Exception:
                try:
                    psutil.Process(int(inst.pid)).terminate()
                except Exception:
                    pass
        # Utiliser _mark_instance_stopped pour garantir que tous les champs sont réinitialisés
        self._mark_instance_stopped(title)

        try:
            _post_json("/goodbye", {"title": title})
        except Exception:
            pass

        try:
            bus.instance_updated.emit(title)
        except Exception:
            pass
        QTimer.singleShot(
            0,
            lambda: (
                self.update_sub_list(),
                self.update_selected_details(),
                self.update_global_dot(),
            ),
        )

    def on_card_show_history(self, title: str):
        """Ouvre la popup d'historique heartbeats (une fenêtre par titre, refresh manuel)."""
        if not title:
            return
        dlg = self._hb_history_dialogs.get(title)
        if dlg is None:
            dlg = HeartbeatHistoryDialog(self, title)
            self._hb_history_dialogs[title] = dlg

            def _on_closed(_result=None, t=title):
                if self._hb_history_dialogs.get(t) is dlg:
                    self._hb_history_dialogs.pop(t, None)

            dlg.finished.connect(_on_closed)
        else:
            dlg.refresh()
        dlg.show()
        dlg.raise_()
        dlg.activateWindow()

    def on_card_delete(self, title: str):
        if not title:
            return

        dlg = self._hb_history_dialogs.pop(title, None)
        if dlg is not None:
            try:
                dlg.close()
            except Exception:
                pass

        # tenter d'arrêter proprement (best-effort) via la méthode existante
        try:
            self.on_card_kill(title)
        except Exception:
            pass

        # supprimer de l'état global
        with _state_lock:
            if title in _instances:
                del _instances[title]
                # NEW: si on supprime la carte sélectionnée, on vide le panneau subs
                try:
                    if self.selected_title() == title:
                        self.subs_list.clear()
                except Exception:
                    pass

        # supprimer du widget list
        it = self._get_item_by_title(title)
        if it:
            row = self.list.row(it)
            self.list.takeItem(row)
            self._list_widths_dirty = True

        # mettre à jour les panneaux/details
        self.update_selected_details()
        self.update_sub_list()
        self.update_global_dot()
        self.update_instances_count()

    # def _spawn_runner_thread(self, exe, controller, images, ratio, title):
    #     t = threading.Thread(target=run_snowbot_flow, args=(exe, controller, title, images, ratio), daemon=True)
    #     t.start()
    def _spawn_runner_thread(self, exe, controller, images, ratio, title):
        # smid = str(uuid.uuid4())
        args = [f"--title={title}", f"--controller={controller}"]
        t = threading.Thread(
            target=run_snowbot_flow,
            args=(exe, controller, title, images, ratio, args),
            daemon=True,
        )
        t.start()

    def on_card_relaunch_force(self, title: str, controller_path: str):
        """Relance forcée d'une instance sans vérifier si elle est déjà running.
        Utilisé par le scan auto-relaunch après détection de crash."""
        # print(f"[DEBUG on_card_relaunch_force] {title}: DÉBUT avec controller={controller_path}")
        if not title:
            # print(f"[DEBUG on_card_relaunch_force] {title}: title vide, return")
            return

        inst, controller, exe, images, ratio = self._get_instance_launch_params(title)
        # print(f"[DEBUG on_card_relaunch_force] {title}: inst={inst}")
        if not inst:
            # print(f"[DEBUG on_card_relaunch_force] {title}: inst None, return")
            return

        # Utiliser le controller passé en paramètre (celui détecté lors du crash)
        if controller_path:
            controller = controller_path

        if not controller:
            write_app_log(f"[RELAUNCH_FORCE] '{title}': ABORT — controller introuvable")
            return

        # Killer les processus dupliqués si nécessaire
        if self._enforce_unique_title_processes(title):
            # print(f"[DEBUG on_card_relaunch_force] {title}: processus dupliqués tués")
            inst, _controller2, exe, images, ratio = self._get_instance_launch_params(
                title
            )
            if not inst:
                # print(f"[DEBUG on_card_relaunch_force] {title}: inst None après enforce, return")
                return
            # Ne pas écraser le controller forcé par un éventuel trou mémoire
            if controller_path:
                controller = controller_path
            elif _controller2:
                controller = _controller2

        if not exe:
            exe = (EXE or "").strip() or None

        write_app_log(f"[RELAUNCH_FORCE] '{title}': exe={exe} controller={controller}")

        # PAS de check _is_instance_running - on force la relance
        # print(f"[DEBUG on_card_relaunch_force] {title}: Marquage awaiting_first_hb=True, stopped=False")

        # Marquer l'instance comme "en attente du premier heartbeat" (voyant jaune)
        with _state_lock:
            inst2 = _instances.get(title)
            if inst2:
                inst2.awaiting_first_hb = True
                inst2.stopped = False
                inst2.last_heartbeat = 0.0
                inst2.pid = None  # Reset PID
                inst2.hwnd = None  # Reset HWND
                _instances[title] = inst2
        try:
            bus.instance_updated.emit(title)
        except Exception:
            pass

        # Forcer la mise à jour immédiate de l'UI
        QTimer.singleShot(0, lambda: self.refresh_cards_and_details())

        # print(f"[DEBUG on_card_relaunch_force] {title}: Envoi /register")
        try:
            _post_json(
                "/register",
                {
                    "title": title,
                    "pid": 0,
                    "hwnd": 0,
                    "controller": controller,
                    "exe": exe,
                    "images": images,
                    "ratio": ratio,
                    "touch": True,
                },
            )
        except Exception:
            pass

        # print(f"[DEBUG on_card_relaunch_force] {title}: Appel _spawn_runner_thread")
        try:
            self._spawn_runner_thread(exe, controller, images, ratio, title)
            # print(f"[DEBUG on_card_relaunch_force] {title}: _spawn_runner_thread terminé, FIN")
        except Exception as e:
            # print(f"[DEBUG on_card_relaunch_force] {title}: ERREUR dans _spawn_runner_thread: {e}")
            import traceback

            traceback.print_exc()

    def on_card_relaunch(self, title: str):
        # print(f"[DEBUG on_card_relaunch] {title}: DÉBUT")
        if not title:
            # print(f"[DEBUG on_card_relaunch] {title}: title vide, return")
            return
        inst, controller, exe, images, ratio = self._get_instance_launch_params(title)
        # print(f"[DEBUG on_card_relaunch] {title}: inst={inst}, controller={controller}")
        if not inst:
            # print(f"[DEBUG on_card_relaunch] {title}: inst None, return")
            return

        if self._enforce_unique_title_processes(title):
            # print(f"[DEBUG on_card_relaunch] {title}: enforce_unique trouvé des doublons, re-fetch params")
            inst, controller, exe, images, ratio = self._get_instance_launch_params(
                title
            )
            if not inst:
                # print(f"[DEBUG on_card_relaunch] {title}: inst None après enforce, return")
                return

        is_running = self._is_instance_running(inst)
        # print(f"[DEBUG on_card_relaunch] {title}: _is_instance_running={is_running}, inst.stopped={inst.stopped}, inst.pid={inst.pid}, inst.hwnd={inst.hwnd}")
        if is_running:
            # print(f"[DEBUG on_card_relaunch] {title}: instance considérée running, ABORT relance")
            return
        # --- Si c'est une "instance vide" lancée manuellement, on relance sans demander de controller ---
        if getattr(inst, "manual_empty", False):
            with _state_lock:
                inst.stopped = False
                inst.awaiting_first_hb = True
                inst.last_heartbeat = time.time()
                _instances[title] = inst
            try:
                bus.instance_updated.emit(title)
            except Exception:
                pass

            def _run_and_monitor_empty():
                _log_empty(f"[{title}] Relance instance vide exe={exe!r}")
                try:
                    cmd = [exe, f"--title={title}", "--empty"]
                    exe_dir = os.path.dirname(os.path.abspath(exe)) if exe else None
                    p = subprocess.Popen(
                        cmd,
                        creationflags=CREATE_NEW_CONSOLE,
                        stdout=subprocess.DEVNULL,
                        stderr=subprocess.DEVNULL,
                        text=False,
                        cwd=exe_dir,
                    )
                except Exception as e:
                    _log_empty(f"[{title}] Relance Popen ERREUR: {e}")
                    with _state_lock:
                        inst.stopped = True
                        inst.awaiting_first_hb = False
                        inst.last_heartbeat = 0.0
                        _instances[title] = inst
                    try:
                        bus.instance_updated.emit(title)
                    except Exception:
                        pass
                    return

                start_ts = time.time()
                cache_add_ankabot_process(title, p.pid)
                with _state_lock:
                    try:
                        inst.pid = int(p.pid)
                    except Exception:
                        inst.pid = inst.pid
                    _instances[title] = inst
                try:
                    bus.instance_updated.emit(title)
                except Exception:
                    pass

                try:
                    main_hwnd, main_pid = wait_for_large_window_for_process(
                        p,
                        start_ts,
                        total_timeout=MAIN_WINDOW_LAUNCH_TIMEOUT_S,
                        min_screen_ratio=0.5,
                        poll_interval=0.25,
                        log_progress=True,
                        small_title=title,
                        require_connexion_click_before_loading=(
                            APP_VARIANT == "ankabot"
                        ),
                        connexion_image=(
                            os.path.join(RESOURCES, "connexion.png")
                            if APP_VARIANT == "ankabot"
                            else None
                        ),
                        connexion_confidence=0.3,
                    )
                    cache_add_ankabot_process(title, main_pid, main_hwnd)
                    try:
                        _post_json(
                            "/register",
                            {
                                "title": title,
                                "pid": int(main_pid) if main_pid else 0,
                                "hwnd": int(main_hwnd),
                                "touch": True,
                            },
                        )
                    except Exception:
                        pass
                    _set_empty_instance_window_title(main_hwnd, title, log_prefix=title)
                    with _state_lock:
                        inst.awaiting_first_hb = False
                        _instances[title] = inst
                    try:
                        bus.instance_updated.emit(title)
                    except Exception:
                        pass
                except Exception as e:
                    _log_empty(f"[{title}] Relance wait_for_large_window: {e}")

                p.wait()
                try:
                    cache_remove_ankabot_pids([int(p.pid)])
                except Exception:
                    pass
                with _state_lock:
                    inst.stopped = True
                    inst.awaiting_first_hb = False
                    inst.last_heartbeat = 0.0
                    try:
                        inst.pid = None
                    except Exception:
                        pass
                    _instances[title] = inst
                try:
                    bus.instance_updated.emit(title)
                except Exception:
                    pass

            threading.Thread(target=_run_and_monitor_empty, daemon=True).start()
            return

        # --- Comportement existant pour les instances "normales" ---
        if not controller:
            # Dernier recours : demander à l'utilisateur
            controller, _ = QFileDialog.getOpenFileName(
                self,
                "Sélectionner le contrôleur principal",
                "",
                "Exécutables / Scripts (*.exe *.bat *.cmd *.py *.lua);;Tous (*.*)",
            )
            if not controller:
                return
            with _state_lock:
                inst.controller_path = controller
                _instances[title] = inst

        if not exe:
            exe = (EXE or "").strip() or None

        write_app_log(f"[RELAUNCH] '{title}': exe={exe} controller={controller}")

        # print(f"[DEBUG on_card_relaunch] {title}: Marquage awaiting_first_hb=True, stopped=False")
        # Marquer l'instance comme "en attente du premier heartbeat" (voyant jaune)
        with _state_lock:
            inst2 = _instances.get(title)
            if inst2:
                inst2.awaiting_first_hb = True
                inst2.stopped = False
                inst2.last_heartbeat = 0.0  # Réinitialiser pour forcer le voyant jaune
                inst2.pid = None
                inst2.hwnd = None
                if controller:
                    inst2.controller_path = controller
                if exe:
                    inst2.exe_path = exe
                _instances[title] = inst2
        try:
            bus.instance_updated.emit(title)
        except Exception:
            pass
        # Forcer la mise à jour immédiate de l'UI pour afficher le voyant jaune
        QTimer.singleShot(0, lambda: self.refresh_cards_and_details())

        print(f"[DEBUG on_card_relaunch] {title}: Envoi /register")
        try:
            _post_json(
                "/register",
                {
                    "title": title,
                    "pid": 0,
                    "hwnd": 0,
                    "controller": controller,
                    "exe": exe,
                    "images": images,
                    "ratio": ratio,
                    "touch": True,
                },
            )
        except Exception:
            pass
        print(f"[DEBUG on_card_relaunch] {title}: Appel _spawn_runner_thread")
        try:
            # Launch integrated runner thread
            self._spawn_runner_thread(exe, controller, images, ratio, title)
            print(
                f"[DEBUG on_card_relaunch] {title}: _spawn_runner_thread terminé, FIN de on_card_relaunch"
            )
        except Exception as e:
            print(
                f"[DEBUG on_card_relaunch] {title}: ERREUR dans _spawn_runner_thread: {e}"
            )
            import traceback

            traceback.print_exc()

    def _ask(self, title: str, text: str) -> bool:
        res = QMessageBox.question(
            self, title, text, QMessageBox.Yes | QMessageBox.No, QMessageBox.No
        )
        return res == QMessageBox.Yes

    def on_bulk_reload(self):
        # Clic pendant un batch = annuler les lancements restants
        if getattr(self, "_bulk_launch_active", False):
            self._cancel_bulk_launch()
            return
        with _state_lock:
            titles = self.selected_titles()
        if not titles:
            return
        if not self._ask(
            "Lancer toutes les instances",
            f"Voulez-vous Lancer {len(titles)} instance(s) ?",
        ):
            return

        try:
            delay_s = int(self.spin_launch_delay.value())
        except Exception:
            delay_s = 0

        self._bulk_launch_gen = int(getattr(self, "_bulk_launch_gen", 0) or 0) + 1
        gen = self._bulk_launch_gen
        self._bulk_launch_active = True
        self._bulk_launch_done = 0
        self._bulk_launch_total = len(titles)
        # Turquoise = encore en file (pas déjà running)
        pending = set()
        for t in titles:
            with _state_lock:
                inst = _instances.get(t)
            if inst and not self._is_instance_running(inst):
                pending.add(t)
        self._bulk_launch_pending = pending
        self._refresh_bulk_pending_cards(list(pending))
        self._update_bulk_launch_button()

        for idx, t in enumerate(titles):
            delay_ms = int(idx * delay_s * 1000)
            QTimer.singleShot(
                delay_ms, lambda _t=t, _g=gen: self._bulk_launch_one(_t, _g)
            )

    def _refresh_bulk_pending_cards(self, titles):
        """Repaint immédiat des cartes concernées par la file 'Lancer tout'."""
        for t in titles or []:
            with _state_lock:
                inst = _instances.get(t)
            if inst:
                try:
                    self._ensure_item(t, inst)
                except Exception:
                    pass

    def _cancel_bulk_launch(self):
        """Annule les lancements encore planifiés du 'Lancer tout'."""
        if not getattr(self, "_bulk_launch_active", False):
            return
        self._bulk_launch_gen = int(getattr(self, "_bulk_launch_gen", 0) or 0) + 1
        remaining = list(getattr(self, "_bulk_launch_pending", set()) or [])
        self._bulk_launch_pending = set()
        # Remettre en gris (stoppées) les instances encore en file
        with _state_lock:
            for t in remaining:
                inst = _instances.get(t)
                if not inst:
                    continue
                inst.stopped = True
                inst.awaiting_first_hb = False
                inst.pid = None
                inst.hwnd = None
                _instances[t] = inst
        self._restore_bulk_launch_button()
        self._refresh_bulk_pending_cards(remaining)
        try:
            self.update_global_dot()
        except Exception:
            pass

    def _update_bulk_launch_button(self):
        """Affiche la progression du 'Lancer tout' (bouton grisé mais cliquable pour annuler)."""
        btn = getattr(self, "btn_all_reload", None)
        if btn is None:
            return
        total = int(getattr(self, "_bulk_launch_total", 0) or 0)
        done = int(getattr(self, "_bulk_launch_done", 0) or 0)
        if total <= 0:
            return
        btn.setEnabled(True)
        btn.setText(f"{done}/{total} lancées")
        btn.setToolTip(
            f"Lancement en cours : {done}/{total}\nCliquer pour annuler"
        )
        btn.setStyleSheet(
            """
            QPushButton {
                background-color: #334155;
                color: #94a3b8;
                border: 1px solid #475569;
                border-radius: 8px;
                padding: 4px 10px;
                font-weight: 600;
            }
            QPushButton:hover {
                background-color: #475569;
                color: #e2e8f0;
            }
            """
        )

    def _restore_bulk_launch_button(self):
        """Remet le bouton 'Lancer tout' à l'état normal (style app / bleu)."""
        btn = getattr(self, "btn_all_reload", None)
        if btn is None:
            return
        self._bulk_launch_active = False
        self._bulk_launch_done = 0
        self._bulk_launch_total = 0
        self._bulk_launch_pending = set()
        btn.setEnabled(True)
        btn.setText("Lancer tout")
        btn.setToolTip("")
        # Important : vider le QSS local pour retrouver le style global (bleu),
        # ne pas réappliquer un stylesheet capturé pendant l'état grisé.
        btn.setStyleSheet("")
        try:
            btn.style().unpolish(btn)
            btn.style().polish(btn)
            btn.update()
        except Exception:
            pass

    def _bulk_launch_one(self, title: str, gen: int = 0):
        """Lance une instance du batch 'Lancer tout' et met à jour la progression."""
        if (
            not getattr(self, "_bulk_launch_active", False)
            or int(gen) != int(getattr(self, "_bulk_launch_gen", 0) or 0)
        ):
            return
        try:
            getattr(self, "_bulk_launch_pending", set()).discard(title)
        except Exception:
            pass
        try:
            self.on_card_relaunch(title)
        except Exception:
            pass
        if (
            not getattr(self, "_bulk_launch_active", False)
            or int(gen) != int(getattr(self, "_bulk_launch_gen", 0) or 0)
        ):
            return
        self._bulk_launch_done = int(getattr(self, "_bulk_launch_done", 0) or 0) + 1
        total = int(getattr(self, "_bulk_launch_total", 0) or 0)
        self._update_bulk_launch_button()
        if total > 0 and self._bulk_launch_done >= total:
            self._restore_bulk_launch_button()

    def on_bulk_kill(self):
        with _state_lock:
            # titles = list(_instances.keys())
            titles = self.selected_titles()
        if not titles:
            return
        if not self._ask(
            "Terminer toutes les instances",
            f"Voulez-vous terminer {len(titles)} instance(s) ?",
        ):
            return
        for t in titles:
            self.on_card_kill(t)
        self.update_global_dot()

    def on_clean_orphans(self):
        """Nettoyage orphelins : uniquement à la demande (pas de tâche périodique)."""
        if getattr(self, "_orphan_cleanup_running", False):
            return

        self._orphan_cleanup_running = True
        try:
            self.btn_clean.setEnabled(False)
            self.btn_clean.setText("🧹 …")
        except Exception:
            pass

        def _worker():
            report = None
            err = None
            try:
                report = cleanup_orphan_processes()
                try:
                    print("[Clean]\n" + _format_orphan_cleanup_report(report))
                except Exception:
                    pass
            except Exception as e:
                err = str(e)
                app_log_error(f"[Clean] Erreur: {e}")
            finally:
                bus.orphan_cleanup_finished.emit({"report": report, "error": err})

        self._run_async(_worker)

    def _on_orphan_cleanup_finished(self, payload):
        self._orphan_cleanup_running = False
        try:
            self.btn_clean.setEnabled(True)
            self.btn_clean.setText("🧹 Clean")
        except Exception:
            pass
        payload = payload or {}
        err = payload.get("error")
        report = payload.get("report")
        if err:
            QMessageBox.warning(
                self,
                "Clean — processus orphelins",
                f"Erreur pendant le nettoyage :\n{err}",
            )
            return
        if not isinstance(report, dict):
            report = {}
        dlg = OrphanCleanupResultDialog(self, report)
        dlg.exec()

    def on_bulk_delete(self):
        with _state_lock:
            # titles = list(_instances.keys())
            titles = self.selected_titles()
        if not titles:
            return
        if not self._ask(
            "Supprimer toutes les instances",
            f"Voulez-vous TERMINER puis SUPPRIMER {len(titles)} instance(s) ?",
        ):
            return
        for t in titles:
            self.on_card_kill(t)
        time.sleep(0.2)
        for t in list(titles):
            self.on_card_delete(t)

        self._reset_instance_order()
        # (optionnel) forcer un refresh UI cohérent
        self.refresh_list_full()

    def on_panic_toggle(self):
        """Active / désactive Panic TS en écrivant ou vidant panic.txt."""
        path = get_panic_file_path()
        if not path:
            QMessageBox.warning(
                self,
                "Panic TS",
                "Chemin du fichier panic non configuré.\n"
                "Renseignez \"panic_file\" dans settings.json.",
            )
            return
        try:
            parent = os.path.dirname(os.path.abspath(path))
            if parent and not os.path.isdir(parent):
                os.makedirs(parent, exist_ok=True)
            if is_panic_file_active():
                with open(path, "w", encoding="utf-8") as f:
                    f.write("")
            else:
                stamp = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
                with open(path, "w", encoding="utf-8") as f:
                    f.write(stamp + "\n")
        except Exception as e:
            QMessageBox.warning(
                self, "Panic TS", f"Impossible de modifier le fichier panic :\n{e}"
            )
            return
        self._refresh_panic_button()

    def _refresh_panic_button(self):
        """Met à jour le libellé / couleur du bouton selon le contenu de panic.txt."""
        btn = getattr(self, "btn_panic", None)
        if btn is None:
            return
        path = get_panic_file_path()
        active = is_panic_file_active()
        if active:
            btn.setText("Désactiver Panic")
            btn.setStyleSheet(self._panic_style_on)
            btn.setToolTip(
                f"Panic active — cliquer pour vider :\n{path or '(chemin non défini)'}"
            )
        else:
            btn.setText("Activer Panic TS")
            btn.setStyleSheet(self._panic_style_off)
            btn.setToolTip(
                f"Panic inactive — cliquer pour écrire date/heure dans :\n{path or '(chemin non défini)'}"
            )

    def kill_and_clear_all(self):
        with _state_lock:
            titles = list(_instances.keys())
        if not titles:
            self.list.clear()
            self.update_selected_details()
            self.update_sub_list()
            self.update_global_dot()
            # self.update_instances_count()
            return
        for t in titles:
            try:
                self.on_card_kill(t)
            except Exception:
                pass
        time.sleep(0.3)
        for t in titles:
            try:
                self.on_card_delete(t)
            except Exception:
                pass
        self.update_global_dot()
        self.update_instances_count()

        self._reset_instance_order()
        self.refresh_list_full()

    def on_save_config(self):
        path, _ = QFileDialog.getSaveFileName(
            self,
            "Enregistrer configuration d'instances",
            "",
            "Configurations JSON (*.json);Tous (*.*)",
        )
        if not path:
            return
        cfg = []
        for title in self._ordered_titles_snapshot():
            with _state_lock:
                inst = _instances.get(title)
            if inst:
                cfg.append(
                    {
                        "title": inst.title,
                        "controller": inst.controller_path or "",
                    }
                )
        try:
            with open(path, "w", encoding="utf-8") as f:
                json.dump(cfg, f, ensure_ascii=False, indent=2)
        except Exception as e:
            QMessageBox.warning(
                self, "Erreur", f"Impossible d'enregistrer la config:\n{e}"
            )

    def on_load_config(
        self, path: Optional[str] = None, autostart: Optional[bool] = None
    ):
        if not path:
            path, _ = QFileDialog.getOpenFileName(
                self,
                "Charger configuration d'instances",
                "",
                "Configurations JSON (*.json);;Tous (*.*)",
            )
        if not path:
            return
        try:
            with open(path, "r", encoding="utf-8") as f:
                cfg = json.load(f)
        except Exception as e:
            QMessageBox.warning(self, "Erreur", f"Impossible de lire la config:\n{e}")
            return

        # Support nouveau format avec "close" et "open"
        if isinstance(cfg, dict):
            return self._load_config_close_open(cfg, autostart)

        # Format legacy : liste d'instances
        if not isinstance(cfg, list):
            QMessageBox.warning(
                self,
                "Erreur",
                "Format de config invalide (attendu: liste d'instances ou dict avec 'close'/'open').",
            )
            return

            # --- comportement d'écrasement (overwrite) ---
        try:
            overwrite = bool(self.chk_overwrite_instances.isChecked())
        except Exception:
            overwrite = bool(_prefs.get("instances", {}).get("overwrite_on_load", True))

        # Si overwrite demandé -> fermer et supprimer toutes les instances existantes
        if overwrite:
            # ne demander confirmation que s'il y a déjà des instances
            try:
                has_instances = False
                with _state_lock:
                    has_instances = bool(_instances)
            except Exception:
                has_instances = False

            if has_instances:
                # demande confirmation destructive uniquement si nécessaire
                if not self._ask(
                    "Écraser les instances",
                    "La configuration va fermer et supprimer toutes les instances existantes. Continuer ?",
                ):
                    # utilisateur a refusé -> on annule l'écrasement
                    overwrite = False
                else:
                    try:
                        # ferme et supprime tout (kill + delete)
                        self.kill_and_clear_all()
                    except Exception as e:
                        print(
                            "Erreur lors de l'écrasement des instances existantes:", e
                        )
            else:
                # rien à écraser → pas de popup, on continue directement
                pass

        # lire comportement d'écrasement depuis l'UI / prefs
        try:
            overwrite = bool(self.chk_overwrite_instances.isChecked())
        except Exception:
            overwrite = bool(_prefs.get("instances", {}).get("overwrite_on_load", True))

        titles_loaded = []
        for item in cfg:
            try:
                title = str(item.get("title") or "").strip()
                rec = self._normalize_instance_record(item)
                controller = rec.get("controller") or ""
                if not title or not controller:
                    continue
            except Exception:
                continue

            with _state_lock:
                existed = title in _instances

                # Si on ne veut pas écraser et que l'instance existe déjà -> ignorer
                if existed and (not overwrite):
                    # on skippe la mise à jour / création pour cette instance
                    continue

                inst = _instances.get(title)
                if not inst:
                    inst = InstanceState(title)
                # toujours mettre à jour le controller (utile si on veut remplacer)
                inst.title = title
                inst.controller_path = controller
                exe_from_cfg = rec.get("exe") or ""
                if exe_from_cfg:
                    if os.path.exists(exe_from_cfg):
                        inst.exe_path = exe_from_cfg
                    else:
                        resolved = resolve_path_from_bot_root(
                            _prefs, exe_from_cfg, exe_from_cfg
                        )
                        inst.exe_path = (
                            resolved
                            if resolved and os.path.exists(resolved)
                            else exe_from_cfg
                        )
                else:
                    inst.exe_path = inst.exe_path or EXE
                if rec.get("images"):
                    inst.images_dir = rec["images"]
                else:
                    inst.images_dir = inst.images_dir or RESOURCES
                try:
                    inst.ratio = float(rec.get("ratio") or inst.ratio or 0.5)
                except Exception:
                    inst.ratio = inst.ratio or 0.5

                # Si l'instance existait déjà (restaurée ou manuelle), on NE la marque PAS comme stopped,
                # pour éviter que l'autopilote la relance inutilement.
                if not existed:
                    inst.stopped = True
                    inst.awaiting_first_hb = False
                    inst.last_heartbeat = 0.0
                # si existed => on laisse son état (pid/hwnd/last_heartbeat/restored_recently) tel quel

                _instances[title] = inst
            titles_loaded.append(title)

        if autostart is None:
            try:
                autostart = bool(self.chk_instance_launch.isChecked())
            except Exception:
                # fallback prefs si l'UI n'est pas prête
                autostart = (
                    _prefs.get("instances", {}).get("mode", "load_only")
                    == "load_and_launch"
                )

        self.refresh_list_full()
        self.update_instances_count()

        if autostart and titles_loaded:
            # récupère délai configuré (secondes). Défaut 0 si erreur.
            try:
                delay_s = int(self.spin_launch_delay.value())
            except Exception:
                delay_s = 0

            for idx, t in enumerate(titles_loaded):
                delay_ms = int(idx * delay_s * 1000)

                # on crée une closure pour vérifier au moment du schedule si l'instance est déjà running
                def _maybe_relaunch(_t=t):
                    # Vérifie si l'instance est déjà en cours au moment de la relance
                    with _state_lock:
                        inst = _instances.get(_t)
                        already_running = False
                        if inst:
                            try:
                                if (
                                    is_pid_alive(inst.pid)
                                    or is_hwnd_valid(inst.hwnd)
                                    or (not inst.stopped and not inst.awaiting_first_hb)
                                ):
                                    already_running = True
                            except Exception:
                                already_running = False

                    if already_running:
                        try:
                            _post_json(
                                "/log",
                                {
                                    "title": _t,
                                    "message": "Autostart: instance déjà en cours, relance ignorée.",
                                    "level": "INFO",
                                },
                            )
                        except Exception:
                            pass
                        return

                    try:
                        self.on_card_relaunch(_t)
                    except Exception as e:
                        print("Erreur autostart relaunch:", e)
                        try:
                            _post_json(
                                "/log",
                                {
                                    "title": _t,
                                    "message": f"Autostart relaunch failed: {e}",
                                    "level": "ERROR",
                                },
                            )
                        except Exception:
                            pass

                QTimer.singleShot(delay_ms, _maybe_relaunch)

    def _load_config_close_open(self, cfg: dict, autostart: Optional[bool] = None):
        """
        Charge une config au format { "close": [...], "open": [...] }.
        - close: liste de titres d'instances à fermer (kill uniquement, pas de suppression)
        - open: liste d'instances à lancer (format: { "title": "...", "controller": "..." })
        Si overwrite=false, on ignore tout le reste (ne touche pas aux autres instances).
        """
        try:
            overwrite = bool(self.chk_overwrite_instances.isChecked())
        except Exception:
            overwrite = bool(_prefs.get("instances", {}).get("overwrite_on_load", True))

        close_list = cfg.get("close", [])
        open_list = cfg.get("open", [])

        if not isinstance(close_list, list):
            close_list = []
        if not isinstance(open_list, list):
            open_list = []

        # 1) Fermer les instances de "close"
        for title_to_close in close_list:
            try:
                title_str = str(title_to_close).strip()
                if not title_str:
                    continue
                with _state_lock:
                    if title_str in _instances:
                        self.on_card_kill(title_str)
            except Exception as e:
                app_log_warn(f"Erreur fermeture instance '{title_to_close}': {e}")

        # 2) Charger/lancer les instances de "open"
        titles_loaded = []
        for item in open_list:
            try:
                if isinstance(item, str):
                    # Format simple : juste le titre (nécessite que l'instance existe déjà)
                    title = str(item).strip()
                    if not title:
                        continue
                    with _state_lock:
                        if title in _instances:
                            inst = _instances[title]
                            if not overwrite and self._is_instance_running(inst):
                                continue
                            titles_loaded.append(title)
                        else:
                            app_log_warn(
                                f"Instance '{title}' non trouvée pour ouverture (format string)"
                            )
                    continue

                # Format dict : { "title": "...", "controller": "...", "exe": "..." }
                title = str(item.get("title") or "").strip()
                rec = self._normalize_instance_record(item)
                controller = rec.get("controller") or ""
                if not title:
                    continue

                with _state_lock:
                    existed = title in _instances

                    # Si overwrite=false et instance existe déjà en cours -> ignorer
                    if existed and (not overwrite):
                        inst = _instances.get(title)
                        if inst and self._is_instance_running(inst):
                            continue

                    inst = _instances.get(title)
                    if not inst:
                        inst = InstanceState(title)

                    inst.title = title
                    if controller:
                        inst.controller_path = controller
                    exe_from_cfg = rec.get("exe") or ""
                    if exe_from_cfg:
                        if os.path.exists(exe_from_cfg):
                            inst.exe_path = exe_from_cfg
                        else:
                            resolved = resolve_path_from_bot_root(
                                _prefs, exe_from_cfg, exe_from_cfg
                            )
                            inst.exe_path = (
                                resolved
                                if resolved and os.path.exists(resolved)
                                else exe_from_cfg
                            )
                    else:
                        inst.exe_path = inst.exe_path or EXE
                    if rec.get("images"):
                        inst.images_dir = rec["images"]
                    else:
                        inst.images_dir = inst.images_dir or RESOURCES
                    try:
                        inst.ratio = float(rec.get("ratio") or inst.ratio or 0.5)
                    except Exception:
                        inst.ratio = inst.ratio or 0.5

                    if not existed:
                        inst.stopped = True
                        inst.awaiting_first_hb = False
                        inst.last_heartbeat = 0.0

                    _instances[title] = inst
                titles_loaded.append(title)
            except Exception as e:
                app_log_warn(f"Erreur chargement instance depuis 'open': {e}")
                continue

        self.refresh_list_full()
        self.update_instances_count()

        # 3) Lancer les instances si autostart
        if autostart is None:
            try:
                autostart = bool(self.chk_instance_launch.isChecked())
            except Exception:
                autostart = (
                    _prefs.get("instances", {}).get("mode", "load_only")
                    == "load_and_launch"
                )

        if autostart and titles_loaded:
            try:
                delay_s = int(self.spin_launch_delay.value())
            except Exception:
                delay_s = 0

            for idx, t in enumerate(titles_loaded):
                delay_ms = int(idx * delay_s * 1000)

                def _maybe_relaunch(_t=t):
                    with _state_lock:
                        inst = _instances.get(_t)
                        already_running = False
                        if inst:
                            try:
                                if (
                                    is_pid_alive(inst.pid)
                                    or is_hwnd_valid(inst.hwnd)
                                    or (not inst.stopped and not inst.awaiting_first_hb)
                                ):
                                    already_running = True
                            except Exception:
                                already_running = False

                    if already_running:
                        try:
                            _post_json(
                                "/log",
                                {
                                    "title": _t,
                                    "message": "Autostart: instance déjà en cours, relance ignorée.",
                                    "level": "INFO",
                                },
                            )
                        except Exception:
                            pass
                        return

                    try:
                        self.on_card_relaunch(_t)
                    except Exception as e:
                        app_log_error(f"Autostart relaunch failed for {_t}: {e}")

                QTimer.singleShot(delay_ms, _maybe_relaunch)

    def on_new_instance(self):
        path, _ = QFileDialog.getOpenFileName(
            self,
            "Sélectionner le contrôleur principal",
            "",
            "Exécutables / Scripts (*.exe *.bat *.cmd *.py *.lua);;Tous (*.*)",
        )
        if not path:
            return
        title, ok = QInputDialog.getText(
            self, "Nom de l'instance", "Nom de l'instance :"
        )
        if not ok or not title.strip():
            return
        title = title.strip()
        exe = EXE
        images = RESOURCES
        ratio = 0.5
        try:
            _post_json(
                "/register",
                {
                    "title": title,
                    "controller": path,
                    "exe": exe,
                    "images": images,
                    "ratio": ratio,
                    "touch": True,
                },
            )
        except Exception:
            pass
        try:
            self._spawn_runner_thread(exe, path, images, ratio, title)
            self.update_instances_count()
        except Exception as e:
            print("Erreur lors du lancement de l'instance via runner:", e)

    def on_launch_empty_instance(self):
        """
        Demande un nom, crée une InstanceState 'vide' (manual_empty=True), lance EXE en console
        et surveille le process dans un thread pour basculer le voyant en gris quand il meurt.
        """
        exe = EXE
        if not exe or not os.path.exists(exe):
            QMessageBox.warning(self, "Erreur", f"Exécutable introuvable:\n{exe}")
            return

        title, ok = QInputDialog.getText(
            self, "Nom de l'instance vide", "Nom de l'instance :"
        )
        if not ok or not title or not title.strip():
            return
        title = title.strip()

        # si titre déjà utilisé -> avertir (vérifier SANS tenir le lock pendant le popup,
        # sinon deadlock/crash : la modal lance la boucle d'événements et un autre slot peut prendre _state_lock)
        with _state_lock:
            already_exists = title in _instances
        if already_exists:
            QMessageBox.warning(
                self, "Erreur", f"Une instance existe déjà avec ce nom : {title}"
            )
            return

        # crée l'instance dans l'état global (jaune = en attente de la fenêtre)
        inst = InstanceState(title)
        inst.exe_path = exe
        inst.controller_path = None
        inst.images_dir = None
        inst.manual_empty = True
        now_ts = time.time()
        inst.last_heartbeat = now_ts
        inst.last_reset = now_ts
        inst.awaiting_first_hb = True
        inst.stopped = False

        with _state_lock:
            _instances[title] = inst

        try:
            bus.new_instance.emit(title)
            bus.instance_updated.emit(title)
        except Exception:
            pass
        # Forcer la mise à jour du voyant (bleu) après le prochain cycle Qt
        QTimer.singleShot(50, lambda t=title: self._refresh_one_card(t))

        # thread qui lance et surveille le process (--title + --empty pour restauration voyant bleu)
        def _run_and_monitor():
            _log_empty(f"[{title}] Début lancement instance vide exe={exe!r}")
            try:
                cmd = [exe, f"--title={title}", "--empty"]
                _log_empty(f"[{title}] Popen cmd={cmd}")
                exe_dir = os.path.dirname(os.path.abspath(exe)) if exe else None
                p = subprocess.Popen(
                    cmd,
                    creationflags=CREATE_NEW_CONSOLE,
                    stdout=subprocess.DEVNULL,
                    stderr=subprocess.DEVNULL,
                    text=False,
                    cwd=exe_dir,
                )
            except Exception as e:
                _log_empty(f"[{title}] ERREUR Popen: {e}")
                with _state_lock:
                    inst.stopped = True
                    inst.awaiting_first_hb = False
                    inst.last_heartbeat = 0.0
                    _instances[title] = inst
                try:
                    bus.instance_updated.emit(title)
                except Exception:
                    pass
                return

            start_ts = time.time()
            _log_empty(
                f"[{title}] PID={p.pid} démarrage ok, attente grande fenêtre (voyant jaune)"
            )
            cache_add_ankabot_process(title, p.pid)
            with _state_lock:
                try:
                    inst.pid = int(p.pid)
                    _instances[title] = inst
                except Exception:
                    pass
            try:
                bus.instance_updated.emit(title)
            except Exception:
                pass

            # Même logique que run_snowbot_flow : attendre la grande fenêtre (>= 50% écran), puis register + renommer
            try:
                main_hwnd, main_pid = wait_for_large_window_for_process(
                    p,
                    start_ts,
                    total_timeout=MAIN_WINDOW_LAUNCH_TIMEOUT_S,
                    min_screen_ratio=0.5,
                    poll_interval=0.25,
                    log_progress=True,
                    small_title=title,
                    require_connexion_click_before_loading=(APP_VARIANT == "ankabot"),
                    connexion_image=(
                        os.path.join(RESOURCES, "connexion.png")
                        if APP_VARIANT == "ankabot"
                        else None
                    ),
                    connexion_confidence=0.3,
                )
                _log_empty(
                    f"[{title}] Fenêtre détectée hwnd={main_hwnd} pid={main_pid}, register + renommage"
                )
                cache_add_ankabot_process(title, main_pid, main_hwnd)
                try:
                    _post_json(
                        "/register",
                        {
                            "title": title,
                            "pid": int(main_pid) if main_pid else 0,
                            "hwnd": int(main_hwnd),
                            "touch": True,
                        },
                    )
                    _log_empty(f"[{title}] /register OK")
                except Exception as e_reg:
                    _log_empty(f"[{title}] /register ÉCHEC: {e_reg}")
                _set_empty_instance_window_title(main_hwnd, title, log_prefix=title)
                with _state_lock:
                    inst.awaiting_first_hb = False
                    _instances[title] = inst
                try:
                    bus.instance_updated.emit(title)
                except Exception:
                    pass
                _log_empty(f"[{title}] Voyant passé au bleu, attente fin process...")
            except Exception as e_wait:
                _log_empty(f"[{title}] wait_for_large_window exception: {e_wait}")
                import traceback

                _log_empty(traceback.format_exc())

            # attente bloquante sur la fin du process (comme V3)
            p.wait()
            try:
                cache_remove_ankabot_pids([int(p.pid)])
            except Exception:
                pass
            with _state_lock:
                inst.stopped = True
                inst.awaiting_first_hb = False
                inst.last_heartbeat = 0.0
                _instances[title] = inst
            try:
                bus.instance_updated.emit(title)
            except Exception:
                pass

        t = threading.Thread(target=_run_and_monitor, daemon=True)
        t.start()

    def _run_async(self, func, *args, **kwargs):
        def _job():
            try:
                func(*args, **kwargs)
            except Exception as e:
                app_log_error(f"Async task failed: {e}")

        try:
            self._bg_executor.submit(_job)
        except Exception:
            _job()

    def _schedule_auto_relaunch_scan(self, instances_snapshot):
        # ANCIEN SYSTÈME DÉSACTIVÉ - Remplacé par _scan_pids_periodic qui scanne toutes les minutes
        # Ce système était trop lent car il dépendait de la sévérité de l'instance (voyant rouge)
        # Le nouveau système vérifie directement les PID toutes les minutes, indépendamment du heartbeat
        pass

    def _is_instance_reddot(self, inst: InstanceState) -> bool:
        """True si le voyant de l'instance est rouge (heartbeat timeout)."""
        if inst.stopped:
            return False
        if getattr(inst, "manual_empty", False):
            return False
        if inst.awaiting_first_hb:
            return False
        if getattr(inst, "restored_recently", False):
            return False
        return self.instance_color(inst) == CLR_RED

    def _init_reddot_log_state(self):
        """Charge reddot.log une fois au démarrage et restaure les cooldowns 30 min en mémoire."""
        self._reddot_log_cache = load_reddot_log_entries()
        now = time.time()
        for title, ts in self._reddot_log_cache.items():
            block_until = ts + REDDOT_SECOND_RESET_COOLDOWN_S
            if now < block_until:
                self._reddot_block_until[title] = block_until

    def _reddot_reset_cooldown_active(self, title: str, now: float) -> bool:
        """True si un reset auto reddot est encore bloqué (30 min depuis le dernier reset)."""
        block_until = self._reddot_block_until.get(title)
        if block_until is None:
            return False
        if now < block_until:
            return True
        self._reddot_block_until.pop(title, None)
        self._reddot_blocked_logged.discard(title)
        with _state_lock:
            inst = _instances.get(title)
            if inst:
                inst.reddot_resettable = True
        return False

    def _mark_reddot_reset_done(self, title: str, now: float):
        """Enregistre le reset dans reddot.log et bloque un 2e reset pendant 30 min."""
        block_ts = record_reddot_reset_in_log(self._reddot_log_cache, title, now)
        self._reddot_block_until[title] = block_ts + REDDOT_SECOND_RESET_COOLDOWN_S
        self._reddot_blocked_logged.discard(title)
        with _state_lock:
            inst = _instances.get(title)
            if inst:
                inst.reddot_resettable = False

    def _check_reddot_relaunch(self):
        """Reset les instances restées en reddot plus longtemps que le délai configuré."""
        if not self.auto_reddot_relaunch_enabled:
            return

        delay = int(self.reddot_relaunch_delay_s or 0)
        if delay <= 0:
            return

        now = time.time()
        to_reset: List[str] = []

        with _state_lock:
            instances = list(_instances.items())

        for title, inst in instances:
            if inst.stopped:
                self._reddot_since.pop(title, None)
                self._reddot_blocked_logged.discard(title)
                continue

            if not self._is_instance_reddot(inst):
                self._reddot_since.pop(title, None)
                self._reddot_blocked_logged.discard(title)
                continue

            if self._reddot_reset_cooldown_active(title, now):
                with _state_lock:
                    inst.reddot_resettable = False
                if title not in self._reddot_blocked_logged:
                    remaining = int(self._reddot_block_until.get(title, now) - now)
                    scan_log(
                        f"[REDDOT_RELAUNCH] '{title}': reset bloqué "
                        f"({remaining}s restants, cooldown 30 min)"
                    )
                    self._reddot_blocked_logged.add(title)
                continue

            if not getattr(inst, "reddot_resettable", True):
                with _state_lock:
                    inst.reddot_resettable = True

            since = self._reddot_since.get(title)
            if since is None:
                self._reddot_since[title] = now
                scan_log(
                    f"[REDDOT_RELAUNCH] '{title}': reddot détecté, début du délai ({delay}s)"
                )
                continue

            elapsed = now - since
            if elapsed < delay:
                scan_log(
                    f"[REDDOT_RELAUNCH] '{title}': reddot depuis {elapsed:.0f}s / {delay}s"
                )
                continue

            last = self._last_auto_reddot_relaunch_attempt.get(title, 0.0)
            if now - last < AUTO_RELAUNCH_COOLDOWN_S:
                continue

            to_reset.append(title)

        for title in to_reset:
            scan_log(
                f"[REDDOT_RELAUNCH] '{title}': délai dépassé ({delay}s), reset planifié"
            )
            self._last_auto_reddot_relaunch_attempt[title] = now
            self._reddot_since.pop(title, None)
            self._mark_reddot_reset_done(title, now)
            with _state_lock:
                if title not in self._pending_resets:
                    self._pending_resets.append(title)

        if to_reset:
            self._process_pending_resets()

    def _scan_pids_periodic(self):
        """Scan périodique : léger (PID/HWND) + complet (doublons) tous les N ticks."""
        self._scan_pid_light_counter = getattr(self, "_scan_pid_light_counter", 0) + 1
        full_every = max(
            1, int(_prefs.get("instances", {}).get("scan_pid_full_every", 4))
        )
        do_full = self._scan_pid_light_counter % full_every == 0
        self._run_async(lambda full=do_full: self._scan_pids_worker(do_full=full))

    def _scan_pids_worker(self, do_full: bool = True):
        """Worker thread pour le scan des PIDs - NE JAMAIS appeler directement depuis le thread UI."""
        try:
            scan_log(
                f"[SCAN_PIDS] ========== Début du scan ({'complet' if do_full else 'léger'}) =========="
            )

            self._process_pending_resets()
            self._check_reddot_relaunch()

            processes_by_title: Dict[str, List[dict]] = {}
            if do_full:
                known_titles: set = set()
                with _state_lock:
                    for t, inst in _instances.items():
                        if not inst.stopped:
                            known_titles.add(t)
                scan_ok = False
                try:
                    all_processes = scan_snowbot_processes_by_cmdline(
                        verbose=False, known_titles=known_titles
                    )
                    scan_ok = True
                    scan_log(
                        f"[SCAN_PIDS] {len(all_processes)} processus {APP_EXE_NAME} trouvés (scan complet)"
                    )
                except Exception as e:
                    scan_log(f"[SCAN_PIDS] Erreur scan processus: {e}")
                    app_log_error(f"[SCAN_PIDS] Erreur scan processus: {e}")
                    all_processes = {}

                for info in all_processes.values():
                    proc_title = str(info.get("title") or "").strip()
                    if proc_title:
                        if proc_title not in processes_by_title:
                            processes_by_title[proc_title] = []
                        processes_by_title[proc_title].append(info)
                # Cache pour les lancements (évite un process_iter sur le thread UI)
                if scan_ok:
                    set_ankabot_process_cache(processes_by_title)
            else:
                scan_log(
                    "[SCAN_PIDS] Scan léger : pas d'énumération globale des processus"
                )

            # Afficher les doublons détectés
            duplicates_found = {
                t: procs for t, procs in processes_by_title.items() if len(procs) > 1
            }
            if duplicates_found:
                scan_log(
                    f"[SCAN_PIDS] ⚠️ Doublons détectés: {list(duplicates_found.keys())}"
                )
                for title, procs in duplicates_found.items():
                    pids = [p.get("pid") for p in procs]
                    scan_log(
                        f"[SCAN_PIDS]   - '{title}': {len(procs)} processus (PIDs: {pids})"
                    )

            # 3) Récupérer snapshot des instances (copie pour éviter les locks prolongés)
            instances_snapshot = []
            with _state_lock:
                for title, inst in _instances.items():
                    if inst.stopped:
                        continue
                    # Détecter les instances avec PID et HWND invalides (0 ou None)
                    # SAUF si un lancement/reset est en cours (awaiting_first_hb) :
                    # on_card_relaunch enregistre d'abord pid=0/hwnd=0 volontairement.
                    pid = inst.pid
                    hwnd = inst.hwnd
                    if (not pid or pid == 0) and (not hwnd or hwnd == 0):
                        if getattr(inst, "awaiting_first_hb", False):
                            age = 0.0
                            try:
                                lr = float(getattr(inst, "last_reset", 0.0) or 0.0)
                                if lr > 0:
                                    age = time.time() - lr
                            except Exception:
                                age = 0.0
                            scan_log(
                                f"[SCAN_PIDS] '{title}': lancement/reset en cours "
                                f"(awaiting_first_hb, {age:.0f}s) — PID/HWND 0 ignorés"
                            )
                            continue
                        scan_log(
                            f"[SCAN_PIDS] '{title}': Instance avec PID={pid}, HWND={hwnd} invalides détectée (stopped={inst.stopped})"
                        )
                        # Marquer l'instance comme stoppée si elle ne l'est pas déjà
                        if not inst.stopped:
                            scan_log(
                                f"[SCAN_PIDS] '{title}': Marquage comme stoppée..."
                            )
                            inst.stopped = True
                            inst.pid = None
                            inst.hwnd = None
                            inst.awaiting_first_hb = False
                            inst.last_heartbeat = 0.0
                            try:
                                inst.sub_map.clear()
                            except Exception:
                                inst.sub_map = {}
                            _instances[title] = inst
                            scan_log(
                                f"[SCAN_PIDS] '{title}': ✓ Instance marquée comme stoppée"
                            )
                        continue
                    # Copier les valeurs nécessaires pour éviter les accès concurrents
                    instances_snapshot.append(
                        {
                            "title": title,
                            "pid": pid,
                            "hwnd": hwnd,
                            "controller_path": inst.controller_path,
                        }
                    )

            scan_log(
                f"[SCAN_PIDS] {len(instances_snapshot)} instances actives à vérifier"
            )

            if not instances_snapshot:
                scan_log(f"[SCAN_PIDS] Aucune instance active, fin du scan")
                return

            # 4) Collecter les actions à effectuer (sans bloquer)
            actions_to_perform = (
                []
            )  # Liste de (action_type, title, controller_path, reason)
            now = time.time()

            for inst_data in instances_snapshot:
                try:
                    title = inst_data["title"]

                    # Vérifier le cooldown
                    last = self._last_auto_relaunch_attempt.get(title, 0.0)
                    cooldown_remaining = AUTO_RELAUNCH_COOLDOWN_S - (now - last)
                    if cooldown_remaining > 0:
                        scan_log(
                            f"[SCAN_PIDS] '{title}': cooldown actif ({cooldown_remaining:.1f}s restants)"
                        )
                        continue

                    title_procs = processes_by_title.get(title, []) if do_full else []
                    if do_full and len(title_procs) > 1:
                        scan_log(
                            f"[SCAN_PIDS] '{title}': ⚠️ DOUBLONS détectés ({len(title_procs)} processus)"
                        )
                        # Doublons détectés - les kill tous
                        self._kill_duplicate_processes(title, title_procs)
                        scan_log(
                            f"[SCAN_PIDS] '{title}': Résolution du controller_path..."
                        )
                        controller_path = self._resolve_controller_path(
                            title, inst_data["controller_path"]
                        )
                        if controller_path:
                            scan_log(
                                f"[SCAN_PIDS] '{title}': ✓ Controller trouvé: {controller_path}"
                            )
                            actions_to_perform.append(
                                ("relaunch", title, controller_path, "doublons")
                            )
                        else:
                            scan_log(
                                f"[SCAN_PIDS] '{title}': ✗ ERREUR - Controller introuvable ! Instance restera fermée."
                            )
                            app_log_error(
                                f"[SCAN_PIDS] '{title}': Doublons nettoyés mais controller_path introuvable"
                            )
                        continue

                    # Vérifier si crash (PID/HWND morts)
                    pid_ok = (
                        is_pid_alive(inst_data["pid"]) if inst_data["pid"] else False
                    )
                    hwnd_ok = (
                        is_hwnd_valid(inst_data["hwnd"]) if inst_data["hwnd"] else False
                    )

                    if not pid_ok and not hwnd_ok:
                        scan_log(
                            f"[SCAN_PIDS] '{title}': ⚠️ CRASH détecté (PID={inst_data['pid']} mort, HWND={inst_data['hwnd']} invalide)"
                        )
                        controller_path = self._resolve_controller_path(
                            title, inst_data["controller_path"]
                        )
                        if controller_path:
                            scan_log(
                                f"[SCAN_PIDS] '{title}': ✓ Controller trouvé: {controller_path}"
                            )
                            actions_to_perform.append(
                                ("relaunch", title, controller_path, "crash")
                            )
                        else:
                            scan_log(
                                f"[SCAN_PIDS] '{title}': ✗ ERREUR - Controller introuvable ! Instance restera fermée."
                            )
                            app_log_error(
                                f"[SCAN_PIDS] '{title}': Crash détecté mais controller_path introuvable"
                            )

                except Exception as e:
                    scan_log(
                        f"[SCAN_PIDS] '{inst_data.get('title', '?')}': ✗ Exception: {e}"
                    )
                    app_log_error(
                        f"[SCAN_PIDS] Erreur pour {inst_data.get('title', '?')}: {e}"
                    )
                    import traceback

                    traceback.print_exc()

            # 5) Exécuter les actions dans le thread UI via QTimer
            scan_log(f"[SCAN_PIDS] {len(actions_to_perform)} action(s) à exécuter")
            for action_type, title, controller_path, reason in actions_to_perform:
                if action_type == "relaunch":
                    scan_log(
                        f"[SCAN_PIDS] '{title}': Planification relance (raison: {reason})"
                    )
                    self._last_auto_relaunch_attempt[title] = now
                    self._mark_instance_stopped(title)
                    # Stocker temporairement le controller_path pour la relance
                    with _state_lock:
                        inst = _instances.get(title)
                        if inst:
                            inst.controller_path = controller_path
                    # Utiliser le signal Qt (thread-safe) pour relancer depuis le thread principal
                    scan_log(
                        f"[SCAN_PIDS] '{title}': Émission signal de relance (raison: {reason})"
                    )
                    self.relaunch_requested.emit(title)

            scan_log(f"[SCAN_PIDS] ========== Fin du scan ==========")

        except Exception as e:
            scan_log(f"[SCAN_PIDS] ✗ ERREUR GLOBALE: {e}")
            app_log_error(f"[SCAN_PIDS] Erreur globale: {e}")
            import traceback

            traceback.print_exc()

    def _process_pending_resets(self):
        """Traite les demandes de reset en attente."""
        if not hasattr(self, "_pending_resets"):
            return

        resets_to_process = []
        with _state_lock:
            if hasattr(self, "_pending_resets") and self._pending_resets:
                resets_to_process = list(self._pending_resets)
                self._pending_resets.clear()

        for title in resets_to_process:
            try:
                write_app_log(f"[RESET] '{title}': exécution kill + relance")
                _record_instance_reset_history(title)
                # Kill le processus
                self._kill_instance_sync(title)
                # Émettre le signal pour relancer dans le thread UI
                # (les signaux Qt sont thread-safe)
                self.relaunch_requested.emit(title)
                write_app_log(f"[RESET] '{title}': relance demandée")
            except Exception as e:
                app_log_error(f"[RESET] Erreur reset {title}: {e}")
                write_app_log(f"[RESET] '{title}': ✗ erreur: {e}")

    def _kill_duplicate_processes(self, title: str, proc_list: List[dict]):
        """Kill tous les processus dupliqués pour un titre donné."""
        scan_log(
            f"[KILL_DUPLICATES] '{title}': Tentative de kill de {len(proc_list)} processus..."
        )
        killed_pids = []
        failed_pids = []

        for info in proc_list:
            pid = info.get("pid")
            if not pid:
                scan_log(f"[KILL_DUPLICATES] '{title}': Process sans PID ignoré")
                continue
            try:
                scan_log(f"[KILL_DUPLICATES] '{title}': Kill PID {pid}...")
                terminate_process_tree(int(pid), timeout=3.0)
                killed_pids.append(pid)
                scan_log(f"[KILL_DUPLICATES] '{title}': ✓ PID {pid} tué")
            except Exception as e:
                scan_log(f"[KILL_DUPLICATES] '{title}': ✗ Échec kill PID {pid}: {e}")
                failed_pids.append(pid)

        if killed_pids:
            scan_log(
                f"[KILL_DUPLICATES] '{title}': ✓ {len(killed_pids)} processus tués: {killed_pids}"
            )
            app_log_warn(
                f"[SCAN_PIDS] Doublons nettoyés pour '{title}' (PIDs={killed_pids})"
            )

        if failed_pids:
            scan_log(
                f"[KILL_DUPLICATES] '{title}': ⚠️ {len(failed_pids)} échecs: {failed_pids}"
            )

        # Mettre à jour l'état
        scan_log(f"[KILL_DUPLICATES] '{title}': Marquage comme stoppée...")
        self._mark_instance_stopped(title)

    def _resolve_controller_path(
        self, title: str, current_path: Optional[str]
    ) -> Optional[str]:
        """Résout le controller_path, charge depuis autoload si nécessaire."""
        scan_log(f"[RESOLVE_CTRL] '{title}': current_path={current_path}")

        if current_path:
            if os.path.exists(current_path):
                scan_log(f"[RESOLVE_CTRL] '{title}': ✓ Path actuel valide")
                return current_path
            else:
                scan_log(
                    f"[RESOLVE_CTRL] '{title}': ⚠️ Path actuel n'existe pas: {current_path}"
                )
        else:
            scan_log(f"[RESOLVE_CTRL] '{title}': ⚠️ Aucun path actuel")

        # Essayer autoload
        scan_log(f"[RESOLVE_CTRL] '{title}': Tentative chargement depuis autoload...")
        try:
            controller_path = self._load_controller_from_autoload(title)
            if controller_path:
                if os.path.exists(controller_path):
                    scan_log(
                        f"[RESOLVE_CTRL] '{title}': ✓ Trouvé dans autoload: {controller_path}"
                    )
                    with _state_lock:
                        inst = _instances.get(title)
                        if inst:
                            inst.controller_path = controller_path
                            _instances[title] = inst
                    return controller_path
                else:
                    scan_log(
                        f"[RESOLVE_CTRL] '{title}': ⚠️ Path autoload invalide: {controller_path}"
                    )
            else:
                scan_log(f"[RESOLVE_CTRL] '{title}': ⚠️ Titre non trouvé dans autoload")
        except Exception as e:
            scan_log(f"[RESOLVE_CTRL] '{title}': ✗ Exception autoload: {e}")

        scan_log(f"[RESOLVE_CTRL] '{title}': ✗ ÉCHEC - Aucun controller valide trouvé")
        return None

    def _mark_instance_stopped(self, title: str):
        """Marque une instance comme stoppée de manière thread-safe."""
        scan_log(f"[MARK_STOPPED] '{title}': Marquage comme stoppée...")
        with _state_lock:
            inst = _instances.get(title)
            if inst:
                inst.pid = None
                inst.hwnd = None
                inst.stopped = True
                inst.awaiting_first_hb = False
                inst.last_heartbeat = 0.0
                try:
                    inst.sub_map.clear()
                except Exception:
                    inst.sub_map = {}
                _instances[title] = inst
                scan_log(f"[MARK_STOPPED] '{title}': ✓ Instance marquée comme stoppée")
            else:
                scan_log(
                    f"[MARK_STOPPED] '{title}': ⚠️ Instance non trouvée dans _instances"
                )

        # Émettre le signal dans le thread UI
        QTimer.singleShot(0, lambda t=title: self._emit_instance_updated(t))

    def _emit_instance_updated(self, title: str):
        """Émet le signal instance_updated de manière sûre."""
        try:
            bus.instance_updated.emit(title)
        except Exception:
            pass

    def _safe_relaunch(self, title: str, controller_path: str):
        """Relance une instance de manière sûre depuis le thread UI."""
        scan_log(f"[SAFE_RELAUNCH] '{title}': Début de la relance...")
        scan_log(f"[SAFE_RELAUNCH] '{title}': Controller: {controller_path}")

        if not controller_path:
            scan_log(
                f"[SAFE_RELAUNCH] '{title}': ✗ ERREUR - controller_path est None/vide !"
            )
            app_log_error(
                f"[SAFE_RELAUNCH] Impossible de relancer '{title}': controller_path vide"
            )
            return

        if not os.path.exists(controller_path):
            scan_log(
                f"[SAFE_RELAUNCH] '{title}': ✗ ERREUR - controller_path n'existe pas: {controller_path}"
            )
            app_log_error(
                f"[SAFE_RELAUNCH] Impossible de relancer '{title}': fichier introuvable"
            )
            return

        try:
            scan_log(f"[SAFE_RELAUNCH] '{title}': Appel on_card_relaunch_force...")
            self.on_card_relaunch_force(title, controller_path)
            scan_log(f"[SAFE_RELAUNCH] '{title}': ✓ Relance réussie")
        except Exception as e:
            scan_log(f"[SAFE_RELAUNCH] '{title}': ✗ EXCEPTION: {e}")
            app_log_error(f"[SAFE_RELAUNCH] Relance échouée pour {title}: {e}")
            import traceback

            traceback.print_exc()

    def _kill_instance_sync(self, title: str):
        """Kill une instance de manière synchrone (pour le worker thread)."""
        pid = None
        with _state_lock:
            inst = _instances.get(title)
            if inst:
                pid = inst.pid

        killed = set()
        if pid:
            try:
                terminate_process_tree(int(pid), timeout=3.0)
                killed.add(int(pid))
            except Exception as e:
                app_log_warn(f"[RESET] Terminate failed for {title}: {e}")

        # Pendant un lancement raté, l'état peut rester pid=0 alors qu'un process
        # --title existe encore : on le retrouve via le cache (scan lourd).
        try:
            for info in find_processes_by_title(title) or []:
                p = info.get("pid")
                if not p:
                    continue
                try:
                    p = int(p)
                except Exception:
                    continue
                if p in killed:
                    continue
                try:
                    terminate_process_tree(p, timeout=3.0)
                    killed.add(p)
                except Exception as e:
                    app_log_warn(
                        f"[RESET] Terminate title-PID {p} failed for {title}: {e}"
                    )
        except Exception as e:
            app_log_warn(f"[RESET] find_processes_by_title failed for {title}: {e}")

        if killed:
            cache_remove_ankabot_pids(killed)

        self._mark_instance_stopped(title)

    def _trigger_relaunch_from_reset(self, title: str):
        """Déclenche une relance après un reset."""
        try:
            self.on_card_relaunch(title)
        except Exception as e:
            app_log_error(f"[RESET] Relaunch failed for {title}: {e}")

    def _enforce_unique_title_processes(self, title: str) -> bool:
        """Supprime les processus AnkaBot dupliqués partageant le même --title."""
        if not title:
            return False
        try:
            matches = find_processes_by_title(title)
        except Exception as e:
            app_log_error(f"find_processes_by_title failed: {e}")
            return False
        if len(matches) <= 1:
            return False

        killed_pids: List[int] = []
        for info in matches:
            pid = info.get("pid")
            if not pid:
                continue
            try:
                pid_int = int(pid)
            except Exception:
                continue
            killed_pids.append(pid_int)
            terminate_process_tree(pid_int, timeout=5.0)

        if killed_pids:
            cache_remove_ankabot_pids(killed_pids)
            app_log_warn(
                f"Instances dupliquées détectées pour '{title}' (PIDs={killed_pids}), nettoyage forcé."
            )
            try:
                _post_json(
                    "/log",
                    {
                        "title": title,
                        "message": f"Nettoyage des instances dupliquées (PIDs={killed_pids}).",
                        "level": "WARN",
                    },
                )
            except Exception:
                pass

        with _state_lock:
            inst = _instances.get(title)
            if inst:
                inst.pid = None
                inst.hwnd = None
                inst.stopped = True
                inst.awaiting_first_hb = False
                inst.last_heartbeat = 0.0
                try:
                    inst.sub_map.clear()
                except Exception:
                    inst.sub_map = {}
                _instances[title] = inst

        try:
            bus.instance_updated.emit(title)
        except Exception:
            pass
        QTimer.singleShot(
            0,
            lambda: (
                self.update_sub_list(),
                self.update_selected_details(),
                self.update_global_dot(),
            ),
        )
        return True

    def _load_controller_from_autoload(self, title: str) -> Optional[str]:
        """Charge le contrôleur depuis autoload_instances_file si disponible."""
        rec = load_instance_record_from_disk(title)
        ctrl = (rec or {}).get("controller")
        if ctrl and os.path.exists(ctrl):
            return ctrl
        return None

    def _normalize_instance_record(self, data: dict) -> dict:
        return normalize_instance_record(data)

    def _get_instance_launch_params(
        self, title: str
    ) -> Tuple[
        Optional["InstanceState"], Optional[str], Optional[str], Optional[str], float
    ]:
        """Lit uniquement le dict mémoire `_instances` (pas de relecture fichier)."""
        with _state_lock:
            inst = _instances.get(title)
            if not inst:
                return None, None, None, None, 0.0
            controller = (getattr(inst, "controller_path", None) or "").strip() or None
            exe = (getattr(inst, "exe_path", None) or "").strip() or None
            images = (getattr(inst, "images_dir", None) or "").strip() or None
            try:
                ratio = float(getattr(inst, "ratio", 0.5) or 0.5)
            except Exception:
                ratio = 0.5
            if not exe:
                exe = (EXE or "").strip() or None
            if not images:
                images = RESOURCES
        return inst, controller, exe, images, ratio

    def _kill_instance_background(self, title: str):
        if not title:
            return
        pid = None
        with _state_lock:
            inst = _instances.get(title)
            if inst:
                pid = inst.pid
        if pid:
            try:
                proc = psutil.Process(int(pid))
                if proc.is_running():
                    proc.terminate()
                    try:
                        proc.wait(timeout=3)
                    except psutil.TimeoutExpired:
                        proc.kill()
            except Exception as e:
                app_log_warn(f"Terminate failed for {title}: {e}")
        # Utiliser _mark_instance_stopped pour garantir que tous les champs sont réinitialisés
        self._mark_instance_stopped(title)
        try:
            _post_json("/goodbye", {"title": title})
        except Exception:
            pass
        try:
            bus.instance_updated.emit(title)
        except Exception:
            pass

        def _refresh_ui():
            self.update_sub_list()
            self.update_selected_details()
            self.update_global_dot()

        QTimer.singleShot(0, _refresh_ui)

    def _on_relaunch_requested(self, title: str):
        """Slot appelé dans le thread principal via le signal, qui planifie on_card_relaunch de manière asynchrone."""
        # Utiliser QTimer.singleShot pour planifier l'exécution dans le thread principal
        # de manière asynchrone (non-bloquante car dans la queue d'événements Qt)
        # Cela permet d'exécuter on_card_relaunch dans le thread principal (nécessaire pour QFileDialog)
        # mais sans bloquer car c'est planifié dans la queue d'événements
        QTimer.singleShot(0, lambda t=title: self.on_card_relaunch(t))

    def on_bus_reset_instance(self, title: str):
        """Stoppe puis relance l'instance demandée via la queue de resets."""
        if not title:
            return
        write_app_log(f"[RESET] '{title}': ajouté à la file de reset")
        # Ajouter à la queue de resets qui sera traitée dans le prochain scan
        with _state_lock:
            if not hasattr(self, "_pending_resets"):
                self._pending_resets = []
            if title not in self._pending_resets:
                self._pending_resets.append(title)
            else:
                write_app_log(f"[RESET] '{title}': déjà en file — pas de doublon")
        # Déclencher un traitement immédiat dans un thread background
        self._run_async(self._process_pending_resets)

    @staticmethod
    def _format_exe_dir_label(exe_path: Optional[str]) -> str:
        """Nom du dossier contenant l'exe (ex. ankabotpc2/ankabot.exe -> ankabotpc2)."""
        return format_exe_dir_label(exe_path)

    def _restore_window_geometry(self):
        """Restaure position/taille depuis settings.json (ui.window)."""
        try:
            geo = (_prefs.get("ui") or {}).get("window") or {}
        except Exception:
            geo = {}
        try:
            w = max(400, int(geo.get("w") or 1440))
            h = max(300, int(geo.get("h") or 850))
        except Exception:
            w, h = 1440, 850
        self.resize(w, h)

        x = geo.get("x", None)
        y = geo.get("y", None)
        try:
            if x is not None and y is not None:
                pt = QPoint(int(x), int(y))
                screen = QGuiApplication.screenAt(pt)
                if screen is None:
                    screen = QGuiApplication.primaryScreen()
                    if screen is not None:
                        avail = screen.availableGeometry()
                        pt = QPoint(
                            avail.x() + max(0, (avail.width() - w) // 2),
                            avail.y() + max(0, (avail.height() - h) // 2),
                        )
                self.move(pt)
        except Exception:
            pass
        self._restore_maximized = bool(geo.get("maximized", False))

    def _apply_window_maximized_after_show(self):
        """À appeler après show() si la fenêtre était maximisée à la fermeture."""
        if getattr(self, "_restore_maximized", False):
            try:
                self.showMaximized()
            except Exception:
                pass

    def _save_window_geometry(self):
        """Persiste position/taille (géométrie normale si maximisé)."""
        try:
            maximized = bool(self.isMaximized())
            g = self.normalGeometry() if maximized else self.geometry()
            ui = _prefs.setdefault("ui", {})
            ui["window"] = {
                "x": int(g.x()),
                "y": int(g.y()),
                "w": int(g.width()),
                "h": int(g.height()),
                "maximized": maximized,
            }
            save_prefs(_prefs)
        except Exception as e:
            try:
                print(f"[UI] save window geometry failed: {e}")
            except Exception:
                pass

    def _default_splitter_sizes(self) -> List[int]:
        return [1200, 260, 320]

    def _restore_splitter_sizes(self):
        """Restaure les largeurs du splitter (instances | config | détails)."""
        defaults = self._default_splitter_sizes()
        sizes = defaults
        try:
            raw = (_prefs.get("ui") or {}).get("splitter_sizes")
            if isinstance(raw, (list, tuple)) and len(raw) >= 3:
                sizes = [max(1, int(raw[0])), max(1, int(raw[1])), max(1, int(raw[2]))]
        except Exception:
            sizes = defaults
        try:
            self.main_splitter.setSizes(sizes)
        except Exception:
            try:
                self.main_splitter.setSizes(defaults)
            except Exception:
                pass

    def _schedule_save_splitter_sizes(self):
        """Debounce : évite d'écrire settings.json à chaque pixel de drag."""
        try:
            t = getattr(self, "_splitter_save_timer", None)
            if t is None:
                t = QTimer(self)
                t.setSingleShot(True)
                t.timeout.connect(self._save_splitter_sizes)
                self._splitter_save_timer = t
            t.start(400)
        except Exception:
            self._save_splitter_sizes()

    def _save_splitter_sizes(self):
        """Persiste les largeurs actuelles du splitter."""
        try:
            sp = getattr(self, "main_splitter", None)
            if sp is None:
                return
            sizes = [int(x) for x in sp.sizes()]
            if len(sizes) < 3:
                return
            # Ne pas écraser avec des tailles nulles si un panneau est masqué
            if sizes[1] <= 0 and not self.configDock.isVisible():
                prev = (_prefs.get("ui") or {}).get("splitter_sizes") or []
                if isinstance(prev, (list, tuple)) and len(prev) >= 3:
                    sizes[1] = max(220, int(prev[1]))
            if sizes[2] <= 0 and not self.right_panel.isVisible():
                prev = (_prefs.get("ui") or {}).get("splitter_sizes") or []
                if isinstance(prev, (list, tuple)) and len(prev) >= 3:
                    sizes[2] = max(240, int(prev[2]))
            ui = _prefs.setdefault("ui", {})
            ui["splitter_sizes"] = sizes[:3]
            save_prefs(_prefs)
        except Exception:
            pass

    def closeEvent(self, event):
        global _discord_bot

        try:
            self._save_window_geometry()
        except Exception:
            pass
        try:
            self._save_splitter_sizes()
        except Exception:
            pass

        try:
            flush_save_prefs()
        except Exception:
            pass

        try:
            _discord_bot.stop()
        except Exception:
            pass

        try:
            if hasattr(self, "_bg_executor"):
                self._bg_executor.shutdown(wait=False)
        except Exception:
            pass

        super().closeEvent(event)

    def on_bus_goodbye_kill(self, title: str):
        """
        Fermeture + kill demandée par l'instance elle-même.
        On réutilise le kill standard UI (on_card_kill) pour rester cohérent.
        """
        try:
            self.on_card_kill(title)
        except Exception as e:
            print(f"[GOODBYE_KILL] kill failed for {title}: {e}")

    def on_bus_remove(self, title: str):
        pass

    def _reset_all_active_reddot_resettable(self):
        """Remet reddot_resettable=True sur toutes les instances actives (action UI)."""
        with _state_lock:
            for title, inst in _instances.items():
                if inst.stopped:
                    continue
                inst.reddot_resettable = True
                self._reddot_block_until.pop(title, None)
        self._reddot_since.clear()
        self._reddot_blocked_logged.clear()

    def on_toggle_auto_reddot_relaunch(self, _state):
        self.auto_reddot_relaunch_enabled = self.chk_auto_reddot_relaunch.isChecked()
        _prefs["autoReddotRelaunch"] = bool(self.auto_reddot_relaunch_enabled)
        save_prefs(_prefs)
        self._reset_all_active_reddot_resettable()
        app_log_info(
            "Relance auto reddot "
            f"{'activée' if self.auto_reddot_relaunch_enabled else 'désactivée'} "
            "— instances actives remises resettable"
        )

    def on_toggle_hb_history(self, _state):
        val = bool(self.chk_hb_history.isChecked())
        _prefs["hb_history_enabled"] = val
        save_prefs(_prefs)
        app_log_info(
            f"Stockage historique heartbeats {'activé' if val else 'désactivé'}"
        )

    def on_toggle_euro_counter(self, _state):
        val = bool(self.chk_euro_counter.isChecked())
        _prefs.setdefault("ui", {})["euro_counter_visible"] = val
        save_prefs(_prefs)
        try:
            self.panel_euros.setVisible(val)
        except Exception:
            pass
        app_log_info(f"Bouton € {'affiché' if val else 'masqué'}")

    def on_toggle_config_panel(self, checked: bool):
        """Affiche / masque le panneau central Configs & Boutons."""
        try:
            self.configDock.setVisible(bool(checked))
        except Exception:
            pass
        _prefs.setdefault("ui", {})["config_panel_visible"] = bool(checked)
        save_prefs(_prefs)
        QTimer.singleShot(0, self._restore_splitter_sizes)

    def on_toggle_right_panel(self, checked: bool):
        """Affiche / masque le panneau Sous-contrôleurs & détails."""
        try:
            self.right_panel.setVisible(bool(checked))
        except Exception:
            pass
        _prefs.setdefault("ui", {})["right_panel_visible"] = bool(checked)
        save_prefs(_prefs)
        QTimer.singleShot(0, self._restore_splitter_sizes)

    def _update_compact_tooltip(self):
        self.btn_toggle_compact.setToolTip(
            "Agrandir les cartes et afficher leurs boutons"
            if self._compact_instances
            else "Réduire les cartes en mode compact"
        )

    def on_toggle_compact_instances(self, checked: bool):
        """Active / désactive le mode compact des cartes d'instances."""
        self._compact_instances = bool(checked)
        self._update_compact_tooltip()
        _prefs.setdefault("ui", {})["compact_instances"] = self._compact_instances
        save_prefs(_prefs)
        self._apply_card_layout()

    def on_change_card_height(self, value: int):
        _prefs.setdefault("ui", {})["card_height"] = value
        save_prefs(_prefs)
        self._apply_card_layout()

    def _apply_card_layout(self):
        """Redimensionne aussi les cartes masquées par le filtre sans les recréer."""
        self.list.verticalScrollBar().setSingleStep(instance_card_height())
        for i in range(self.list.count()):
            it = self.list.item(i)
            if not it:
                continue
            card = self.list.itemWidget(it)
            if card is not None:
                card.set_compact_mode(self._compact_instances)
                card.updateGeometry()
        self._list_widths_dirty = True
        self._adjust_item_widths()
        try:
            self.list.doItemsLayout()
        except Exception:
            pass
        self.list.update()

    def on_toggle_always_on_top(self, _state):
        """Épingle / désépingle la fenêtre SnowMaster au-dessus des autres."""
        enabled = bool(self.chk_always_on_top.isChecked())
        _prefs.setdefault("ui", {})["always_on_top"] = enabled
        save_prefs(_prefs)
        self._apply_always_on_top(enabled)
        app_log_info(
            f"SnowMaster {'épinglé' if enabled else 'désépinglé'} au premier plan"
        )

    def _apply_always_on_top(self, enabled: bool):
        """Applique Qt.WindowStaysOnTopHint (+ renfort Win32) sans perdre l'état utile."""
        try:
            was_visible = self.isVisible()
            flags = self.windowFlags()
            if enabled:
                new_flags = flags | Qt.WindowStaysOnTopHint
            else:
                new_flags = flags & ~Qt.WindowStaysOnTopHint
            if new_flags != flags:
                self.setWindowFlags(new_flags)
                if was_visible:
                    self.show()
            # Renfort Win32 (fiable une fois le HWND créé)
            try:
                hwnd = int(self.winId())
                if hwnd:
                    insert_after = (
                        win32con.HWND_TOPMOST if enabled else win32con.HWND_NOTOPMOST
                    )
                    win32gui.SetWindowPos(
                        hwnd,
                        insert_after,
                        0,
                        0,
                        0,
                        0,
                        win32con.SWP_NOMOVE
                        | win32con.SWP_NOSIZE
                        | win32con.SWP_NOACTIVATE,
                    )
            except Exception:
                pass
        except Exception as e:
            app_log_warn(f"Impossible d'appliquer always-on-top: {e}")

    def on_change_screen_to_use(self, value: int):
        """Choisit l'écran des prochains lancements et passages au premier plan."""
        n = max(1, int(value))
        _prefs["screen_to_use"] = n
        save_prefs(_prefs)
        app_log_info(f"Écran premier plan mis à jour : {n}")

    def on_change_reddot_relaunch_delay(self, value: int):
        """Met à jour le délai avant reset auto d'une instance en reddot."""
        self.reddot_relaunch_delay_s = int(value)
        _prefs["reddotRelaunchDelay"] = int(value)
        save_prefs(_prefs)
        app_log_info(f"Délai relance reddot mis à jour : {value}s")

    def _refresh_all_instance_card_styles(self):
        """Réapplique voyant + style (bordure / glow) sur toutes les cartes visibles."""
        try:
            for i in range(self.list.count()):
                it = self.list.item(i)
                if not it:
                    continue
                title = it.data(Qt.UserRole)
                card = self.list.itemWidget(it)
                if not title or not card:
                    continue
                with _state_lock:
                    inst = _instances.get(title)
                if not inst:
                    continue
                color = self.instance_color(inst)
                extra = self.fmt_last_update(
                    self._effective_last_update_ts(inst), with_label=True
                )
                card.update_status(color, extra, force=True)
        except Exception as e:
            app_log_warn(f"Rafraîchissement styles cartes: {e}")

    def on_toggle_overwrite_instances(self, _state):
        """Met à jour la préférence 'overwrite_on_load' lorsque l'utilisateur change la checkbox."""
        val = bool(self.chk_overwrite_instances.isChecked())
        _prefs.setdefault("instances", {})["overwrite_on_load"] = val
        save_prefs(_prefs)

    def on_toggle_autopilot(self, _state):
        self.autopilot_enabled = self.chk_autopilot.isChecked()
        _prefs.setdefault("autopilot", {})["enabled"] = bool(self.autopilot_enabled)
        save_prefs(_prefs)
        self.update_autopilot_state_label()

    def on_toggle_autopilot_overwrite(self, _state):
        val = bool(self.chk_autopilot_overwrite.isChecked())
        _prefs.setdefault("autopilot", {})["overwrite"] = val
        save_prefs(_prefs)

    def _save_collapse_pref(self, key: str, expanded: bool):
        """Sauvegarde la préférence d'état collapse/expand."""
        try:
            _prefs.setdefault("ui", {})[key] = bool(expanded)
            save_prefs(_prefs)
        except Exception:
            pass

    def _load_custom_buttons(self):
        """Charge les boutons programmables depuis les préférences."""
        try:
            buttons = _prefs.get("custom_buttons", [])
            if not isinstance(buttons, list):
                buttons = []
            app_log_error(
                f"Chargement de {len(buttons)} bouton(s) depuis les préférences"
            )

            for btn_data in buttons:
                if not isinstance(btn_data, dict):
                    continue

                title = btn_data.get("title", "")
                code = btn_data.get("code", "")
                button_id = btn_data.get("id")

                # Vérifier que le code existe (au moins une action doit être définie)
                if not code or not code.strip():
                    app_log_error(
                        f"Bouton ignoré (pas de code): title='{title}', id='{button_id}'"
                    )
                    continue

                # Générer un ID si manquant
                if not button_id:
                    import uuid

                    button_id = str(uuid.uuid4())

                # Permettre les boutons avec titre vide
                try:
                    self._add_custom_button_ui(str(title), str(code), str(button_id))
                    app_log_error(f"Bouton chargé: title='{title}', id='{button_id}'")
                except Exception as e:
                    app_log_error(f"Erreur lors du chargement du bouton '{title}': {e}")
                    import traceback

                    app_log_error(traceback.format_exc())
        except Exception as e:
            app_log_error(f"Erreur lors du chargement des boutons: {e}")
            import traceback

            app_log_error(traceback.format_exc())

    def _save_custom_buttons(self):
        """Sauvegarde les boutons programmables dans les préférences."""
        try:
            buttons = []
            # Parcourir tous les items du layout (le bouton "Ajouter" n'est pas dans ce layout)
            for i in range(self.custom_buttons_layout.count()):
                item = self.custom_buttons_layout.itemAt(i)
                if item and item.widget():
                    widget = item.widget()
                    # Vérifier si c'est un bouton personnalisé avec les attributs requis
                    if (
                        isinstance(widget, QPushButton)
                        and hasattr(widget, "_button_id")
                        and hasattr(widget, "_button_title")
                        and hasattr(widget, "_button_code")
                    ):
                        # Vérifier que le code n'est pas vide
                        code = widget._button_code
                        if code and code.strip():
                            buttons.append(
                                {
                                    "id": str(widget._button_id),
                                    "title": str(widget._button_title),
                                    "code": str(code),
                                }
                            )
                        else:
                            app_log_error(
                                f"Bouton ignoré lors de la sauvegarde (code vide): '{widget._button_title}'"
                            )

            # Sauvegarder même si la liste est vide (pour effacer les anciens boutons)
            _prefs["custom_buttons"] = buttons
            save_prefs(_prefs)
            app_log_error(f"Boutons sauvegardés: {len(buttons)} bouton(s)")
        except Exception as e:
            app_log_error(f"Erreur lors de la sauvegarde des boutons: {e}")
            import traceback

            app_log_error(traceback.format_exc())

    def _add_custom_button_ui(self, title: str, code: str, button_id: str = None):
        """Ajoute un bouton programmable à l'UI."""
        import uuid

        if button_id is None:
            button_id = str(uuid.uuid4())

        # Permettre titre vide (bouton sans texte)
        btn = QPushButton(title if title else " ")
        btn.setCursor(Qt.PointingHandCursor)
        btn._button_id = button_id
        btn._button_title = title
        btn._button_code = code
        btn._is_executing = False

        # Gérer le clic normal et CTRL+clic
        def on_button_clicked(event):
            if event.modifiers() & Qt.ControlModifier:
                # CTRL+clic : modifier
                self.on_edit_custom_button(button_id)
            else:
                # Clic normal : exécuter
                if not btn._is_executing:
                    self.on_execute_custom_button(code, btn)

        btn.mousePressEvent = on_button_clicked

        # Insérer avant le bouton "Ajouter"
        insert_index = self.custom_buttons_layout.count() - 1
        self.custom_buttons_layout.insertWidget(insert_index, btn)

    def on_add_custom_button(self):
        """Ouvre le dialogue pour ajouter un nouveau bouton."""
        dialog = CustomButtonDialog(self)
        if dialog.exec() == QDialog.Accepted:
            title = dialog.get_title()
            code = dialog.get_code()
            # Permettre titre vide, mais au moins une action doit être définie
            if code:
                self._add_custom_button_ui(title, code)
                self._save_custom_buttons()

    def on_edit_custom_button(self, button_id: str):
        """Ouvre le dialogue pour modifier un bouton existant."""
        # Trouver le bouton
        btn = None
        for i in range(self.custom_buttons_layout.count()):
            item = self.custom_buttons_layout.itemAt(i)
            if item and item.widget():
                w = item.widget()
                if hasattr(w, "_button_id") and w._button_id == button_id:
                    btn = w
                    break

        if not btn:
            return

        # Parser le code pour extraire close et open
        close_keywords = ""
        open_keywords = ""
        try:
            lines = btn._button_code.strip().split("\n")
            for line in lines:
                line = line.strip()
                if ":" in line:
                    action, targets = line.split(":", 1)
                    action = action.strip().lower()
                    targets = targets.strip()
                    if action == "close":
                        close_keywords = targets
                    elif action == "open":
                        open_keywords = targets
        except Exception:
            pass

        dialog = CustomButtonDialog(
            self,
            btn._button_title,
            close_keywords,
            open_keywords,
            is_edit=True,
            button_id=button_id,
        )
        if dialog.exec() == QDialog.Accepted:
            title = dialog.get_title()
            code = dialog.get_code()
            # Permettre titre vide, mais au moins une action doit être définie
            if code:
                # Mettre à jour le bouton
                btn.setText(title if title else " ")
                btn._button_title = title
                btn._button_code = code
                self._save_custom_buttons()
        elif hasattr(dialog, "delete_requested") and dialog.delete_requested:
            # Supprimer le bouton
            self._remove_custom_button(button_id)

    def _remove_custom_button(self, button_id: str):
        """Supprime un bouton programmable."""
        # Trouver et supprimer le bouton
        for i in range(self.custom_buttons_layout.count()):
            item = self.custom_buttons_layout.itemAt(i)
            if item and item.widget():
                w = item.widget()
                if hasattr(w, "_button_id") and w._button_id == button_id:
                    # Arrêter le timer avant de supprimer
                    if hasattr(w, "_pulse_timer") and w._pulse_timer:
                        try:
                            w._pulse_timer.stop()
                            w._pulse_timer.deleteLater()
                        except Exception:
                            pass
                        w._pulse_timer = None

                    # Marquer comme non-exécutant
                    if hasattr(w, "_is_executing"):
                        w._is_executing = False

                    self.custom_buttons_layout.removeWidget(w)
                    w.deleteLater()
                    self._save_custom_buttons()
                    break

    def on_execute_custom_button(self, code: str, btn: QPushButton = None):
        """Exécute le code d'un bouton programmable avec animation."""
        if btn:
            btn._is_executing = True
            # Sauvegarder l'état original
            btn._original_text = btn.text()
            btn._original_style = btn.styleSheet() if btn.styleSheet() else ""

            # Animation : changer la couleur du bouton avec un effet de pulsation
            # IMPORTANT: Créer le timer dans le thread principal Qt avec self comme parent
            btn.setText("⏳ " + (btn._button_title if btn._button_title else ""))
            btn._pulse_state = 0  # 0 = clair, 1 = foncé

            # Créer le timer avec self comme parent pour qu'il soit dans le thread principal
            pulse_timer = QTimer(self)
            pulse_timer.setSingleShot(False)  # Timer répétitif

            # Utiliser une fonction qui vérifie l'état avant d'appeler _pulse_button
            def pulse_callback():
                try:
                    if btn and hasattr(btn, "_is_executing") and btn._is_executing:
                        self._pulse_button(btn)
                    else:
                        # Arrêter le timer si le bouton n'est plus en exécution
                        if pulse_timer:
                            pulse_timer.stop()
                except (RuntimeError, AttributeError):
                    if pulse_timer:
                        pulse_timer.stop()

            pulse_timer.timeout.connect(pulse_callback)
            btn._pulse_timer = pulse_timer
            pulse_timer.start(500)  # Change toutes les 500ms
            self._pulse_button(btn)  # Premier état

        # Exécuter directement dans le thread principal (les opérations sont déjà asynchrones)
        actions_performed = False
        try:
            lines = code.strip().split("\n")
            for line in lines:
                line = line.strip()
                if not line:
                    continue

                # Parser la ligne : "close : Metiers,Halouf" ou "open : Vidage"
                if ":" in line:
                    action, targets = line.split(":", 1)
                    action = action.strip().lower()
                    targets = targets.strip()

                    if action == "close":
                        # Fermer les instances dont le titre contient un des mots-clés
                        keywords = [t.strip() for t in targets.split(",") if t.strip()]
                        if self._close_instances_by_keywords(keywords):
                            actions_performed = True
                    elif action == "open":
                        # Lancer les instances dont le titre contient le mot-clé
                        keywords = [t.strip() for t in targets.split(",") if t.strip()]
                        if self._open_instances_by_keywords(keywords):
                            actions_performed = True
        except Exception as e:
            app_log_error(f"Erreur lors de l'exécution du bouton: {e}")
            QMessageBox.warning(self, "Erreur", f"Erreur lors de l'exécution:\n{e}")
        finally:
            if btn:
                # Restaurer l'état normal après un court délai
                # Le délai permet aux opérations asynchrones de démarrer
                delay = 300 if actions_performed else 150
                QTimer.singleShot(delay, lambda: self._restore_button_state(btn))

    def _pulse_button(self, btn: QPushButton):
        """Change la couleur du bouton pour créer un effet de pulsation."""
        # Vérifier que le bouton existe encore et n'a pas été supprimé
        try:
            if (
                not btn
                or not hasattr(btn, "_pulse_state")
                or not hasattr(btn, "_is_executing")
            ):
                return

            # Vérifier que le bouton n'a pas été supprimé
            if not btn._is_executing:
                return

            if btn._pulse_state == 0:
                btn.setStyleSheet("QPushButton { background-color: #3b82f6; }")
                btn._pulse_state = 1
            else:
                btn.setStyleSheet("QPushButton { background-color: #60a5fa; }")
                btn._pulse_state = 0
            btn.repaint()
        except RuntimeError:
            # Le bouton a été supprimé, arrêter le timer
            if hasattr(btn, "_pulse_timer") and btn._pulse_timer:
                try:
                    btn._pulse_timer.stop()
                    btn._pulse_timer.deleteLater()
                except Exception:
                    pass
                btn._pulse_timer = None
        except Exception:
            pass

    def _restore_button_state(self, btn: QPushButton):
        """Restaure l'état normal du bouton après l'exécution."""
        if not btn:
            return

        # Vérifier que nous sommes dans le thread principal
        if not hasattr(btn, "_is_executing"):
            return

        btn._is_executing = False

        # Arrêter le timer de pulsation si il existe
        if hasattr(btn, "_pulse_timer") and btn._pulse_timer:
            try:
                btn._pulse_timer.stop()
                btn._pulse_timer.deleteLater()
            except Exception:
                pass
            finally:
                btn._pulse_timer = None

        # Nettoyer les attributs de pulsation
        if hasattr(btn, "_pulse_state"):
            delattr(btn, "_pulse_state")

        # Restaurer le style et le texte
        if hasattr(btn, "_original_style") and btn._original_style:
            # Si il y avait un style original, le restaurer
            btn.setStyleSheet(btn._original_style)
        else:
            # Sinon, réinitialiser complètement le style pour reprendre le style global
            btn.setStyleSheet("")
            # Forcer la mise à jour du style en désactivant puis réactivant
            btn.style().unpolish(btn)
            btn.style().polish(btn)

        if hasattr(btn, "_button_title"):
            btn.setText(btn._button_title if btn._button_title else " ")
        elif hasattr(btn, "_original_text"):
            btn.setText(btn._original_text)

        # Forcer la mise à jour visuelle
        btn.update()
        btn.repaint()

    def _close_instances_by_keywords(self, keywords: list) -> bool:
        """Ferme les instances dont le titre contient un des mots-clés.
        Retourne True si au moins une instance a été fermée, False sinon."""
        if not keywords:
            return False

        with _state_lock:
            instances_snapshot = list(_instances.keys())

        closed_count = 0
        for title in instances_snapshot:
            for keyword in keywords:
                if keyword.lower() in title.lower():
                    self.on_card_kill(title)
                    closed_count += 1
                    break

        if closed_count > 0:
            QTimer.singleShot(
                100,
                lambda: (
                    self.update_sub_list(),
                    self.update_selected_details(),
                    self.update_global_dot(),
                    self.update_instances_count(),
                ),
            )
            return True
        return False

    def _open_instances_by_keywords(self, keywords: list) -> bool:
        """Lance les instances dont le titre contient un des mots-clés avec un délai entre chaque lancement.
        Retourne True si au moins une instance a été lancée, False sinon."""
        if not keywords:
            return False

        with _state_lock:
            instances_snapshot = list(_instances.keys())

        # Récupérer le délai configuré
        try:
            delay_s = int(self.spin_launch_delay.value())
        except Exception:
            delay_s = 0

        # Collecter toutes les instances à lancer
        instances_to_launch = []
        for title in instances_snapshot:
            for keyword in keywords:
                if keyword.lower() in title.lower():
                    # Vérifier si l'instance est déjà en cours d'exécution
                    inst = _instances.get(title)
                    if inst and inst.pid:
                        try:
                            # Vérifier si le processus existe encore
                            psutil.Process(int(inst.pid))
                            # Le processus existe, on ne relance pas
                            continue
                        except (psutil.NoSuchProcess, psutil.AccessDenied, ValueError):
                            # Le processus n'existe plus, on peut relancer
                            pass

                    instances_to_launch.append(title)
                    break

        if not instances_to_launch:
            return False

        # Lancer les instances avec un délai entre chaque (utiliser QTimer pour ne pas bloquer l'UI)
        for idx, title in enumerate(instances_to_launch):
            delay_ms = idx * delay_s * 1000  # Convertir en millisecondes
            QTimer.singleShot(
                delay_ms,
                lambda t=title: self.on_card_relaunch(t),
            )

        # Mettre à jour l'UI après le dernier lancement
        total_delay_ms = len(instances_to_launch) * delay_s * 1000
        QTimer.singleShot(
            total_delay_ms + 100,
            lambda: (
                self.update_sub_list(),
                self.update_selected_details(),
                self.update_global_dot(),
                self.update_instances_count(),
            ),
        )
        return True

    def on_change_launch_delay(self, value: int):
        # sauvegarde immédiate dans les prefs
        _prefs.setdefault("instances", {})["launch_delay"] = int(value)
        save_prefs(_prefs)

    def on_change_reddot(self, value: int):
        """Met à jour le délai du reddot (heartbeat timeout) et sauvegarde dans les prefs."""
        global HEARTBEAT_RED_S
        # Mettre à jour la variable globale
        HEARTBEAT_RED_S = int(value)
        # Sauvegarder dans les préférences
        _prefs["reddot"] = int(value)
        save_prefs(_prefs)
        app_log_info(f"Délai reddot mis à jour : {value}s")

    def on_toggle_instance_launch_mode(self, _state):
        """Instances: décoché=load_only, coché=load_and_launch"""
        mode = (
            "load_and_launch" if self.chk_instance_launch.isChecked() else "load_only"
        )
        _prefs.setdefault("instances", {})["mode"] = mode
        save_prefs(_prefs)
        self.update_autopilot_state_label()

    def on_toggle_autopilot_mode(self, _state):
        """Autopilote: décoché=load_only, coché=load_and_launch"""
        self.autopilot_mode = (
            "load_and_launch" if self.chk_autopilot_launch.isChecked() else "load_only"
        )
        _prefs.setdefault("autopilot", {})["mode"] = self.autopilot_mode
        save_prefs(_prefs)
        self.update_autopilot_state_label()

    def on_change_instance_mode(self, mode: str):
        _prefs.setdefault("instances", {})["mode"] = str(mode)
        save_prefs(_prefs)
        # Met à jour l'affichage éventuellement si besoin
        self.update_autopilot_state_label()

    def on_change_autopilot_mode(self, mode: str):
        self.autopilot_mode = mode
        _prefs.setdefault("autopilot", {})["mode"] = mode
        save_prefs(_prefs)
        self.update_autopilot_state_label()

    def on_instances_reordered(self, titles_in_order: List[str]):
        """Persist l’ordre après drag & drop."""
        # Filtrer None / doublons au cas où
        clean = [t for t in titles_in_order if t]
        # Ajoute ceux non listés (si Qt n’a renvoyé que la page visible, par ex.)
        with _state_lock:
            for t in _instances.keys():
                if t not in clean:
                    clean.append(t)
        self.instance_order = clean
        _prefs.setdefault("instances", {})["order"] = clean
        save_prefs(_prefs)

    def on_autopilot_load_plan(self):
        path, _ = QFileDialog.getOpenFileName(
            self, "Charger planning autopilote", "", "JSON (*.json);;Tous (*.*)"
        )
        if not path:
            return
        try:
            with open(path, "r", encoding="utf-8") as f:
                data = json.load(f)
            schedules = data.get("schedules")
            if not isinstance(schedules, list):
                raise ValueError("Format inattendu: 'schedules' (liste) manquant.")
            self.autopilot_schedules = schedules
            _prefs.setdefault("autopilot", {})["schedules"] = schedules
            save_prefs(_prefs)
            QMessageBox.information(
                self, "Autopilote", f"{len(schedules)} créneau(x) chargé(s)."
            )
        except Exception as e:
            QMessageBox.warning(
                self, "Erreur", f"Impossible de charger le planning:\n{e}"
            )
        self.update_autopilot_state_label()

    def on_autopilot_save_plan(self):
        path, _ = QFileDialog.getSaveFileName(
            self, "Enregistrer planning autopilote", "", "JSON (*.json);;Tous (*.*)"
        )
        if not path:
            return
        data = {"schedules": self.autopilot_schedules}
        try:
            with open(path, "w", encoding="utf-8") as f:
                json.dump(data, f, ensure_ascii=False, indent=2)
            QMessageBox.information(self, "Autopilote", "Planning sauvegardé.")
        except Exception as e:
            QMessageBox.warning(self, "Erreur", f"Impossible d'enregistrer:\n{e}")

    def update_autopilot_state_label(self, active: Optional[dict] = None):
        if not self.autopilot_enabled:
            self._autopilot_status_text = "Autopilote: désactivé"
        else:
            if active is None:
                tmp_prefs = dict(_prefs)
                tmp_prefs.setdefault("autopilot", {})
                tmp_prefs["autopilot"]["schedules"] = self.autopilot_schedules
                active = match_autopilot_schedule(tmp_prefs)
            if active:
                nm = active.get("name", "(sans nom)")
                cfg = active.get("config", "(aucun)")
                self._autopilot_status_text = f"Actif: {nm} → {os.path.basename(cfg)}"
            else:
                self._autopilot_status_text = "Aucun créneau actif"
        self.lbl_autopilot_status.setText(self._autopilot_status_text)

    def evaluate_autopilot_now(self):
        """
        Forcer l'évaluation — on appelle la périodique avec force=True pour forcer l'action
        même si la clé calculée est identique à la précédente.
        """
        try:
            # force = True permet de bypasser le check `if key == self._last_autopilot_active_key: return`
            self.evaluate_autopilot_periodic(force=True)
        except Exception as e:
            print("Erreur evaluate_autopilot_now:", e)

    def evaluate_autopilot_periodic(self, force: bool = False):
        """
        Évaluation périodique de l'autopilote.
        - Si force=True : on force l'évaluation même si la clé n'a pas changé.
        - Si aucun créneau actif -> on ferme TOUT de suite (kill_and_clear_all).
        - Si un créneau devient actif -> on charge la config et autostart (si demandé),
        mais on évite de relancer des instances qui sont déjà en cours.
        """
        if not self.autopilot_enabled:
            self._last_autopilot_active_key = None
            self.update_autopilot_state_label(active=None)
            return

        run_prefs = dict(_prefs)
        run_prefs.setdefault("autopilot", {})
        run_prefs["autopilot"]["schedules"] = self.autopilot_schedules
        active = match_autopilot_schedule(run_prefs)
        self.update_autopilot_state_label(active=active)

        key = None
        if active:
            key = f"{active.get('name','')}-{active.get('days','')}-{active.get('from','')}-{active.get('to','')}-{active.get('config','')}"

        # si pas force et pas de changement -> rien à faire
        if (not force) and (key == self._last_autopilot_active_key):
            return

        prev = self._last_autopilot_active_key
        self._last_autopilot_active_key = key

        # Si aucun créneau actif -> on ferme toutes les instances immédiatement
        # Lire comportement overwrite autopilot
        try:
            ap_overwrite = bool(self.chk_autopilot_overwrite.isChecked())
        except Exception:
            ap_overwrite = bool(_prefs.get("autopilot", {}).get("overwrite", False))

        # Si aucun créneau actif -> on ferme seulement si overwrite_autopilot est ON
        if not active:
            if ap_overwrite:
                try:
                    self.kill_and_clear_all()
                except Exception as e:
                    print("Erreur lors de kill_and_clear_all (no active schedule):", e)
            return

        # Si on arrive ici, un créneau est actif.
        # Si on venait d'un autre créneau (prev != key) et prev non None -> on nettoie d'abord.
        # Si on change de créneau → ne nettoyer que si overwrite_autopilot est ON
        if prev is not None and prev != key:
            if ap_overwrite:
                try:
                    self.kill_and_clear_all()
                except Exception as e:
                    print(
                        "Erreur lors de kill_and_clear_all (changement de créneau):", e
                    )

        # Charge la config du planning (chemin résolu : relatif sous SnowMaster/autopilot/ ou absolu)
        cfg_path = resolve_autopilot_config_path(_prefs, active.get("config") or "")
        if not cfg_path or not os.path.exists(cfg_path):
            QMessageBox.warning(self, "Autopilote", f"Config introuvable:\n{cfg_path}")
            return

        autostart = self.autopilot_mode == "load_and_launch"
        # on charge la config : on_load_config gérera l'autostart (avec protection)
        self.on_load_config(path=cfg_path, autostart=autostart)


# ---------------------- HTTP client helper (used by GUI & runner) -------------------
def _post_json(path: str, payload: dict, timeout=2.0):
    url = f"http://{API_HOST}:{API_PORT}{path}"
    data = json.dumps(payload).encode("utf-8")
    req = urllib.request.Request(
        url, data=data, headers={"Content-Type": "application/json"}
    )
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return json.loads(resp.read().decode("utf-8"))


def send_discord_hook_state(total_eur: float, active_count: int, red_count: int):
    """
    Webhook horaire : état des lieux compact (total € + actives + reddots).
    Reçoit les valeurs déjà calculées par l'UI (update_revenue_counter / update_instances_count).
    """
    try:
        discord_cfg = _prefs.get("discord", {})
    except Exception:
        discord_cfg = {}

    enabled = bool(discord_cfg.get("enabled", False))
    webhook_url = str(discord_cfg.get("webhookstate") or "").strip()

    if not enabled:
        return
    if not webhook_url:
        print("[DISCORD STATE] Webhook non configuré.")
        return

    amount_txt = (
        f"{total_eur:,.2f}".replace(",", "\x00").replace(".", ",").replace("\x00", " ")
        + " €"
    )

    active_txt = (
        f"🟢 **{active_count}** active"
        if active_count == 1
        else f"🟢 **{active_count}** actives"
    )

    desc_parts = [active_txt]
    if red_count > 0:
        desc_parts.append(
            f"🔴 **{red_count}** reddot"
            if red_count == 1
            else f"🔴 **{red_count}** reddots"
        )

    if red_count == 0:
        color = 0x10B981
    elif red_count == 1:
        color = 0xF59E0B
    else:
        color = 0xEF4444

    payload = {
        "embeds": [
            {
                "title": amount_txt,
                "description": "\n".join(desc_parts),
                "color": color,
            }
        ]
    }

    try:
        data = json.dumps(payload).encode("utf-8")
        req = urllib.request.Request(
            webhook_url,
            data=data,
            headers={
                "Content-Type": "application/json",
                "User-Agent": DISCORD_WEBHOOK_USER_AGENT,
            },
        )
        with urllib.request.urlopen(req, timeout=10.0) as resp:
            print(f"[DISCORD STATE] ✓ Envoyé (HTTP {resp.getcode()})")
    except Exception as e:
        print(f"[DISCORD STATE] ✗ Erreur envoi : {e}")


def send_discord_hook_success():
    """
    Envoie un webhook Discord simple :
    Embed : 🟢 Tout est revenu au VERT !
    """
    # Récupération basique du webhook (à adapter selon ton stockage)
    try:
        discord_cfg = _prefs.get("discord", {})
    except Exception:
        discord_cfg = {}

    webhook_url = str(discord_cfg.get("webhooksuccess") or "").strip()
    enabled = bool(discord_cfg.get("enabled", False))

    if not enabled or not webhook_url:
        print("[DISCORD SUCCESS] Webhook non configuré / désactivé.")
        return

    # Ajouter l'heure précise
    from datetime import datetime

    now_time = datetime.now().strftime("%H:%M:%S")

    # Embed Discord minimal
    payload = {
        "embeds": [
            {
                "description": "🟢 **Tout est revenu au VERT !** Le problème a été résolu.",
                "color": 0x10B981,
                "footer": {"text": f"⏰ {now_time}"},
            }
        ]
    }

    try:
        data = json.dumps(payload).encode("utf-8")
        req = urllib.request.Request(
            webhook_url,
            data=data,
            headers={
                "Content-Type": "application/json",
                "User-Agent": DISCORD_WEBHOOK_USER_AGENT,
            },
        )
        with urllib.request.urlopen(req, timeout=10.0) as resp:
            print(f"[DISCORD SUCCESS] ✓ Envoyé (HTTP {resp.getcode()})")
    except Exception as e:
        print(f"[DISCORD SUCCESS] ✗ Erreur envoi : {e}")


def send_discord_hook():
    """
    Envoie un webhook Discord compact quand le voyant global passe au rouge.
    Format: une seule instance avec ses sous-contrôleurs en rouge.
    """
    print("[DISCORD HOOK] Fonction appelée...")

    try:
        discord_cfg = _prefs.get("discord", {})
    except Exception:
        discord_cfg = {}

    enabled = bool(discord_cfg.get("enabled", False))
    webhook_url = str(discord_cfg.get("webhookreddot") or "").strip()

    if not enabled:
        print("[DISCORD HOOK] Discord désactivé dans les préférences")
        return
    if not webhook_url:
        print("[DISCORD HOOK] Webhook URL vide")
        return

    # Trouver la première instance en rouge avec ses détails
    now = time.time()
    red_instance_title = None
    red_subs = []  # Liste des sous-contrôleurs en rouge
    green_subs = []  # Liste des sous-contrôleurs OK
    main_is_red = False
    total_red_count = 0

    try:
        with _state_lock:
            # D'abord compter le total d'instances en rouge
            for title, inst in _instances.items():
                if inst.stopped or getattr(inst, "manual_empty", False):
                    continue
                age_main = (now - inst.last_heartbeat) if inst.last_heartbeat else 1e9
                is_red = age_main >= HEARTBEAT_RED_S
                if not is_red:
                    for _, info in inst.sub_map.items():
                        try:
                            ts = (
                                float(info.get("ts"))
                                if isinstance(info, dict) and info.get("ts") is not None
                                else float(info)
                            )
                        except Exception:
                            ts = 0.0
                        if (now - ts if ts else 1e9) >= HEARTBEAT_RED_S:
                            is_red = True
                            break
                if is_red:
                    total_red_count += 1

            # Ensuite trouver les détails de la première instance en rouge
            for title, inst in _instances.items():
                if inst.stopped or getattr(inst, "manual_empty", False):
                    continue

                age_main = (now - inst.last_heartbeat) if inst.last_heartbeat else 1e9
                instance_is_red = False

                # Vérifier le heartbeat principal (Master)
                if age_main >= HEARTBEAT_RED_S:
                    instance_is_red = True
                    main_is_red = True

                # Vérifier chaque sous-contrôleur
                for sub_key, info in inst.sub_map.items():
                    try:
                        ts = (
                            float(info.get("ts"))
                            if isinstance(info, dict) and info.get("ts") is not None
                            else float(info)
                        )
                        alias = (
                            info.get("alias", sub_key)
                            if isinstance(info, dict)
                            else sub_key
                        )
                    except Exception:
                        ts = 0.0
                        alias = sub_key

                    age = (now - ts) if ts else 1e9
                    if age >= HEARTBEAT_RED_S:
                        instance_is_red = True
                        red_subs.append(alias)
                    else:
                        green_subs.append(alias)

                if instance_is_red:
                    red_instance_title = title
                    break  # On prend la première instance en rouge
                else:
                    # Reset pour la prochaine instance
                    red_subs = []
                    green_subs = []
                    main_is_red = False

    except Exception as e:
        print(f"[DISCORD HOOK] Erreur lors de l'analyse: {e}")
        return

    if not red_instance_title:
        print("[DISCORD HOOK] Aucune instance en rouge trouvée")
        return

    # Construire le message compact avec retours à la ligne
    parts = [f"**{red_instance_title}**"]

    # Ajouter Master si en rouge
    if main_is_red:
        red_subs.insert(0, "Master")

    # Sous-contrôleurs en rouge
    if red_subs:
        parts.append(f"🔴 {', '.join(red_subs)}")

    # Sous-contrôleurs OK (optionnel, seulement s'il y en a peu)
    if green_subs and len(green_subs) <= 5:
        parts.append(f"🟢 {', '.join(green_subs)}")
    elif green_subs:
        parts.append(f"🟢 {len(green_subs)} OK")

    description = "\n".join(parts)

    # Ajouter le compteur si plusieurs instances en rouge
    if total_red_count > 1:
        description += f"\n+{total_red_count - 1} autre(s)"

    print(f"[DISCORD HOOK] Message: {description}")

    now_time = datetime.now().strftime("%H:%M:%S")

    # Payload compact
    payload = {
        "embeds": [
            {
                "title": "🔴 REDDOT",
                "description": description,
                "color": 16711680,  # Rouge
                "footer": {"text": f"⏰ {now_time}"},
            }
        ]
    }

    try:
        data = json.dumps(payload).encode("utf-8")
        req = urllib.request.Request(
            webhook_url,
            data=data,
            headers={
                "Content-Type": "application/json",
                "User-Agent": DISCORD_WEBHOOK_USER_AGENT,
            },
        )
        with urllib.request.urlopen(req, timeout=10.0) as resp:
            status = resp.getcode()
            resp.read()
            print(f"[DISCORD HOOK] ✓ Envoyé (HTTP {status})")
    except urllib.error.HTTPError as e:
        error_body = ""
        try:
            error_body = e.read().decode("utf-8")
        except Exception:
            pass
        print(f"[DISCORD HOOK] ✗ HTTP {e.code}: {error_body}")
        app_log_warn(f"[DISCORD HOOK] HTTP {e.code}: {error_body}")
    except Exception as e:
        print(f"[DISCORD HOOK] ✗ Erreur: {e}")
        app_log_warn(f"[DISCORD HOOK] envoi échoué: {e}")


def post_json_with_retry(path: str, payload: dict, timeout=2.0, retries=5, delay=0.5):
    url = f"http://{API_HOST}:{API_PORT}{path}"
    data = json.dumps(payload).encode("utf-8")
    for i in range(retries):
        try:
            req = urllib.request.Request(
                url, data=data, headers={"Content-Type": "application/json"}
            )
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                return json.loads(resp.read().decode("utf-8"))
        except Exception:
            time.sleep(delay)
    # last try without swallowing exception
    req = urllib.request.Request(
        url, data=data, headers={"Content-Type": "application/json"}
    )
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return json.loads(resp.read().decode("utf-8"))


# ---------------------- Runner (integrated) -------------------
CREATE_NEW_CONSOLE = 0x00000010


def acquire_mouse_lock(owner, ttl=120.0, poll=0.5):
    """Loop until we acquire the global mouse lock via HTTP endpoint."""
    while True:
        try:
            resp = post_json_with_retry(
                "/mouse_lock/acquire",
                {"owner": owner, "ttl": ttl},
                timeout=3.0,
                retries=3,
                delay=0.3,
            )
            if resp.get("ok"):
                return True
        except Exception:
            pass
        time.sleep(poll)


def release_mouse_lock(owner):
    try:
        post_json_with_retry(
            "/mouse_lock/release", {"owner": owner}, timeout=2.0, retries=2, delay=0.2
        )
    except Exception:
        pass


def is_top_level_candidate(hwnd):
    try:
        if not win32gui.IsWindow(hwnd):
            return False
        if not win32gui.IsWindowVisible(hwnd):
            return False
        exstyle = win32gui.GetWindowLong(hwnd, win32con.GWL_EXSTYLE)
        if exstyle & win32con.WS_EX_TOOLWINDOW:
            return False
        if win32gui.GetWindow(hwnd, win32con.GW_OWNER):
            return False
        title = win32gui.GetWindowText(hwnd)
        if not title.strip():
            return False
        return True
    except Exception:
        return False


def get_window_area(hwnd):
    try:
        l, t, r, b = win32gui.GetWindowRect(hwnd)
        return max(0, r - l) * max(0, b - t)
    except Exception:
        return 0


def find_hwnds_for_pid(pid):
    hwnds = []

    def enum_handler(hwnd, _):
        try:
            if not is_top_level_candidate(hwnd):
                return
            _, wnd_pid = win32process.GetWindowThreadProcessId(hwnd)
            if wnd_pid == pid:
                hwnds.append(hwnd)
        except Exception:
            pass

    win32gui.EnumWindows(enum_handler, None)
    return hwnds


def find_hwnds_for_pid_allow_empty_title(pid, allow_owned=True):
    """
    Comme find_hwnds_for_pid mais accepte les fenêtres avec titre vide.
    allow_owned=True : inclut les fenêtres avec owner (certaines apps ont une fenêtre principale "owned").
    """
    hwnds = []

    def enum_handler(hwnd, _):
        try:
            if not win32gui.IsWindow(hwnd) or not win32gui.IsWindowVisible(hwnd):
                return
            exstyle = win32gui.GetWindowLong(hwnd, win32con.GWL_EXSTYLE)
            if exstyle & win32con.WS_EX_TOOLWINDOW:
                return
            if not allow_owned and win32gui.GetWindow(hwnd, win32con.GW_OWNER):
                return
            _, wnd_pid = win32process.GetWindowThreadProcessId(hwnd)
            if wnd_pid == pid:
                hwnds.append(hwnd)
        except Exception:
            pass

    win32gui.EnumWindows(enum_handler, None)
    return hwnds


def find_hwnds_for_pid_minimal(pid):
    """
    Toute fenêtre visible appartenant au pid (aucun filtre exstyle/owner).
    Fallback quand find_hwnds_for_pid_allow_empty_title ne trouve rien.
    """
    hwnds = []

    def enum_handler(hwnd, _):
        try:
            if not win32gui.IsWindow(hwnd) or not win32gui.IsWindowVisible(hwnd):
                return
            _, wnd_pid = win32process.GetWindowThreadProcessId(hwnd)
            if wnd_pid == pid:
                hwnds.append(hwnd)
        except Exception:
            pass

    win32gui.EnumWindows(enum_handler, None)
    return hwnds


def get_recent_child_pids(root_pid, since_ts):
    pids = set()
    try:
        root = psutil.Process(root_pid)
        pids.add(root_pid)
        for child in root.children(recursive=True):
            try:
                if child.create_time() >= since_ts - 1:
                    pids.add(child.pid)
            except Exception:
                pids.add(child.pid)
    except psutil.NoSuchProcess:
        pass
    return pids


def screen_area(use_virtual=False):
    if use_virtual:
        l = win32api.GetSystemMetrics(76)
        t = win32api.GetSystemMetrics(77)
        w = win32api.GetSystemMetrics(78)
        h = win32api.GetSystemMetrics(79)
        return max(1, w * h), (l, t, l + w, t + h)
    else:
        w = win32api.GetSystemMetrics(0)
        h = win32api.GetSystemMetrics(1)
        # La fenêtre peut se créer sur le moniteur principal puis changer d'écran.
        # Garder le plus petit seuil évite de manquer un client lancé en basse résolution.
        target = get_monitor_by_screen_number(screen_to_use())
        if target["width"] * target["height"] < w * h:
            return target["width"] * target["height"], (
                target["left"], target["top"], target["right"], target["bottom"]
            )
        return max(1, w * h), (0, 0, w, h)


def wait_for_windows_with_early_register(
    exe_path,
    title_for_register,
    args=None,
    poll_interval=0.25,
    total_timeout=MAIN_WINDOW_LAUNCH_TIMEOUT_S,
    min_screen_ratio=0.5,
    use_virtual_screen=False,
    early_connexion_image=None,  # <— AJOUT
    early_connexion_confidence=0.3,  # <— AJOUT
    require_connexion_click_before_loading=False,
):
    set_flow_log_context(title_for_register)
    cmd = [exe_path] + (args or [])
    start_ts = time.time()
    exe_dir = os.path.dirname(os.path.abspath(exe_path)) if exe_path else None
    p = subprocess.Popen(
        cmd,
        creationflags=CREATE_NEW_CONSOLE,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
        text=True,
        cwd=exe_dir,
    )
    set_flow_log_context(title_for_register, p.pid)
    flow_log("Processus lancé")
    app_log_info(
        "Launched PID=%s @ %s", p.pid, datetime.fromtimestamp(start_ts).isoformat()
    )
    cache_add_ankabot_process(title_for_register, p.pid)
    # Enregistrer tout de suite le PID launcher pour que le scan périodique
    # ne croie pas que l'instance est morte (pid=0) pendant l'attente fenêtre.
    try:
        post_json_with_retry(
            "/register",
            {
                "title": title_for_register,
                "pid": int(p.pid),
                "hwnd": 0,
                "touch": True,
            },
            timeout=2.0,
            retries=2,
            delay=0.2,
        )
    except Exception:
        try:
            _post_json(
                "/register",
                {
                    "title": title_for_register,
                    "pid": int(p.pid),
                    "hwnd": 0,
                    "touch": True,
                },
            )
        except Exception:
            pass

    scr_area, _ = screen_area(use_virtual_screen)
    threshold = scr_area * float(min_screen_ratio)

    early_registered = False
    clicked_connexion_pids = set()
    first_click_ts = None
    while True:
        now = time.time()
        if now - start_ts > total_timeout:
            flow_log(f"Timeout {int(total_timeout)}s — arrêt du processus de lancement")
            try:
                terminate_process_tree(int(p.pid), timeout=3.0)
            except Exception:
                pass
            try:
                cache_remove_ankabot_pids([int(p.pid)])
            except Exception:
                pass
            raise TimeoutError(
                f"Timeout fenêtre >= {int(min_screen_ratio*100)}% écran."
            )
        candidate_pids = get_recent_child_pids(p.pid, start_ts)

        # === EARLY CLICK sur la fenêtre de connexion (mode AnkaBot) ===
        # En mode require_connexion_click_before_loading, on clique d'abord "Connexion"
        # avant de gérer la petite fenêtre de lancement.
        if require_connexion_click_before_loading and early_connexion_image:
            for cpid in list(candidate_pids):
                if cpid in clicked_connexion_pids:
                    continue
                for h in find_hwnds_for_pid_allow_empty_title(cpid):
                    try:
                        if not win32gui.IsWindowVisible(h):
                            continue
                        area = get_window_area(h)
                        if area <= 0 or area >= threshold:
                            continue
                        place_launch_window(h)
                        ok = click_connexion_button(
                            h,
                            image_path=early_connexion_image,
                            confidence=early_connexion_confidence,
                            timeout=1.2,
                            background=True,
                        )
                        if ok:
                            clicked_connexion_pids.add(cpid)
                            set_flow_log_context(pid=cpid)
                            if first_click_ts is None:
                                first_click_ts = time.time()
                            time.sleep(0.2)
                            break
                    except Exception:
                        pass

        # EARLY REGISTER : enregistrer la petite fenêtre de chargement (pid/hwnd) pour pouvoir
        # la terminer prématurément via "Terminer". Sera écrasé dès que la grande fenêtre
        # est détectée (second /register dans run_snowbot_flow).
        if not early_registered:
            if require_connexion_click_before_loading:
                clicked_any = len(clicked_connexion_pids) > 0
                click_grace_elapsed = (
                    first_click_ts and (time.time() - first_click_ts) > 8.0
                )
                if not clicked_any and not click_grace_elapsed:
                    time.sleep(poll_interval)
                    continue
            for cpid in list(candidate_pids):
                for h in find_hwnds_for_pid(cpid):
                    try:
                        # Renommer la petite fenêtre de lancement (avant la grande) en
                        # "Lancement de <title>" si elle est visible et de taille inférieure
                        # au seuil de la grande fenêtre.
                        try:
                            if win32gui.IsWindowVisible(h):
                                area = get_window_area(h)
                                if area < threshold:
                                    _set_launch_window_title(h, title_for_register)
                        except Exception:
                            # On ignore toute erreur de renommage pour ne rien casser.
                            pass

                        try:
                            post_json_with_retry(
                                "/register",
                                {
                                    "title": title_for_register,
                                    "pid": int(cpid),
                                    "hwnd": int(h),
                                    "touch": True,
                                },
                                timeout=2.0,
                                retries=2,
                                delay=0.25,
                            )
                        except Exception:
                            _post_json(
                                "/register",
                                {
                                    "title": title_for_register,
                                    "pid": int(cpid),
                                    "hwnd": int(h),
                                    "touch": True,
                                },
                            )
                        early_registered = True
                        set_flow_log_context(pid=cpid)
                        flow_log("Fenêtre de lancement détectée")
                        break
                    except Exception:
                        pass
                if early_registered:
                    break

        # time.sleep(1)

        # Main window detection
        for cpid in list(candidate_pids):
            for h in find_hwnds_for_pid(cpid):
                area = get_window_area(h)
                if area >= threshold:
                    set_flow_log_context(pid=cpid)
                    flow_log("Fenêtre principale détectée")
                    place_launch_window(h, restore=True)
                    return h, cpid

        time.sleep(poll_interval)


def _set_launch_window_title(hwnd, title):
    """
    Renomme une petite fenêtre de lancement en "Lancement de <title>".
    Utilisé pendant la phase de démarrage, avant la grande fenêtre principale.
    """
    try:
        if not win32gui.IsWindow(hwnd) or not win32gui.IsWindowVisible(hwnd):
            return
        place_launch_window(hwnd)
        win32gui.SetWindowText(hwnd, f"Lancement de {title}")
        # Demande utilisateur: réduire la fenêtre de chargement juste après renommage.
        try:
            show_min_no_act = getattr(win32con, "SW_SHOWMINNOACTIVE", 7)
            win32gui.ShowWindow(int(hwnd), show_min_no_act)
        except Exception:
            pass
    except Exception as e:
        # On ignore les erreurs pour ne pas casser le lancement, mais on log si possible.
        try:
            app_log_info(
                "SetWindowText launch failed hwnd=%s title=%s err=%s", hwnd, title, e
            )
        except Exception:
            pass


def _log_empty(msg: str):
    """Log pour le flux instance vide (préfixe [EMPTY] pour filtrage)."""
    try:
        print(f"[EMPTY] {msg}")
        app_log_info(f"[EMPTY] {msg}")
    except Exception:
        print(f"[EMPTY] {msg}")


def _set_empty_instance_window_title(main_hwnd, title, log_prefix=None):
    """
    Renomme la fenêtre de l'instance vide en "{title} - <client>" (APP_EXE_NAME) :
    - vérifie que le hwnd est valide,
    - attend un court délai après /register (l'app peut réécrire le titre),
    - plusieurs tentatives espacées pour contrer un éventuel ré-écriture par l'app.
    """
    prefix = f"[{log_prefix}]" if log_prefix else ""
    desired = format_instance_window_title(title, _resolve_instance_exe_path(title))
    if not win32gui.IsWindow(main_hwnd):
        _log_empty(f"{prefix} SetWindowText ignoré: hwnd={main_hwnd} invalide")
        return
    # Délai après /register pour laisser l'app traiter la réponse avant de forcer le titre
    time.sleep(0.35)
    delays = [0, 0.35, 0.8]
    last_err = None
    for attempt, delay in enumerate(delays):
        if delay > 0:
            time.sleep(delay)
        try:
            win32gui.SetWindowText(main_hwnd, desired)
            if not win32gui.IsWindow(main_hwnd):
                break
            current = (win32gui.GetWindowText(main_hwnd) or "").strip()
            if current == desired:
                _log_empty(
                    f"{prefix} SetWindowText OK (tentative {attempt + 1}) titre={desired!r}"
                )
                return
        except Exception as e:
            last_err = e
            _log_empty(f"{prefix} SetWindowText tentative {attempt + 1} erreur: {e}")
    try:
        final = (
            (win32gui.GetWindowText(main_hwnd) or "").strip()
            if win32gui.IsWindow(main_hwnd)
            else "(hwnd invalide)"
        )
        _log_empty(
            f"{prefix} SetWindowText fin: titre actuel={final!r}"
            + (f" (dernière erreur: {last_err})" if last_err else "")
        )
    except Exception:
        _log_empty(f"{prefix} SetWindowText fin (lecture titre impossible)")


def wait_for_large_window_for_process(
    p,
    start_ts,
    total_timeout=MAIN_WINDOW_LAUNCH_TIMEOUT_S,
    min_screen_ratio=0.5,
    poll_interval=0.25,
    log_progress=True,
    small_title=None,
    require_connexion_click_before_loading=False,
    connexion_image=None,
    connexion_confidence=0.3,
):
    """
    Attend l'apparition d'une "grande" fenêtre pour le process p (même critère que run_snowbot_flow).
    Utilisé pour les instances vides : pas d'early register, pas de clic connexion, juste attendre
    la fenêtre principale (>= min_screen_ratio de l'écran) pour la renommer.
    Retourne (main_hwnd, main_pid).
    Lance TimeoutError si pas de grande fenêtre avant total_timeout.
    """
    scr_area, _ = screen_area(use_virtual=False)
    threshold = scr_area * float(min_screen_ratio)
    if log_progress:
        _log_empty(
            f"wait_for_large_window pid={p.pid} scr_area={scr_area:.0f} threshold={threshold:.0f} ({min_screen_ratio*100:.0f}% écran) timeout={total_timeout}s"
        )
    poll_count = 0
    clicked_connexion_pids = set()
    first_click_ts = None
    while True:
        now = time.time()
        if now - start_ts > total_timeout:
            if log_progress:
                _log_empty(f"TIMEOUT après {total_timeout}s (aucune grande fenêtre)")
            raise TimeoutError(
                f"Timeout fenêtre >= {int(min_screen_ratio * 100)}% écran."
            )
        candidate_pids = get_recent_child_pids(p.pid, start_ts)
        if require_connexion_click_before_loading and connexion_image:
            for cpid in list(candidate_pids):
                if cpid in clicked_connexion_pids:
                    continue
                for h in find_hwnds_for_pid_allow_empty_title(cpid):
                    try:
                        if not win32gui.IsWindowVisible(h):
                            continue
                        area = get_window_area(h)
                        if area <= 0 or area >= threshold:
                            continue
                        place_launch_window(h)
                        ok = click_connexion_button(
                            h,
                            image_path=connexion_image,
                            confidence=connexion_confidence,
                            timeout=1.2,
                            background=True,
                        )
                        if ok:
                            clicked_connexion_pids.add(cpid)
                            if first_click_ts is None:
                                first_click_ts = time.time()
                            time.sleep(0.2)
                            break
                    except Exception:
                        pass

        can_manage_loading_window = True
        if require_connexion_click_before_loading:
            clicked_any = len(clicked_connexion_pids) > 0
            grace_elapsed = first_click_ts and (time.time() - first_click_ts) > 8.0
            can_manage_loading_window = bool(clicked_any or grace_elapsed)
            if not can_manage_loading_window:
                poll_count += 1
                time.sleep(poll_interval)
                continue
        if log_progress and (poll_count == 0 or poll_count % 40 == 0):
            _log_empty(
                f"poll #{poll_count} candidate_pids={candidate_pids} elapsed={now - start_ts:.1f}s"
            )
        for cpid in list(candidate_pids):
            hwnds = find_hwnds_for_pid_allow_empty_title(cpid)
            if log_progress and poll_count > 0 and poll_count % 40 == 0 and hwnds:
                _log_empty(f"  cpid={cpid} hwnds={len(hwnds)}")
            for h in hwnds:
                if not win32gui.IsWindowVisible(h):
                    continue
                area = get_window_area(h)
                # Renommage des petites fenêtres de lancement pour les instances vides :
                # toute fenêtre visible avec une aire positive, inférieure au seuil de
                # la "grande" fenêtre, sera appelée "Lancement de <title>".
                if (
                    small_title
                    and can_manage_loading_window
                    and area > 0
                    and area < threshold
                ):
                    try:
                        _set_launch_window_title(h, small_title)
                    except Exception:
                        # On ne casse jamais la boucle de détection à cause du renommage.
                        pass
                if log_progress and poll_count % 40 == 0 and area > 0:
                    try:
                        tit = win32gui.GetWindowText(h) or "(vide)"
                        _log_empty(f"  hwnd={h} area={area} title={tit[:50]!r}")
                    except Exception:
                        _log_empty(f"  hwnd={h} area={area}")
                if area >= threshold:
                    if log_progress:
                        try:
                            tit = win32gui.GetWindowText(h) or "(vide)"
                            _log_empty(
                                f"GRANDE FENÊTRE trouvée hwnd={h} cpid={cpid} area={area} title={tit[:50]!r}"
                            )
                        except Exception:
                            _log_empty(
                                f"GRANDE FENÊTRE trouvée hwnd={h} cpid={cpid} area={area}"
                            )
                    place_launch_window(h, restore=True)
                    return h, cpid
        poll_count += 1
        time.sleep(poll_interval)


def run_snowbot_flow(
    exe_path,
    controller_path,
    title,
    image_dir=None,
    min_screen_ratio=0.5,
    args=None,
):
    if image_dir is None:
        image_dir = RESOURCES
    set_flow_log_context(title)
    acquired = False
    try:
        try:
            main_hwnd, main_pid = wait_for_windows_with_early_register(
                exe_path=exe_path,
                title_for_register=title,
                args=args,
                poll_interval=0.25,
                total_timeout=MAIN_WINDOW_LAUNCH_TIMEOUT_S,
                min_screen_ratio=min_screen_ratio,
                use_virtual_screen=False,
                early_connexion_image=(
                    os.path.join(image_dir, "connexion.png")
                    if APP_VARIANT == "ankabot"
                    else None
                ),
                early_connexion_confidence=0.3,
                require_connexion_click_before_loading=(APP_VARIANT == "ankabot"),
            )
        except Exception as e:
            flow_log(f"Erreur lancement: {e}")
            try:
                post_json_with_retry(
                    "/log",
                    {
                        "title": title,
                        "message": f"Erreur lancement: {e}",
                        "level": "ERROR",
                    },
                    retries=2,
                    delay=0.2,
                )
            except Exception:
                pass
            # Timeout / échec fenêtre : relancer proprement (kill orphelins + relaunch).
            try:
                is_timeout = isinstance(e, TimeoutError) or (
                    "Timeout fenêtre" in str(e)
                )
                if is_timeout:
                    flow_log("Relance automatique après timeout fenêtre")
                    write_app_log(
                        f"[RESET] '{title}': reset auto après timeout fenêtre"
                    )
                    bus.reset_instance.emit(title)
            except Exception:
                pass
            return

        set_flow_log_context(title, main_pid)
        cache_add_ankabot_process(title, main_pid, main_hwnd)

        try:
            try:
                post_json_with_retry(
                    "/register",
                    {
                        "title": title,
                        "pid": int(main_pid) if main_pid else 0,
                        "hwnd": int(main_hwnd),
                        "touch": True,
                    },
                    retries=2,
                    delay=0.2,
                )
            except Exception:
                _post_json(
                    "/register",
                    {
                        "title": title,
                        "pid": int(main_pid) if main_pid else 0,
                        "hwnd": int(main_hwnd),
                        "touch": True,
                    },
                )
        except Exception:
            pass

        flow_log("Attente du verrou souris")
        acquire_mouse_lock(owner=title, ttl=180.0)
        acquired = True
        flow_log("Verrou souris acquis")

        # Le client a pu rétablir sa position pendant l'attente du verrou.
        # AnkaBot reste en arrière-plan, SnowBot demande le premier plan.
        if APP_VARIANT == "ankabot":
            place_launch_window(main_hwnd, restore=True)
        else:
            bring_to_front(main_hwnd)
        time.sleep(0.35)

        # Renommer la fenêtre avec le titre de l'instance (SnowBot / AnkaBot selon appVariant)
        try:
            win32gui.SetWindowText(
                main_hwnd,
                format_instance_window_title(title, _resolve_instance_exe_path(title)),
            )
        except Exception:
            pass  # Ignorer les erreurs de renommage

        ok = False
        _attempts = 3 if APP_VARIANT == "ankabot" else 1
        for _attempt in range(_attempts):
            if APP_VARIANT == "ankabot":
                ok = click_ankabot_open_gestionnaire_toolbar_bg(main_hwnd)
            if not ok:
                ok = background_click_robust_by_relative(
                    main_hwnd, rx=0.072, ry=0.946, dx=+14, dy=0
                )
                if ok:
                    flow_log("Ouverture gestionnaire de comptes")
            if ok:
                break
            time.sleep(0.25)

        # Laisse un petit délai, puis re-scanne la boîte :
        if ok:
            time.sleep(0.35)
            dlg = find_dialog_for_instance(
                main_hwnd, title_substr="Gestionnaire de comptes", timeout=5.0
            )
            if dlg:
                flow_log("Gestionnaire de comptes ouvert")
                targets = [
                    "Charger un compte contrôleur",
                    "Charger un compte controleur",
                    "Charger un compte contrôleu",  # tronqué
                    "Charger un compte",
                    "charger un compte contrôleur",
                ]
                click_child_by_text(dlg, targets, timeout=2.0)
                close_gestionnaire_dialog(dlg)
            else:
                flow_log("Gestionnaire de comptes introuvable")

            time.sleep(0.5)
            # On vise la 1ère ligne visible du panneau gauche (souvent "Contrôleur 1")
            activate_controller_by_index_background_strong(main_hwnd, index=0)

            time.sleep(0.5)

            # 1) Clic async sur l’icône “Charger un script” (ta fonction existante)
            ok_icon = click_script_loader_icon_async(main_hwnd, index_from_left=2)
            if ok_icon:
                flow_log("Clic sur Charger un script")

            time.sleep(0.5)

            open_file_via_dialog_bg(main_hwnd, controller_path)

            time.sleep(0.5)

            ok_icon = click_script_loader_icon_async(main_hwnd, index_from_left=3)
            if ok_icon:
                flow_log("Clic sur Lancer le script")

    finally:
        if acquired:
            release_mouse_lock(owner=title)
        clear_flow_log_context()


def run_snowbot_flow_panic(title: str):
    """Ancien flux PANIC sur instances — désactivé (remplacé par toggle panic.txt)."""
    return

    # Contrôleur PANIC global : si non défini ou inexistant, on stoppe
    global PANIC_CONTROLLER_PATH
    controller_path = PANIC_CONTROLLER_PATH
    if not controller_path or not os.path.exists(controller_path):
        return

    # Récupérer l'état de l'instance + PID/HWND courant
    with _state_lock:
        inst = _instances.get(title)
        if not inst or not inst.pid:
            return
        pid = int(inst.pid)
        main_hwnd = inst.hwnd

    # Si on n'a pas encore de HWND enregistré, on le récupère via le PID
    if not main_hwnd:
        try:
            main_hwnd = get_main_hwnd(pid)
        except Exception:
            main_hwnd = None

        if not main_hwnd:
            return

        # Sauvegarder le HWND trouvé dans l'état global
        with _state_lock:
            inst2 = _instances.get(title)
            if inst2:
                inst2.hwnd = main_hwnd
                _instances[title] = inst2

    # acquired = False
    # try:
    # acquire_mouse_lock(owner=title, ttl=180.0)
    # acquired = True

    # bring_to_front(main_hwnd)
    time.sleep(0.35)

    # ok = background_click_robust_by_relative(
    #     main_hwnd, rx=0.072, ry=0.946, dx=+14, dy=0
    # )

    # if ok:
    time.sleep(0.5)
    ok_sel = activate_controller_by_index_background_strong(main_hwnd, index=0)

    time.sleep(0.5)

    if ok_sel:
        # 1) Clic async sur l’icône “Charger un script”
        click_script_loader_icon_async(main_hwnd, index_from_left=2)
        time.sleep(0.5)

        # 2) Charger le fichier du contrôleur
        open_file_via_dialog_bg(main_hwnd, controller_path)
        time.sleep(0.5)

        # 3) Clic async sur l’icône “LANCER un script”
        click_script_loader_icon_async(main_hwnd, index_from_left=3)
    # finally:
    #     if acquired:
    #         release_mouse_lock(owner=title)


# ======================== Process scan & restore (NEW) ===========================
def _normalize_cmdlist(cmdline):
    """Assure une liste de strings propre à parser."""
    if not cmdline:
        return []
    if isinstance(cmdline, str):
        # tente un split intelligent (garde les quotes)
        try:
            return shlex.split(cmdline)
        except Exception:
            return cmdline.split()
    if isinstance(cmdline, (list, tuple)):
        out = []
        for e in cmdline:
            if isinstance(e, str):
                # si l'élément contient des espaces et des quotes, tenter split local
                if " " in e and ('"' in e or "'" in e):
                    try:
                        out.extend(shlex.split(e))
                    except Exception:
                        out.append(e)
                else:
                    out.append(e)
            else:
                try:
                    out.append(str(e))
                except Exception:
                    pass
        return out
    try:
        return [str(cmdline)]
    except Exception:
        return []


def _parse_arg_from_cmdline(cmdline, name: str):
    """
    Récupère la valeur de --name (ou -name, /name, --name=, /name:) dans cmdline.
    Supporte:
      --title value  --title=value  -title value  /title:value  /title="a b"
    """
    if not cmdline:
        return None
    key_long = f"--{name}"
    key_short = f"-{name}"
    key_slash = f"/{name}"
    cmdlist = _normalize_cmdlist(cmdline)

    for i, token in enumerate(cmdlist):
        t = token.strip()
        tl = t.lower()

        # forms: --name=value  or -name=value or /name=value or /name:value
        if (
            tl.startswith(key_long + "=")
            or tl.startswith(key_short + "=")
            or tl.startswith(key_slash + "=")
            or tl.startswith(key_slash + ":")
        ):
            # split on first '=' or ':'
            if "=" in t:
                return t.split("=", 1)[1].strip().strip('"').strip("'")
            if ":" in t:
                return t.split(":", 1)[1].strip().strip('"').strip("'")

        # form: --name (next token is value)
        if tl == key_long or tl == key_short or tl == key_slash:
            if i + 1 < len(cmdlist):
                return cmdlist[i + 1].strip().strip('"').strip("'")

        # sometimes token like --title:"My Title" or --title:"My Title"
        if (
            tl.startswith(key_long + ":")
            or tl.startswith(key_short + ":")
            or tl.startswith(key_slash + ":")
        ):
            return t.split(":", 1)[1].strip().strip('"').strip("'")

        # token might contain --title:"My Title" glued (without space)
        if key_long in tl and ("=" in t or ":" in t):
            if "=" in t:
                return t.split("=", 1)[1].strip().strip('"').strip("'")
            if ":" in t:
                return t.split(":", 1)[1].strip().strip('"').strip("'")

    return None


def _has_flag_in_cmdline(cmdline, name: str) -> bool:
    """
    Retourne True si un flag (sans valeur) apparaît dans la ligne de commande.
    Ex. --empty, -empty, /empty pour name="empty".
    """
    if not cmdline:
        return False
    key_long = f"--{name}"
    key_short = f"-{name}"
    key_slash = f"/{name}"
    cmdlist = _normalize_cmdlist(cmdline)
    for token in cmdlist:
        t = token.strip().lower()
        if t == key_long or t == key_short or t == key_slash:
            return True
    return False


def _all_subprocess_cmdlines(root_pid):
    """Collecte cmdlines de root + tous les enfants récursifs (liste de (pid, cmdline))."""
    out = []
    try:
        root = psutil.Process(root_pid)
        try:
            out.append((root.pid, root.cmdline() or []))
        except Exception:
            # fallback: parfois cmdline non lisible pour le pid root
            try:
                info = root.as_dict(attrs=["cmdline"])
                out.append((root.pid, info.get("cmdline") or []))
            except Exception:
                out.append((root.pid, []))
        for child in root.children(recursive=True):
            try:
                out.append((child.pid, child.cmdline() or []))
            except Exception:
                try:
                    info = child.as_dict(attrs=["cmdline"])
                    out.append((child.pid, info.get("cmdline") or []))
                except Exception:
                    out.append((child.pid, []))
    except psutil.NoSuchProcess:
        pass
    except Exception:
        pass
    return out


def _debug_print_proc(info: dict):
    pid = info.get("pid")
    name = info.get("name") or ""
    exe = info.get("exe") or ""
    title = info.get("title")
    controller = info.get("controller")
    empty = info.get("empty", False)
    cmdline = info.get("cmdline")
    try:
        cmdstr = " ".join(_normalize_cmdlist(cmdline))
    except Exception:
        cmdstr = str(cmdline)
    print(
        f"[PROC] PID={pid} Name='{name}' Exe='{exe}' Title={title} Controller={controller} empty={empty} Cmdline='{cmdstr}'"
    )


def scan_snowbot_processes_by_cmdline(
    verbose: bool = True, known_titles: Optional[set] = None
) -> Dict[int, dict]:
    """
    Heuristique robuste :
      - match si nom/exe correspond à EXE configuré (préféré)
      - fallback heuristique si EXE n'est pas configuré (dépend de appVariant)
      - récupère cmdlines root + enfants pour parser --title/--controller
    """
    out: Dict[int, dict] = {}
    me_pid = os.getpid()
    me_user = None
    try:
        me_user = psutil.Process().username()
    except Exception:
        me_user = None

    target_basename = _get_configured_client_basename()
    # Snowbot : ne pas considérer SnowMaster.exe comme client (c'est notre GUI)
    if (
        APP_VARIANT == "snowbot"
        and target_basename
        and (
            "snowmaster" in (target_basename or "")
            or target_basename == "snowmaster.exe"
        )
    ):
        target_basename = None

    access_denied_count = 0
    known_titles_norm: Optional[set] = None
    if known_titles is not None:
        known_titles_norm = {str(t).strip().lower() for t in known_titles if t}

    for p in psutil.process_iter(["pid", "name"]):
        try:
            pid = p.info.get("pid")
            if not pid or pid == me_pid:
                continue

            name = (p.info.get("name") or "") or ""
            lname = name.lower() if name else ""

            # Filtre rapide sur le nom de processus (sans lire exe/cmdline)
            matched = False
            if target_basename and lname == target_basename:
                matched = True
            if not matched and lname in (
                "application_v2.0.exe",
                "defaulthandler.exe",
                "applicationhandler.exe",
            ):
                matched = True
            if not matched and not target_basename:
                if APP_VARIANT == "ankabot":
                    if lname == "ankabot.exe" or (
                        "anka" in lname and "launcher" not in lname
                    ):
                        matched = True
                elif lname == "snowbot.exe" or "snowbot" in lname:
                    matched = True

            if not matched:
                continue

            try:
                exe = p.exe() or ""
            except Exception:
                exe = ""
            lexe = exe.lower() if exe else ""
            base = os.path.basename(exe).lower() if exe else ""

            # Ne jamais inclure l'orchestrateur (SnowMaster / AnkaMaster) comme instance client
            if any(tok in lname for tok in MASTER_GUI_NAME_TOKENS) or any(
                tok in lexe for tok in MASTER_GUI_NAME_TOKENS
            ):
                continue
            if base and any(
                base == f"{tok}.exe" for tok in MASTER_GUI_NAME_TOKENS if tok
            ):
                continue

            try:
                proc_user = p.username()
            except Exception:
                proc_user = None
            if me_user and proc_user and proc_user != me_user:
                continue

            # récupère cmdlines du proc et de ses enfants, puis parse pour title/controller
            title = None
            controller = None
            cmd_candidates = []
            try:
                cmd_candidates = _all_subprocess_cmdlines(pid)
            except Exception:
                cmd_candidates = []
            # always also attempt p.cmdline() directly
            try:
                raw = p.cmdline()
                if raw:
                    cmd_candidates.insert(0, (pid, raw))
            except Exception:
                pass

            # parse through collected cmdlines
            is_empty = False
            for cpid, cl in cmd_candidates:
                if not cl:
                    continue
                t = _parse_arg_from_cmdline(cl, "title")
                c = _parse_arg_from_cmdline(cl, "controller")
                if t and not title:
                    title = t
                if c and not controller:
                    controller = c
                if _has_flag_in_cmdline(cl, "empty"):
                    is_empty = True
                # stop early if both found
                if title and controller:
                    break

            if known_titles_norm is not None:
                tnorm = (title or "").strip().lower()
                if not tnorm or tnorm not in known_titles_norm:
                    continue

            # best-effort hwnd
            try:
                hwnd = get_main_hwnd(pid)
            except Exception:
                hwnd = None

            rec = {
                "pid": pid,
                "exe": exe,
                "name": name,
                "cmdline": [
                    cl for (_p, cl) in cmd_candidates
                ],  # list of cmdline lists for debug
                "title": title,
                "controller": controller,
                "empty": is_empty,
                "hwnd": hwnd,
                "username": p.info.get("username"),
            }
            out[pid] = rec

        except psutil.AccessDenied:
            access_denied_count += 1
            continue
        except psutil.NoSuchProcess:
            continue
        except Exception:
            continue

    if access_denied_count:
        print(
            f"[WARN] {access_denied_count} processus ignorés (AccessDenied). Lance en admin si besoin."
        )

    if verbose:
        if not out:
            print("[scan] Aucun processus candidat trouvé par les heuristiques.")
        else:
            print(f"[scan] {len(out)} processus candidats (debug list):")
            for info in out.values():
                _debug_print_proc(info)

    return out


def find_processes_by_title(title: str) -> List[dict]:
    """Retourne les process AnkaBot pour un --title via le cache (pas de process_iter)."""
    if not title:
        return []
    title_norm = title.strip().lower()
    if not title_norm:
        return []
    matches = get_cached_processes_by_title(title)
    seen = set()
    for info in matches:
        try:
            seen.add(int(info.get("pid") or 0))
        except Exception:
            pass
    with _state_lock:
        inst = _instances.get(title)
    if inst and inst.pid and is_pid_alive(inst.pid):
        try:
            pid = int(inst.pid)
        except Exception:
            pid = 0
        if pid and pid not in seen:
            matches.append(
                {
                    "pid": pid,
                    "hwnd": inst.hwnd,
                    "title": title,
                    "controller": getattr(inst, "controller_path", None),
                }
            )
    return matches


def terminate_process_tree(pid: int, timeout: float = 5.0):
    """Tente de terminer un processus et tous ses enfants."""
    try:
        proc = psutil.Process(int(pid))
    except (
        psutil.NoSuchProcess,
        psutil.AccessDenied,
        psutil.ZombieProcess,
        ValueError,
    ):
        return

    try:
        children = proc.children(recursive=True)
    except Exception:
        children = []

    for child in children:
        try:
            child.terminate()
        except Exception:
            pass

    try:
        proc.terminate()
    except Exception:
        pass

    procs = children + [proc]
    try:
        gone, alive = psutil.wait_procs(procs, timeout=timeout)
    except Exception:
        alive = []
    for p in alive:
        try:
            p.kill()
        except Exception:
            pass


# ===================== NETTOYAGE ORPHELINS (bouton uniquement) ======================
_ORPHAN_CT_TOL = 1.0  # tolérance create_time (PID recyclé)
STALE_CHROME_AGE_S = 180.0  # Chrome liés aux instances ouverts > 3 min
_APPLICATION_V2_NAMES = frozenset(
    {"application_v2.0.exe", "application_v2.exe"}
)
_CHROME_NAMES = frozenset({"chrome.exe"})


def _orphan_norm_basename(path_or_name: Optional[str]) -> str:
    s = (path_or_name or "").strip()
    if not s:
        return ""
    try:
        return os.path.basename(s).lower()
    except Exception:
        return s.lower()


def _orphan_proc_info(proc: psutil.Process) -> Optional[dict]:
    """Snapshot pid / create_time / exe / parent — identité anti-recyclage PID."""
    try:
        with proc.oneshot():
            pid = int(proc.pid)
            try:
                ct = float(proc.create_time())
            except Exception:
                ct = 0.0
            try:
                name = (proc.name() or "").strip()
            except Exception:
                name = ""
            try:
                exe = (proc.exe() or "").strip()
            except Exception:
                exe = ""
            try:
                ppid = int(proc.ppid() or 0)
            except Exception:
                ppid = 0
        return {
            "pid": pid,
            "create_time": ct,
            "name": name,
            "exe": exe,
            "ppid": ppid,
            "basename": _orphan_norm_basename(exe) or _orphan_norm_basename(name),
        }
    except (psutil.NoSuchProcess, psutil.AccessDenied, psutil.ZombieProcess):
        return None
    except Exception:
        return None


def _orphan_truly_alive(pid: int, create_time: float = 0.0) -> bool:
    """
    Vérifie qu'un PID est réellement vivant (pas un fantôme / déjà terminé).
    Combine Win32 GetExitCodeProcess + psutil — aligne le scan sur ce que voit taskkill.
    """
    if not pid:
        return False
    STILL_ACTIVE = 259
    try:
        PROCESS_QUERY_LIMITED_INFORMATION = 0x1000
        handle = ctypes.windll.kernel32.OpenProcess(
            PROCESS_QUERY_LIMITED_INFORMATION, False, int(pid)
        )
        if handle:
            try:
                code = wintypes.DWORD()
                ok = ctypes.windll.kernel32.GetExitCodeProcess(
                    handle, ctypes.byref(code)
                )
                if ok and int(code.value) != STILL_ACTIVE:
                    return False
            finally:
                ctypes.windll.kernel32.CloseHandle(handle)
        else:
            err = int(ctypes.GetLastError() or 0)
            # 87 ERROR_INVALID_PARAMETER / 6 ERROR_INVALID_HANDLE → process absent
            if err in (6, 87):
                return False
            # 5 ACCESS_DENIED → existe probablement, on continue avec psutil
    except Exception:
        pass

    try:
        p = psutil.Process(int(pid))
        if not p.is_running():
            return False
        try:
            st = p.status()
            if st in (
                getattr(psutil, "STATUS_ZOMBIE", "zombie"),
                getattr(psutil, "STATUS_DEAD", "dead"),
            ):
                return False
        except Exception:
            pass
        if create_time and create_time > 0:
            try:
                if abs(float(p.create_time()) - float(create_time)) > _ORPHAN_CT_TOL:
                    return False
            except (psutil.NoSuchProcess, psutil.ZombieProcess):
                return False
            except Exception:
                pass
        return True
    except (psutil.NoSuchProcess, psutil.ZombieProcess):
        return False
    except psutil.AccessDenied:
        # Process présent mais non interrogeable → considéré vivant
        return True
    except Exception:
        return False


def _orphan_same_identity(pid: int, create_time: float) -> bool:
    if not pid:
        return False
    if create_time and create_time > 0:
        return _orphan_truly_alive(pid, create_time)
    return _orphan_truly_alive(pid, 0.0)


def _orphan_taskkill_force(pid: int) -> Tuple[bool, str]:
    """taskkill /F /T — retourne (ok_ou_deja_mort, message)."""
    try:
        flags = 0
        if hasattr(subprocess, "CREATE_NO_WINDOW"):
            flags = subprocess.CREATE_NO_WINDOW
        result = subprocess.run(
            ["taskkill", "/F", "/PID", str(int(pid)), "/T"],
            capture_output=True,
            text=True,
            creationflags=flags,
        )
        out = ((result.stdout or "") + "\n" + (result.stderr or "")).strip()
        low = out.lower()
        # Déjà mort / introuvable = succès pour le nettoyage de liste
        if result.returncode == 0:
            return True, out or "ok"
        if (
            "introuvable" in low
            or "not found" in low
            or "aucune instance" in low
            or "no running instance" in low
            or "does not exist" in low
        ):
            return True, out or "déjà terminé"
        return False, out or f"code {result.returncode}"
    except Exception as e:
        return False, str(e)


def _orphan_client_basenames() -> set:
    names = set()
    base = _get_configured_client_basename()
    if base:
        names.add(base)
    for n in (APP_EXE_NAME, "AnkaBot", "SnowBot"):
        s = str(n or "").strip().lower()
        if not s:
            continue
        names.add(s if s.endswith(".exe") else f"{s}.exe")
    names.update({"ankabot.exe", "snowbot.exe"})
    return {n for n in names if n}


def _orphan_is_client(info: dict, client_names: set) -> bool:
    b = (info.get("basename") or "").lower()
    n = _orphan_norm_basename(info.get("name"))
    return b in client_names or n in client_names


def _orphan_is_app_v2(info: dict) -> bool:
    b = (info.get("basename") or "").lower()
    n = _orphan_norm_basename(info.get("name"))
    return b in _APPLICATION_V2_NAMES or n in _APPLICATION_V2_NAMES


def _orphan_is_chrome(info: dict) -> bool:
    b = (info.get("basename") or "").lower()
    n = _orphan_norm_basename(info.get("name"))
    return b in _CHROME_NAMES or n in _CHROME_NAMES


def _orphan_collect_live_clients() -> List[dict]:
    """Clients AnkaBot/SnowBot réellement actifs (pas seulement l'UI SnowMaster)."""
    client_names = _orphan_client_basenames()
    out: List[dict] = []
    me = os.getpid()
    for p in psutil.process_iter(["pid", "name"]):
        try:
            pid = p.info.get("pid")
            if not pid or pid == me:
                continue
            name = (p.info.get("name") or "").lower()
            if name not in client_names and _orphan_norm_basename(name) not in client_names:
                # filtre rapide : évite d'ouvrir chaque processus
                if "anka" not in name and "snowbot" not in name:
                    continue
            info = _orphan_proc_info(p)
            if not info:
                continue
            # Ne jamais prendre le master GUI pour un client
            bn = info["basename"]
            if any(tok in bn for tok in MASTER_GUI_NAME_TOKENS):
                continue
            if not _orphan_is_client(info, client_names):
                continue
            out.append(info)
        except Exception:
            continue
    return out


def _orphan_registry_clients() -> List[dict]:
    """PIDs du registre SnowMaster encore vivants, avec create_time."""
    snap: List[Tuple[str, int]] = []
    with _state_lock:
        for title, inst in _instances.items():
            try:
                pid = int(getattr(inst, "pid", 0) or 0)
            except Exception:
                pid = 0
            if pid:
                snap.append((title, pid))
    out: List[dict] = []
    client_names = _orphan_client_basenames()
    for title, pid in snap:
        try:
            info = _orphan_proc_info(psutil.Process(pid))
        except Exception:
            info = None
        if not info:
            continue
        info = dict(info)
        info["title"] = title
        info["from_registry"] = True
        if _orphan_is_client(info, client_names) or info.get("basename"):
            out.append(info)
    return out


def _orphan_build_pid_title_map(protected_roots: List[dict]) -> Dict[int, str]:
    """Mappe PID client (+ descendants) → titre d'instance SnowMaster."""
    pid_to_title: Dict[int, str] = {}
    # Registre UI
    with _state_lock:
        for title, inst in _instances.items():
            t = str(title or "").strip()
            if not t:
                continue
            try:
                pid = int(getattr(inst, "pid", 0) or 0)
            except Exception:
                pid = 0
            if pid:
                pid_to_title[pid] = t
    # Racines déjà enrichies (title)
    for root in protected_roots or []:
        t = str(root.get("title") or "").strip()
        pid = int(root.get("pid") or 0)
        if t and pid:
            pid_to_title[pid] = t
    # Cache process par titre
    try:
        with _ankabot_procs_cache_lock:
            cache_snap = {
                str(t): list(lst)
                for t, lst in (_ankabot_procs_by_title or {}).items()
                if t
            }
        for title, lst in cache_snap.items():
            t = str(title or "").strip()
            if not t:
                continue
            for info in lst:
                try:
                    pid = int(info.get("pid") or 0)
                except Exception:
                    pid = 0
                if pid:
                    pid_to_title.setdefault(pid, t)
    except Exception:
        pass
    # Propage le titre aux descendants vivants de chaque racine titrée
    for root_pid, title in list(pid_to_title.items()):
        for child_pid in _orphan_tree_pids(root_pid):
            pid_to_title.setdefault(int(child_pid), title)
    return pid_to_title


def _orphan_title_for_info(
    info: dict,
    pid_to_title: Dict[int, str],
    by_pid: Dict[int, dict],
    client_names: set,
) -> str:
    """Résout le titre d'instance pour un process (PID direct, owner, ou parenté)."""
    if not info:
        return ""
    pid = int(info.get("pid") or 0)
    if pid and pid in pid_to_title:
        return pid_to_title[pid]
    # Owner client dans la chaîne
    owner = _orphan_walk_owner_client(info, by_pid, client_names)
    if owner:
        opid = int(owner.get("pid") or 0)
        if opid and opid in pid_to_title:
            return pid_to_title[opid]
        t = str(owner.get("title") or "").strip()
        if t:
            return t
    # Remonte les parents déjà mappés
    cur = info
    for _ in range(8):
        ppid = int(cur.get("ppid") or 0)
        if not ppid:
            break
        if ppid in pid_to_title:
            return pid_to_title[ppid]
        parent = by_pid.get(ppid)
        if parent is None:
            try:
                parent = _orphan_proc_info(psutil.Process(ppid))
            except Exception:
                parent = None
            if parent:
                by_pid[ppid] = parent
        if not parent:
            break
        cur = parent
    return ""


def _orphan_protected_reason(title: str) -> str:
    t = (title or "").strip()
    if t:
        return f"instance « {t} » (protégé)"
    return "instance active (protégé)"


def _orphan_tree_pids(root_pid: int) -> set:
    pids = {int(root_pid)}
    try:
        root = psutil.Process(int(root_pid))
        for ch in root.children(recursive=True):
            try:
                pids.add(int(ch.pid))
            except Exception:
                pass
    except Exception:
        pass
    return pids


def _orphan_walk_owner_client(
    info: dict, by_pid: Dict[int, dict], client_names: set, max_depth: int = 8
) -> Optional[dict]:
    """Remonte la parenté ; valide create_time pour détecter un PID recyclé."""
    cur = info
    for _ in range(max_depth):
        ppid = int(cur.get("ppid") or 0)
        if not ppid or ppid == cur.get("pid"):
            return None
        parent = by_pid.get(ppid)
        if parent is None:
            try:
                parent = _orphan_proc_info(psutil.Process(ppid))
            except Exception:
                parent = None
            if parent:
                by_pid[ppid] = parent
        if not parent:
            return None
        # Parent démarré après l'enfant → PID parent recyclé, chaîne invalide
        ct_c = float(cur.get("create_time") or 0)
        ct_p = float(parent.get("create_time") or 0)
        if ct_c > 0 and ct_p > 0 and ct_p > ct_c + _ORPHAN_CT_TOL:
            return None
        if _orphan_is_client(parent, client_names):
            return parent
        cur = parent
    return None


def _orphan_kill_tree_verified(root_info: dict, timeout: float = 4.0) -> Tuple[List[dict], List[dict]]:
    """
    Tue root + descendants (taskkill /F /T en priorité).
    Retourne (killed, failed).
    """
    killed: List[dict] = []
    failed: List[dict] = []
    pid = int(root_info.get("pid") or 0)
    ct = float(root_info.get("create_time") or 0)
    if not pid:
        return killed, failed
    if not _orphan_truly_alive(pid, ct):
        killed.append({**root_info, "reason": "déjà terminé"})
        return killed, failed

    targets: List[dict] = [dict(root_info)]
    try:
        proc = psutil.Process(pid)
        for ch in proc.children(recursive=True):
            ci = _orphan_proc_info(ch)
            if ci and _orphan_truly_alive(ci["pid"], ci.get("create_time") or 0):
                targets.append(ci)
    except Exception:
        pass

    ok, msg = _orphan_taskkill_force(pid)
    if not ok:
        try:
            terminate_process_tree(pid, timeout=timeout)
            ok = True
            msg = "psutil terminate_process_tree"
        except Exception as e:
            msg = f"{msg} | psutil: {e}"

    time.sleep(0.15)
    for t in targets:
        tpid = int(t.get("pid") or 0)
        tct = float(t.get("create_time") or 0)
        if _orphan_truly_alive(tpid, tct):
            ok2, msg2 = _orphan_taskkill_force(tpid)
            time.sleep(0.05)
            if _orphan_truly_alive(tpid, tct):
                failed.append(
                    {**t, "reason": f"n'a pas pu être terminé ({msg2 or msg})"}
                )
            else:
                killed.append({**t, "reason": t.get("reason") or "terminé"})
        else:
            killed.append({**t, "reason": t.get("reason") or "terminé"})
    return killed, failed


def _orphan_prune_dead_items(items: List[dict]) -> List[dict]:
    out = []
    for it in items or []:
        try:
            pid = int(it.get("pid") or 0)
        except Exception:
            continue
        ct = float(it.get("create_time") or 0)
        if _orphan_truly_alive(pid, ct):
            out.append(it)
    return out


def cleanup_orphan_processes() -> dict:
    """
    Nettoyage ponctuel (appelé UNIQUEMENT par le bouton) :
      1) Application_v2.0.exe sans client AnkaBot/SnowBot propriétaire encore actif
         → terminer le processus et ses descendants.
      2) Chrome dont le lanceur Application_v2 a disparu : ne supprimer que si
         l'appartenance au client est confirmée via la parenté observée au moment
         du scan (sinon signaler sans tuer). Aucun suivi permanent en arrière-plan.
    Ne tue jamais chrome/node/python « en masse » par nom.
    """
    report = {
        "killed": [],
        "ignored": [],
        "ambiguous": [],
        "failed": [],
        "stale_chrome": [],
        "protected_clients": 0,
        "scanned_app_v2": 0,
        "scanned_chrome": 0,
    }

    client_names = _orphan_client_basenames()
    by_pid: Dict[int, dict] = {}

    # --- Clients protégés : registre SnowMaster + processus clients réellement actifs ---
    protected_roots: List[dict] = []
    seen_root = set()
    for info in _orphan_registry_clients() + _orphan_collect_live_clients():
        key = (info["pid"], round(float(info.get("create_time") or 0), 3))
        if key in seen_root:
            continue
        seen_root.add(key)
        protected_roots.append(info)
        by_pid[info["pid"]] = info

    protected_pids: set = set()
    for root in protected_roots:
        protected_pids |= _orphan_tree_pids(root["pid"])
    report["protected_clients"] = len(protected_roots)
    pid_to_title = _orphan_build_pid_title_map(protected_roots)

    # --- Snapshot Application_v2 + chrome (filtre nom, pas de kill global) ---
    app_v2_list: List[dict] = []
    chrome_list: List[dict] = []
    me = os.getpid()
    for p in psutil.process_iter(["pid", "name"]):
        try:
            pid = p.info.get("pid")
            if not pid or pid == me:
                continue
            lname = (p.info.get("name") or "").lower()
            if lname not in _APPLICATION_V2_NAMES and lname not in _CHROME_NAMES:
                continue
            info = _orphan_proc_info(p)
            if not info:
                continue
            if not _orphan_truly_alive(info["pid"], info.get("create_time") or 0):
                continue
            by_pid[info["pid"]] = info
            if _orphan_is_app_v2(info):
                app_v2_list.append(info)
            elif _orphan_is_chrome(info):
                chrome_list.append(info)
        except Exception:
            continue

    report["scanned_app_v2"] = len(app_v2_list)
    report["scanned_chrome"] = len(chrome_list)

    # Mapping App_v2 vivants → owner client (pour confirmer chrome enfants)
    app_v2_owned: Dict[int, dict] = {}  # app_v2 pid -> owner client info
    orphan_app_v2: List[dict] = []

    for app in app_v2_list:
        pid = app["pid"]
        if pid in protected_pids:
            owner = _orphan_walk_owner_client(app, by_pid, client_names)
            if owner:
                app_v2_owned[pid] = owner
            title = _orphan_title_for_info(app, pid_to_title, by_pid, client_names)
            report["ignored"].append(
                {
                    **app,
                    "instance_title": title,
                    "reason": _orphan_protected_reason(title),
                }
            )
            continue
        owner = _orphan_walk_owner_client(app, by_pid, client_names)
        if owner and owner["pid"] in protected_pids:
            app_v2_owned[pid] = owner
            protected_pids |= _orphan_tree_pids(pid)
            title = _orphan_title_for_info(app, pid_to_title, by_pid, client_names)
            if not title and owner.get("title"):
                title = str(owner.get("title") or "")
            report["ignored"].append(
                {
                    **app,
                    "instance_title": title,
                    "reason": _orphan_protected_reason(title),
                }
            )
            continue
        if owner and _orphan_same_identity(owner["pid"], owner.get("create_time") or 0):
            # Client vivant hors registre mais détecté par parenté
            app_v2_owned[pid] = owner
            protected_pids |= _orphan_tree_pids(owner["pid"])
            protected_pids |= _orphan_tree_pids(pid)
            title = _orphan_title_for_info(app, pid_to_title, by_pid, client_names)
            if not title and owner.get("title"):
                title = str(owner.get("title") or "")
            report["ignored"].append(
                {
                    **app,
                    "instance_title": title,
                    "reason": _orphan_protected_reason(title),
                }
            )
            continue
        orphan_app_v2.append(app)

    # 1) Tuer les Application_v2 orphelins (+ descendants, dont Chrome encore rattachés)
    killed_pids = set()
    for app in orphan_app_v2:
        k, f = _orphan_kill_tree_verified(app)
        for item in k:
            item["reason"] = (
                f"Application_v2 orphelin (pas de {APP_EXE_NAME} propriétaire actif)"
            )
            report["killed"].append(item)
            killed_pids.add(item["pid"])
            protected_pids.discard(item["pid"])
        for item in f:
            report["failed"].append(item)

    # 2) Chrome dont le parent Application_v2 a disparu
    #    Confirmation uniquement via parenté / identité observée à cet instant
    #    (pas de registre permanent en arrière-plan).
    for ch in chrome_list:
        if ch["pid"] in killed_pids:
            continue
        if ch["pid"] in protected_pids:
            title = _orphan_title_for_info(ch, pid_to_title, by_pid, client_names)
            report["ignored"].append(
                {
                    **ch,
                    "instance_title": title,
                    "reason": _orphan_protected_reason(title),
                }
            )
            continue
        # Enfant d'un App_v2 encore vivant ?
        parent = by_pid.get(int(ch.get("ppid") or 0))
        if parent is None and ch.get("ppid"):
            try:
                parent = _orphan_proc_info(psutil.Process(int(ch["ppid"])))
                if parent:
                    by_pid[parent["pid"]] = parent
            except Exception:
                parent = None

        if parent and _orphan_is_app_v2(parent):
            # Parent App_v2 vivant : soit déjà traité (tué), soit protégé
            if parent["pid"] in killed_pids:
                continue  # déjà tué avec l'arbre
            if parent["pid"] in app_v2_owned or parent["pid"] in protected_pids:
                title = _orphan_title_for_info(ch, pid_to_title, by_pid, client_names)
                if not title:
                    title = _orphan_title_for_info(
                        parent, pid_to_title, by_pid, client_names
                    )
                report["ignored"].append(
                    {
                        **ch,
                        "instance_title": title,
                        "reason": _orphan_protected_reason(title),
                    }
                )
                continue
            # Parent App_v2 vivant mais orphelin non encore dans killed ? normalement déjà tué
            report["ignored"].append(
                {
                    **ch,
                    "reason": f"toujours sous Application_v2 PID {parent['pid']}",
                }
            )
            continue

        if parent and _orphan_is_chrome(parent):
            # Sous-processus Chrome : géré avec le chrome principal s'il est orphelin
            report["ignored"].append(
                {**ch, "reason": "sous-processus Chrome (géré avec le navigateur parent)"}
            )
            continue

        if parent and _orphan_is_client(parent, client_names):
            title = _orphan_title_for_info(ch, pid_to_title, by_pid, client_names)
            if not title:
                title = _orphan_title_for_info(
                    parent, pid_to_title, by_pid, client_names
                )
            report["ignored"].append(
                {
                    **ch,
                    "instance_title": title,
                    "reason": _orphan_protected_reason(title),
                }
            )
            continue

        # Parent disparu ou recyclé : sans suivi préalable, appartenance Ambiguë
        # Tentative de confirmation : ancêtre client encore visible dans la chaîne
        owner = _orphan_walk_owner_client(ch, by_pid, client_names)
        if owner and _orphan_same_identity(owner["pid"], owner.get("create_time") or 0):
            title = _orphan_title_for_info(ch, pid_to_title, by_pid, client_names)
            if not title and owner.get("title"):
                title = str(owner.get("title") or "")
            report["ignored"].append(
                {
                    **ch,
                    "instance_title": title,
                    "reason": _orphan_protected_reason(title),
                }
            )
            continue

        # Confirmation forte impossible sans historique de lancement → signaler seulement
        report["ambiguous"].append(
            {
                **ch,
                "reason": (
                    "lanceur Application_v2 absent / parenté rompue — "
                    "appartenance AnkaBot non confirmable sans suivi préalable ; non supprimé"
                ),
            }
        )

    # Chrome > 3 min encore sous instances actives (candidats pour le bouton dédié)
    report["stale_chrome"] = _orphan_find_stale_chrome(
        chrome_list,
        by_pid,
        protected_pids,
        client_names,
        STALE_CHROME_AGE_S,
        pid_to_title=pid_to_title,
    )

    # Purge des fantômes (déjà morts pour Windows / taskkill)
    report["ignored"] = _orphan_prune_dead_items(report["ignored"])
    report["ambiguous"] = _orphan_prune_dead_items(report["ambiguous"])
    report["stale_chrome"] = _orphan_prune_dead_items(report["stale_chrome"])
    report["failed"] = _orphan_prune_dead_items(report["failed"])
    report["scanned_chrome"] = len(
        [c for c in chrome_list if _orphan_truly_alive(c["pid"], c.get("create_time") or 0)]
    )

    return report


def cleanup_all_related_chrome_processes() -> dict:
    """
    Tue TOUS les Chrome liés aux instances (y compris protégés) + ambiguës.
    Ne touche pas AnkaBot / Application_v2. Utilise taskkill /F /T.
    """
    report = {
        "killed": [],
        "failed": [],
        "skipped": [],
        "candidates": [],
    }
    snap = cleanup_orphan_processes()
    client_names = _orphan_client_basenames()

    candidates: List[dict] = []
    seen = set()

    def _add(it: dict):
        try:
            pid = int(it.get("pid") or 0)
        except Exception:
            return
        if not pid or pid in seen:
            return
        if not _orphan_is_chrome(it):
            return
        if not _orphan_truly_alive(pid, float(it.get("create_time") or 0)):
            return
        seen.add(pid)
        candidates.append(it)

    for it in snap.get("stale_chrome") or []:
        _add(it)
    for it in snap.get("ambiguous") or []:
        _add(it)
    for it in snap.get("ignored") or []:
        if _orphan_is_chrome(it):
            _add(it)

    # Reliste aussi tout chrome encore sous arbres clients / App_v2
    protected_roots = _orphan_registry_clients() + _orphan_collect_live_clients()
    protected_pids: set = set()
    for root in protected_roots:
        protected_pids |= _orphan_tree_pids(root["pid"])
    me = os.getpid()
    by_pid: Dict[int, dict] = {}
    for p in psutil.process_iter(["pid", "name"]):
        try:
            pid = p.info.get("pid")
            if not pid or pid == me:
                continue
            if (p.info.get("name") or "").lower() not in _CHROME_NAMES:
                continue
            info = _orphan_proc_info(p)
            if not info or not _orphan_truly_alive(info["pid"], info.get("create_time") or 0):
                continue
            by_pid[info["pid"]] = info
            if info["pid"] in protected_pids:
                _add(info)
                continue
            owner = _orphan_walk_owner_client(info, by_pid, client_names)
            if owner:
                _add(info)
                continue
            parent = by_pid.get(int(info.get("ppid") or 0))
            if parent is None and info.get("ppid"):
                try:
                    parent = _orphan_proc_info(psutil.Process(int(info["ppid"])))
                except Exception:
                    parent = None
            if parent and (
                _orphan_is_app_v2(parent) or _orphan_is_client(parent, client_names)
            ):
                _add(info)
        except Exception:
            continue

    report["candidates"] = list(candidates)
    killed_pids = set()
    for ch in candidates:
        if ch["pid"] in killed_pids:
            continue
        if _orphan_is_client(ch, client_names) or _orphan_is_app_v2(ch):
            report["skipped"].append({**ch, "reason": "pas un Chrome"})
            continue
        k, f = _orphan_kill_tree_verified(ch)
        for item in k:
            if _orphan_is_chrome(item) or item["pid"] == ch["pid"]:
                item["reason"] = "Clean tous Chrome (instances + ambiguës)"
                report["killed"].append(item)
            killed_pids.add(item["pid"])
        for item in f:
            report["failed"].append(item)

    return report


def _format_all_chrome_cleanup_report(report: dict) -> str:
    def _lines(items: List[dict], limit: int = 200) -> str:
        if not items:
            return "  (aucun)"
        rows = []
        for it in items[:limit]:
            name = it.get("name") or it.get("basename") or "?"
            pid = it.get("pid", "?")
            reason = it.get("reason") or ""
            rows.append(f"  • {name} PID {pid}" + (f" — {reason}" if reason else ""))
        if len(items) > limit:
            rows.append(f"  … et {len(items) - limit} autre(s)")
        return "\n".join(rows)

    return (
        f"Candidats : {len(report.get('candidates') or [])}\n"
        f"Terminés ({len(report.get('killed') or [])}) :\n{_lines(report.get('killed') or [])}\n\n"
        f"Échecs ({len(report.get('failed') or [])}) :\n{_lines(report.get('failed') or [])}\n\n"
        f"Ignorés ({len(report.get('skipped') or [])}) :\n{_lines(report.get('skipped') or [])}"
    )


def _orphan_chrome_age_s(info: dict, now: Optional[float] = None) -> float:
    now = time.time() if now is None else now
    ct = float(info.get("create_time") or 0)
    if ct <= 0:
        return 0.0
    return max(0.0, now - ct)


def _orphan_find_stale_chrome(
    chrome_list: List[dict],
    by_pid: Dict[int, dict],
    protected_pids: set,
    client_names: set,
    min_age_s: float,
    pid_to_title: Optional[Dict[int, str]] = None,
) -> List[dict]:
    """
    Navigateurs Chrome (racine = parent non-chrome) liés aux instances,
    ouverts depuis plus de min_age_s — même sous un client encore actif.
    """
    now = time.time()
    pid_to_title = pid_to_title or {}
    stale: List[dict] = []
    for ch in chrome_list:
        pid = int(ch.get("pid") or 0)
        if not pid:
            continue
        # Doit appartenir à un arbre client / App_v2 protégé, ou avoir un owner client
        under_protected = pid in protected_pids
        owner = _orphan_walk_owner_client(ch, by_pid, client_names)
        owner_alive = bool(
            owner and _orphan_same_identity(owner["pid"], owner.get("create_time") or 0)
        )
        parent = by_pid.get(int(ch.get("ppid") or 0))
        if parent is None and ch.get("ppid"):
            try:
                parent = _orphan_proc_info(psutil.Process(int(ch["ppid"])))
                if parent:
                    by_pid[parent["pid"]] = parent
            except Exception:
                parent = None
        parent_is_app_v2 = bool(parent and _orphan_is_app_v2(parent))
        parent_is_client = bool(parent and _orphan_is_client(parent, client_names))
        parent_is_chrome = bool(parent and _orphan_is_chrome(parent))

        # Uniquement les racines de navigateur (pas chaque renderer)
        if parent_is_chrome:
            continue
        if not (under_protected or owner_alive or parent_is_app_v2 or parent_is_client):
            continue

        age = _orphan_chrome_age_s(ch, now)
        if age < float(min_age_s):
            continue
        title = _orphan_title_for_info(ch, pid_to_title, by_pid, client_names)
        if not title and owner and owner.get("title"):
            title = str(owner.get("title") or "")
        item = dict(ch)
        item["age_s"] = age
        item["instance_title"] = title
        if title:
            item["reason"] = (
                f"instance « {title} » — ouvert depuis {int(age)}s (≥ {int(min_age_s)}s)"
            )
        else:
            item["reason"] = f"Chrome ouvert depuis {int(age)}s (≥ {int(min_age_s)}s)"
        stale.append(item)
    stale.sort(key=lambda x: float(x.get("age_s") or 0), reverse=True)
    return stale


def cleanup_stale_chrome_processes(min_age_s: float = STALE_CHROME_AGE_S) -> dict:
    """
    À la demande uniquement : termine les Chrome liés aux instances
    ouverts depuis plus de min_age_s, même si l'instance est encore vivante.
    Ne touche ni AnkaBot/SnowBot ni Application_v2.
    """
    report = {
        "killed": [],
        "failed": [],
        "ignored": [],
        "candidates": [],
        "remaining_stale": [],
    }
    client_names = _orphan_client_basenames()
    by_pid: Dict[int, dict] = {}

    protected_roots: List[dict] = []
    seen_root = set()
    for info in _orphan_registry_clients() + _orphan_collect_live_clients():
        key = (info["pid"], round(float(info.get("create_time") or 0), 3))
        if key in seen_root:
            continue
        seen_root.add(key)
        protected_roots.append(info)
        by_pid[info["pid"]] = info

    protected_pids: set = set()
    for root in protected_roots:
        protected_pids |= _orphan_tree_pids(root["pid"])

    chrome_list: List[dict] = []
    me = os.getpid()
    for p in psutil.process_iter(["pid", "name"]):
        try:
            pid = p.info.get("pid")
            if not pid or pid == me:
                continue
            lname = (p.info.get("name") or "").lower()
            if lname not in _CHROME_NAMES and lname not in _APPLICATION_V2_NAMES:
                continue
            info = _orphan_proc_info(p)
            if not info:
                continue
            by_pid[info["pid"]] = info
            if _orphan_is_chrome(info):
                chrome_list.append(info)
            elif _orphan_is_app_v2(info) and info["pid"] in protected_pids:
                protected_pids |= _orphan_tree_pids(info["pid"])
        except Exception:
            continue

    # Élargit protected_pids avec les App_v2 sous clients
    for pid, info in list(by_pid.items()):
        if _orphan_is_app_v2(info):
            owner = _orphan_walk_owner_client(info, by_pid, client_names)
            if owner and (
                owner["pid"] in protected_pids
                or _orphan_same_identity(owner["pid"], owner.get("create_time") or 0)
            ):
                protected_pids |= _orphan_tree_pids(pid)

    pid_to_title = _orphan_build_pid_title_map(protected_roots)

    candidates = _orphan_find_stale_chrome(
        chrome_list,
        by_pid,
        protected_pids,
        client_names,
        min_age_s,
        pid_to_title=pid_to_title,
    )
    report["candidates"] = list(candidates)

    killed_pids = set()
    for ch in candidates:
        if ch["pid"] in killed_pids:
            continue
        # Ne jamais tuer un client / Application_v2 par erreur
        if _orphan_is_client(ch, client_names) or _orphan_is_app_v2(ch):
            report["ignored"].append({**ch, "reason": "pas un Chrome cible"})
            continue
        k, f = _orphan_kill_tree_verified(ch)
        for item in k:
            # Ne compte comme succès Chrome que les chrome.exe
            if _orphan_is_chrome(item) or item["pid"] == ch["pid"]:
                item["reason"] = ch.get("reason") or f"Chrome > {int(min_age_s)}s"
                report["killed"].append(item)
            killed_pids.add(item["pid"])
        for item in f:
            report["failed"].append(item)

    # Recalcule ce qui reste
    chrome_left: List[dict] = []
    for p in psutil.process_iter(["pid", "name"]):
        try:
            pid = p.info.get("pid")
            if not pid or pid == me:
                continue
            if (p.info.get("name") or "").lower() not in _CHROME_NAMES:
                continue
            info = _orphan_proc_info(p)
            if info:
                chrome_left.append(info)
                by_pid[info["pid"]] = info
        except Exception:
            continue
    report["remaining_stale"] = _orphan_find_stale_chrome(
        chrome_left,
        by_pid,
        protected_pids,
        client_names,
        min_age_s,
        pid_to_title=pid_to_title,
    )
    return report


def _format_orphan_cleanup_report(report: dict) -> str:
    def _lines(items: List[dict], limit: int = 500) -> str:
        if not items:
            return "  (aucun)"
        rows = []
        for it in items[:limit]:
            name = it.get("name") or it.get("basename") or "?"
            pid = it.get("pid", "?")
            reason = it.get("reason") or ""
            age = it.get("age_s")
            age_txt = f" [{int(age)}s]" if age is not None else ""
            rows.append(
                f"  • {name} PID {pid}{age_txt}" + (f" — {reason}" if reason else "")
            )
        if len(items) > limit:
            rows.append(f"  … et {len(items) - limit} autre(s)")
        return "\n".join(rows)

    killed = report.get("killed") or []
    ignored = report.get("ignored") or []
    ambiguous = report.get("ambiguous") or []
    failed = report.get("failed") or []
    stale = report.get("stale_chrome") or []
    return (
        f"Clients protégés : {report.get('protected_clients', 0)}\n"
        f"Application_v2 scannés : {report.get('scanned_app_v2', 0)} | "
        f"Chrome scannés : {report.get('scanned_chrome', 0)}\n\n"
        f"Chrome > 3 min sous instances ({len(stale)}) :\n{_lines(stale)}\n\n"
        f"Ambiguës (non touchées) ({len(ambiguous)}) :\n{_lines(ambiguous)}\n\n"
        f"Ignorés / protégés ({len(ignored)}) :\n{_lines(ignored)}\n\n"
        f"Terminés ({len(killed)}) :\n{_lines(killed)}\n\n"
        f"Échecs ({len(failed)}) :\n{_lines(failed)}"
    )


def _format_stale_chrome_report(report: dict) -> str:
    def _lines(items: List[dict], limit: int = 200) -> str:
        if not items:
            return "  (aucun)"
        rows = []
        for it in items[:limit]:
            name = it.get("name") or it.get("basename") or "?"
            pid = it.get("pid", "?")
            reason = it.get("reason") or ""
            age = it.get("age_s")
            age_txt = f" [{int(age)}s]" if age is not None else ""
            rows.append(
                f"  • {name} PID {pid}{age_txt}" + (f" — {reason}" if reason else "")
            )
        if len(items) > limit:
            rows.append(f"  … et {len(items) - limit} autre(s)")
        return "\n".join(rows)

    killed = report.get("killed") or []
    failed = report.get("failed") or []
    remaining = report.get("remaining_stale") or []
    candidates = report.get("candidates") or []
    return (
        f"Candidats : {len(candidates)}\n"
        f"Terminés ({len(killed)}) :\n{_lines(killed)}\n\n"
        f"Échecs ({len(failed)}) :\n{_lines(failed)}\n\n"
        f"Restants > 3 min ({len(remaining)}) :\n{_lines(remaining)}"
    )


def cleanup_ambiguous_processes(items: List[dict]) -> dict:
    """
    À la demande : termine les entrées « Ambiguës » du dernier scan
    (identité pid + create_time vérifiée). Ne rescanne pas tout le système.
    """
    report = {"killed": [], "failed": [], "skipped": [], "remaining": []}
    client_names = _orphan_client_basenames()
    killed_pids = set()

    for raw in items or []:
        try:
            pid = int(raw.get("pid") or 0)
        except Exception:
            pid = 0
        if not pid or pid in killed_pids:
            continue
        # Sécurité : ne jamais tuer un client / Application_v2 via ce bouton
        if _orphan_is_client(raw, client_names) or _orphan_is_app_v2(raw):
            report["skipped"].append(
                {**raw, "reason": "refusé : client / Application_v2 (pas une ambiguë Chrome)"}
            )
            continue
        # Vérifie que c'est encore le même process (anti PID recyclé)
        ct = float(raw.get("create_time") or 0)
        if not _orphan_truly_alive(pid, ct):
            report["skipped"].append({**raw, "reason": "déjà terminé"})
            continue

        k, f = _orphan_kill_tree_verified(raw)
        for item in k:
            item["reason"] = "ambiguë nettoyée à la demande"
            report["killed"].append(item)
            killed_pids.add(item["pid"])
        for item in f:
            report["failed"].append(item)

    # Recalcule les ambiguës encore vivantes parmi la liste d'origine
    for raw in items or []:
        try:
            pid = int(raw.get("pid") or 0)
        except Exception:
            continue
        if not pid or pid in killed_pids:
            continue
        ct = float(raw.get("create_time") or 0)
        if _orphan_truly_alive(pid, ct):
            report["remaining"].append(raw)

    return report


def _format_ambiguous_cleanup_report(report: dict) -> str:
    def _lines(items: List[dict], limit: int = 200) -> str:
        if not items:
            return "  (aucun)"
        rows = []
        for it in items[:limit]:
            name = it.get("name") or it.get("basename") or "?"
            pid = it.get("pid", "?")
            reason = it.get("reason") or ""
            rows.append(f"  • {name} PID {pid}" + (f" — {reason}" if reason else ""))
        if len(items) > limit:
            rows.append(f"  … et {len(items) - limit} autre(s)")
        return "\n".join(rows)

    killed = report.get("killed") or []
    failed = report.get("failed") or []
    skipped = report.get("skipped") or []
    remaining = report.get("remaining") or []
    return (
        f"Terminés ({len(killed)}) :\n{_lines(killed)}\n\n"
        f"Ignorés ({len(skipped)}) :\n{_lines(skipped)}\n\n"
        f"Échecs ({len(failed)}) :\n{_lines(failed)}\n\n"
        f"Ambiguës restantes ({len(remaining)}) :\n{_lines(remaining)}"
    )


def restore_running_instances_from_cmdline():
    """
    Scanne les processus candidats et restaure les instances détectées.
    - Si le processus paraît être SnowMaster (même exe / même nom) et que ce n'est PAS
      le processus courant, on tente de le terminer (on ne le restaure pas).
    - Les instances restaurées n'ont PAS de last_heartbeat (set to 0.0) et awaiting_first_hb=True,
      ainsi l'UI affichera '-' pour Last Update jusqu'à réception d'un heartbeat réel.
    """
    found = scan_snowbot_processes_by_cmdline()
    if not found:
        print("[restore] Aucun processus cible trouvé.")
        return

    me_pid = os.getpid()
    # Chemin de l'exécutable courant (si disponible)
    try:
        me_exe = psutil.Process(me_pid).exe()
    except Exception:
        me_exe = None
    me_name = None
    try:
        me_name = psutil.Process(me_pid).name().lower()
    except Exception:
        me_name = None

    restored = 0
    killed_old_snow = 0

    with _state_lock:
        for pid, info in list(found.items()):
            try:
                # Ignore current process (sécurité)
                if not pid or pid == me_pid:
                    continue

                name = (info.get("name") or "") or ""
                exe = (info.get("exe") or "") or ""
                lname = name.lower() if name else ""
                lexe = exe.lower() if exe else ""
                # Filtre final : ne restaurer que le vrai client (basé sur la pref `exe` si dispo)
                base_exe = os.path.basename(exe).lower() if exe else ""
                configured_client = _get_configured_client_basename()
                if configured_client:
                    # parfois le champ exe est vide : on retombe sur le "name"
                    if not (
                        base_exe == configured_client or lname == configured_client
                    ):
                        continue
                else:
                    # fallback sécurité (quand `exe` n'est pas configuré)
                    if APP_VARIANT == "ankabot":
                        if not (base_exe == "ankabot.exe" or lname == "ankabot.exe"):
                            continue
                    else:
                        if not (base_exe == "snowbot.exe" or lname == "snowbot.exe"):
                            continue

                # Détection "SnowMaster" heuristique : même exe que le GUI courant
                is_snowmaster_like = False
                try:
                    if (
                        me_exe
                        and exe
                        and os.path.normcase(os.path.abspath(exe))
                        == os.path.normcase(os.path.abspath(me_exe))
                    ):
                        is_snowmaster_like = True
                    elif me_name and (
                        any(tok in lname for tok in MASTER_GUI_NAME_TOKENS)
                        or any(tok in lexe for tok in MASTER_GUI_NAME_TOKENS)
                    ):
                        # fallback heuristique
                        is_snowmaster_like = True
                except Exception:
                    pass

                # Ne skip que notre propre GUI (AnkaMaster), pas AnkaBot
                is_gui_like = False
                try:
                    if (
                        me_exe
                        and exe
                        and os.path.normcase(os.path.abspath(exe))
                        == os.path.normcase(os.path.abspath(me_exe))
                    ):
                        is_gui_like = True
                    else:
                        base_me = (me_name or "").lower()
                        base_exe = os.path.basename(exe).lower() if exe else ""
                        # on ne considère GUI-like que si c'est bien notre GUI (python/AnkaMaster packagé),
                        # pas les binaires "AnkaBot.exe" et ses handlers
                        if any(
                            tok in (lname or "") for tok in MASTER_GUI_NAME_TOKENS
                        ) or any(tok in base_exe for tok in MASTER_GUI_NAME_TOKENS):
                            is_gui_like = True
                except Exception:
                    pass

                if is_gui_like:
                    # autre instance de la GUI -> on ne restaure pas
                    continue

                title = info.get("title")
                controller = info.get("controller")
                is_empty_instance = bool(info.get("empty", False))

                # si pas de title, créer un titre dérivé stable
                if not title:
                    if controller:
                        try:
                            cb = os.path.basename(controller) or "controller"
                            title = f"{cb}@{pid}"
                        except Exception:
                            title = f"unknown@{pid}"
                    else:
                        # fallback : name@pid
                        title = f"{info.get('name') or 'proc'}@{pid}"

                # évite override si l'instance existe déjà
                if title in _instances:
                    inst = _instances[title]
                    # compléter pid/hwnd si manquants
                    if (not inst.pid) and info.get("pid"):
                        try:
                            inst.pid = int(info.get("pid"))
                        except:
                            pass
                    if (not inst.hwnd) and info.get("hwnd"):
                        try:
                            inst.hwnd = int(info.get("hwnd"))
                        except:
                            pass
                    if (
                        controller
                        and not (getattr(inst, "controller_path", None) or "").strip()
                    ):
                        inst.controller_path = controller
                    if (
                        info.get("exe")
                        and not (getattr(inst, "exe_path", None) or "").strip()
                    ):
                        inst.exe_path = info.get("exe")
                    try:
                        apply_disk_record_to_instance(
                            inst, load_instance_record_from_disk(title)
                        )
                    except Exception:
                        pass

                    if is_empty_instance:
                        inst.manual_empty = True
                        inst.restored_recently = False
                    else:
                        inst.restored_recently = True
                    inst.last_heartbeat = 0.0
                    inst.awaiting_first_hb = False if is_empty_instance else True

                    # sauvegarde et FORCER une mise à jour UI pour refléter l'état restauré
                    _instances[title] = inst
                    try:
                        bus.instance_updated.emit(title)
                    except Exception:
                        pass
                    continue

                # Crée et enregistre l'instance restaurée
                inst = InstanceState(title)
                try:
                    inst.pid = int(info.get("pid") or 0)
                except Exception:
                    inst.pid = None
                try:
                    inst.hwnd = int(info.get("hwnd") or 0) if info.get("hwnd") else None
                except Exception:
                    inst.hwnd = None

                inst.controller_path = controller or None
                inst.exe_path = info.get("exe") or None
                # Compléter controller/exe depuis instances.json si absents de la cmdline
                try:
                    apply_disk_record_to_instance(
                        inst, load_instance_record_from_disk(title)
                    )
                except Exception:
                    pass
                inst.images_dir = None
                inst.last_heartbeat = 0.0
                inst.stopped = False
                if is_empty_instance:
                    inst.manual_empty = True
                    inst.awaiting_first_hb = False
                    inst.restored_recently = False
                else:
                    inst.manual_empty = False
                    inst.awaiting_first_hb = True
                    inst.restored_recently = True
                _instances[title] = inst

                try:
                    bus.new_instance.emit(title)
                    bus.instance_updated.emit(title)
                except Exception:
                    pass

                restored += 1

            except Exception as e:
                print("restore error for pid", pid, e)
                continue

    # Amorcer le cache process (même source que le scan lourd) pour les prochains lancements
    try:
        by_title: Dict[str, List[dict]] = {}
        for info in (found or {}).values():
            t = str((info or {}).get("title") or "").strip()
            if t:
                by_title.setdefault(t, []).append(info)
        set_ankabot_process_cache(by_title)
    except Exception:
        pass

    if killed_old_snow:
        print(f"[restore] {killed_old_snow} ancien(s) SnowMaster tenté(s) kill.")
    if restored:
        print(f"[restore] {restored} instance(s) restaurée(s).")
    else:
        if not killed_old_snow:
            print("[restore] Aucun processus restaure (filtre final).")


# ======================== CHECK ADMIN ============================
def is_user_admin() -> bool:
    try:
        return ctypes.windll.shell32.IsUserAnAdmin() != 0
    except Exception:
        return False


def _pythonw_path():
    py = sys.executable
    folder = os.path.dirname(py)
    candidate = os.path.join(folder, "pythonw.exe")
    return candidate if os.path.exists(candidate) else None


def ensure_admin_or_exit():
    if is_user_admin():
        return

    if getattr(sys, "frozen", False):
        executable = sys.executable
        params = " ".join(f'"{arg}"' for arg in sys.argv[1:])
    else:
        pw = _pythonw_path()
        if pw:
            executable = pw
        else:
            executable = sys.executable
        script = os.path.abspath(sys.argv[0])
        tail = " ".join(f'"{arg}"' for arg in sys.argv[1:])
        params = f'"{script}"' + (f" {tail}" if tail else "")

    try:
        ret = ctypes.windll.shell32.ShellExecuteW(
            None, "runas", executable, params, os.getcwd(), 1
        )
        if int(ret) <= 32:
            ctypes.windll.user32.MessageBoxW(
                None,
                "Les droits administrateur sont requis pour lancer l'application.\nLe processus va s'arrêter.",
                "Elevation requise",
                0x10,
            )
            sys.exit(1)
    except Exception as e:
        ctypes.windll.user32.MessageBoxW(
            None,
            f"Erreur lors de la demande d'élévation : {e}\nLe processus va s'arrêter.",
            "Erreur",
            0x10,
        )
        sys.exit(1)

    sys.exit(0)


# ======================== startup helpers ============================
def load_paths():
    global RESOURCES, EXE, HEARTBEAT_RED_S, PANIC_FILE_PATH
    try:
        if os.path.exists(PREFS_FILE):
            with open(PREFS_FILE, "r", encoding="utf-8") as f:
                prefs = json.load(f)
            # Dossier d'images : sous-répertoire "images" du dossier courant (SnowMaster).
            RESOURCES = IMAGES_DIR
            # Préférence d'exécutable :
            #   - nouveau champ : "client_exe" (chemin absolu complet de Nvidia.exe)
            #   - compatibilité : on accepte encore "exe" si présent.
            exe_value = (prefs.get("client_exe") or prefs.get("exe") or "").strip()
            EXE = resolve_path_from_bot_root(
                prefs,
                exe_value or "Nvidia.exe",
                "Nvidia.exe",
            )
            HEARTBEAT_RED_S = prefs.get("reddot", HEARTBEAT_RED_S)
            PANIC_FILE_PATH = (prefs.get("panic_file") or "").strip()
    except Exception as e:
        print("WARN load_paths:", e)


def _ensure_playwright_ready():
    """
    Vérifie que Playwright + Chromium (headless) sont prêts sur cette machine.
    - Force un dossier de navigateurs dédié : SnowMaster/browsers/ (writable).
    - Migration : si l'ancien dossier pw-browsers existe et browsers non, on le renomme.
    - On n'installe que le strict minimum : chromium headless shell (--only-shell), pas le full browser ni ffmpeg.
    - ffmpeg n'est pas utilisé par cette app (pas d'enregistrement vidéo).
    Retourne: (ok: bool, err: str|None)
    """
    browsers_dir = os.path.join(ANKADIR, "browsers")
    pw_browsers_legacy = os.path.join(ANKADIR, "pw-browsers")

    try:
        # 1) Migration : ancien dossier pw-browsers -> browsers (une seule fois)
        if os.path.isdir(pw_browsers_legacy) and not os.path.isdir(browsers_dir):
            try:
                os.rename(pw_browsers_legacy, browsers_dir)
            except Exception:
                pass
        # 2) Dossier stable pour les navigateurs (évite permissions, même chemin en .exe)
        os.environ.setdefault("PLAYWRIGHT_BROWSERS_PATH", browsers_dir)
        os.makedirs(browsers_dir, exist_ok=True)
    except Exception:
        pass

    # 3) Essayer de lancer Chromium tout de suite (si déjà installé, ça suffit)
    try:
        from playwright.sync_api import sync_playwright

        with sync_playwright() as pw:
            b = pw.chromium.launch(
                headless=True
            )  # headless uniquement -> headless shell suffit
            b.close()
        return True, None
    except Exception as e_launch:
        # 4) Pas prêt -> installer uniquement le headless shell (strict minimum, pas ffmpeg)
        #    --only-shell : évite de télécharger le full Chromium (headless suffit pour notre usage)
        os.environ["PLAYWRIGHT_BROWSERS_PATH"] = (
            browsers_dir  # force notre dossier pour l'install
        )
        install_args = ["playwright", "install", "chromium", "--only-shell"]
        try:
            from playwright.__main__ import main as pw_cli_main

            old_argv = list(sys.argv)
            sys.argv = install_args
            try:
                pw_cli_main()
            finally:
                sys.argv = old_argv
        except Exception as e_cli:
            if getattr(sys, "frozen", False):
                return (
                    False,
                    f"{e_launch}\nInstall failed (frozen): {e_cli}\nEn .exe, installez Playwright/Chromium manuellement ou incluez-les au packaging.",
                )
            try:
                subprocess.run(
                    [
                        sys.executable,
                        "-m",
                        "playwright",
                        "install",
                        "chromium",
                        "--only-shell",
                    ],
                    check=True,
                    env={**os.environ, "PLAYWRIGHT_BROWSERS_PATH": browsers_dir},
                )
            except Exception as e_sub:
                return (
                    False,
                    f"{e_launch}\nInstall failed: {e_cli}\nSubprocess failed: {e_sub}",
                )

        # 5) Re-tenter un launch après install
        try:
            from playwright.sync_api import sync_playwright

            with sync_playwright() as pw:
                b = pw.chromium.launch(headless=True)
                b.close()
            return True, None
        except Exception as e_after:
            return False, f"Install seemed to run but launch still fails: {e_after}"


# ======================== FENÊTRE DE CHARGEMENT ============================
class LoadingSplash(QWidget):
    """
    Petite fenêtre de chargement affichée au démarrage pour éviter le fond blanc
    et donner un retour visuel (barre de progression) pendant la préparation de l'interface.
    Même direction artistique que l'app : fond sombre, bleu accent, barre de chargement.
    """

    finished = Signal()

    def __init__(self, app_name: str, parent=None):
        super().__init__(parent)
        self.setWindowFlags(
            Qt.FramelessWindowHint | Qt.WindowStaysOnTopHint | Qt.Window
        )
        # Fond de la fenêtre entièrement transparent : nous dessinons un conteneur
        # arrondi à l'intérieur pour avoir un vrai effet de carte moderne.
        self.setAttribute(Qt.WA_TranslucentBackground, True)
        self.setFixedSize(440, 210)
        self._progress = 0
        self._timer = None
        self._finishing = False
        self._finish_timer = None
        self._app_name = app_name

        # Conteneur principal arrondi (carte) à l'intérieur de la fenêtre transparente
        outer_layout = QVBoxLayout(self)
        outer_layout.setContentsMargins(0, 0, 0, 0)
        outer_layout.setSpacing(0)

        self._container = QFrame(self)
        self._container.setObjectName("SplashContainer")
        outer_layout.addWidget(self._container)

        # Ombre portée douce pour mieux détacher la carte du fond.
        shadow = QGraphicsDropShadowEffect(self._container)
        shadow.setBlurRadius(42)
        shadow.setOffset(0, 0)
        shadow.setColor(QColor(15, 23, 42, 230))
        self._container.setGraphicsEffect(shadow)

        container_layout = QVBoxLayout(self._container)
        container_layout.setSpacing(18)
        container_layout.setContentsMargins(26, 20, 26, 20)

        # En-tête façon fenêtre moderne
        header = QHBoxLayout()
        header.setContentsMargins(2, 0, 2, 4)

        self._title = QLabel(app_name)
        self._title.setObjectName("SplashTitle")
        self._title.setStyleSheet(
            "font-size: 20px; font-weight: 800; color: #60a5fa;"
            "background: transparent; border: none;"
        )
        self._title.setAlignment(Qt.AlignmentFlag.AlignCenter)
        header.addStretch(1)
        header.addWidget(self._title)
        header.addStretch(1)

        container_layout.addLayout(header)

        # Sous-titre centré
        self._subtitle = QLabel("Préparation de l'interface...")
        self._subtitle.setStyleSheet(
            "font-size: 13px; color: #d1d5db; background: transparent; border: none;"
        )
        self._subtitle.setAlignment(Qt.AlignmentFlag.AlignCenter)
        container_layout.addWidget(self._subtitle)

        # Barre de progression (accent vert, look moderne)
        self._progress_bar = QProgressBar()
        self._progress_bar.setRange(0, 100)
        self._progress_bar.setValue(0)
        self._progress_bar.setTextVisible(True)
        self._progress_bar.setFormat("%p%")
        self._progress_bar.setStyleSheet(
            """
            QProgressBar {
                background-color: #020617;
                border: 1px solid #16a34a;
                border-radius: 6px;
                height: 16px;
                text-align: center;
            }
            QProgressBar::chunk {
                background: qlineargradient(x1:0, y1:0, x2:1, y2:0,
                    stop:0 #22c55e, stop:1 #16a34a);
                border-radius: 4px;
            }
            """
        )
        container_layout.addWidget(self._progress_bar)

        # Style du conteneur : fond légèrement plus clair, bords très arrondis
        self._container.setStyleSheet(
            """
            QFrame#SplashContainer {
                background-color: #111827;
                border-radius: 24px;
                border: 1px solid rgba(148,163,184,0.75);
            }
            """
        )
        self.setWindowTitle(app_name)

    def start_animation(self):
        """Lance la simulation de progression (0 -> 95%) jusqu'à ce que finish() soit appelé."""
        self._progress = 0
        self._progress_bar.setValue(0)
        self._finishing = False
        if self._finish_timer is not None:
            self._finish_timer.stop()
            self._finish_timer = None
        if self._timer is not None:
            self._timer.stop()
        self._timer = QTimer(self)
        self._timer.timeout.connect(self._tick)
        # Tick plus fréquent avec pas plus petit pour un mouvement plus fluide
        self._timer.start(45)

    def _tick(self):
        if self._progress >= 95:
            self._timer.stop()
            self._timer = None
            return
        # Petits pas pour donner une impression de chargement continu
        self._progress = min(95, self._progress + 2)
        self._progress_bar.setValue(self._progress)

    def finish(self):
        """
        Fait progresser la barre jusqu'à 100 % de façon fluide, puis
        émet le signal finished et ferme la fenêtre.
        """
        if self._finishing:
            return
        self._finishing = True

        # Arrêter l'animation lente si elle tourne encore.
        if self._timer is not None:
            self._timer.stop()
            self._timer = None

        # Si on est déjà à 100 %, on ferme directement.
        if self._progress >= 100:
            self._progress_bar.setValue(100)
            self._subtitle.setText("Prêt.")
            self.finished.emit()
            self.close()
            return

        # Sinon, on termine la progression avec une petite animation rapide.
        self._finish_timer = QTimer(self)
        self._finish_timer.timeout.connect(self._finish_tick)
        # Animation de fin un peu plus fine également
        self._finish_timer.start(28)

    def _finish_tick(self):
        step = 4
        self._progress = min(100, self._progress + step)
        self._progress_bar.setValue(self._progress)
        if self._progress >= 100:
            if self._finish_timer is not None:
                self._finish_timer.stop()
                self._finish_timer = None
            self._subtitle.setText("Prêt.")
            self.finished.emit()
            self.close()

    def center_on_screen(self):
        from PySide6.QtGui import QScreen

        screen = QApplication.primaryScreen()
        if screen is not None:
            gr = screen.availableGeometry()
            self.move(
                gr.x() + (gr.width() - self.width()) // 2,
                gr.y() + (gr.height() - self.height()) // 2,
            )


def maybe_check_for_update_and_run_updater(parent_widget=None) -> bool:
    """
    Vérifie le manifest distant, propose une mise à jour si une version plus
    récente existe, lance l'updater puis quitte le process.

    Retourne:
        True  -> continuer le démarrage normal
        False -> une mise à jour a été lancée / erreur bloquante, ne pas continuer
    """
    # En mode script Python, ne pas gêner le dev (sauf BOTMASTER_FORCE_UPDATE_CHECK=1).
    if not getattr(sys, "frozen", False):
        force = (os.environ.get("BOTMASTER_FORCE_UPDATE_CHECK") or "").strip().lower()
        if force not in ("1", "true", "yes", "on"):
            return True

    manifest_url = _effective_update_manifest_url()
    if not manifest_url:
        return True

    try:
        manifest = fetch_update_manifest_dict(manifest_url, UPDATE_GITHUB_REPO)
        remote_build_id = str(
            manifest.get("build_id") or manifest.get("version") or ""
        ).strip()
        download_url = (manifest.get("download_url") or "").strip()
        download_url = resolve_latest_release_asset_url(
            download_url, UPDATE_GITHUB_REPO, "SnowMaster.exe"
        )
        if not remote_build_id or not download_url:
            return True
    except Exception:
        # En cas d'erreur réseau ou de parsing, on démarre simplement l'app.
        return True

    local_build_id = (APP_BUILD_ID or "").strip()
    if remote_build_id == local_build_id:
        return True

    # Popup : ouvrir l'assistant graphique (SnowMasterUpdater) pour confirmer et télécharger.
    box = QMessageBox(parent_widget)
    box.setIcon(QMessageBox.Information)
    box.setWindowTitle(f"Mise à jour — {APP_DISPLAY_NAME}")
    box.setText(f"Une mise à jour est disponible pour {APP_DISPLAY_NAME}.")
    box.setInformativeText(
        f"Build installé : {local_build_id}\n"
        f"Build publié : {remote_build_id}\n\n"
        "Cliquez sur « Mettre à jour » pour ouvrir l'assistant de mise à jour. "
        "Vous pourrez ensuite lancer le téléchargement depuis cette fenêtre."
    )
    btn_update = box.addButton("Mettre à jour", QMessageBox.AcceptRole)
    box.addButton("Plus tard", QMessageBox.RejectRole)
    box.setDefaultButton(btn_update)
    box.exec()
    if box.clickedButton() != btn_update:
        return True

    exe_dir = os.path.dirname(sys.executable)
    updater_path = os.path.join(exe_dir, UPDATER_EXE_NAME)
    if not os.path.exists(updater_path):
        QMessageBox.warning(
            parent_widget,
            "Mise à jour",
            f"Programme de mise à jour introuvable :\n{updater_path}",
        )
        return True

    try:
        args = [
            updater_path,
            "--target-exe",
            sys.executable,
            "--download-url",
            download_url,
            "--manifest-url",
            manifest_url,
            "--github-repo",
            (UPDATE_GITHUB_REPO or "").strip().strip("/"),
            "--local-build-id",
            local_build_id,
            "--remote-build-id",
            remote_build_id,
            "--app-display-name",
            APP_DISPLAY_NAME,
        ]
        subprocess.Popen(args, cwd=exe_dir)
    except Exception as e:
        QMessageBox.warning(
            parent_widget,
            "Mise à jour",
            f"Impossible de lancer la mise à jour : {e}",
        )
        return True

    # On quitte immédiatement pour laisser l'updater remplacer l'exe.
    sys.exit(0)


# ======================== MAIN ============================
def main():
    load_paths()
    _sync_local_version_txt()

    try:
        write_app_log("=== Démarrage application ===")
    except Exception:
        pass

    # start flask server in a background thread
    threading.Thread(target=run_server, daemon=True).start()

    # restore any already-running snowbot processes launched with --title
    try:
        restore_running_instances_from_cmdline()
    except Exception as e:
        print("WARN restore_running_instances_from_cmdline:", e)

    # UI
    app = QApplication(sys.argv)
    # app.setStyle("Fusion")
    ico_path = os.path.join(IMAGES_DIR, "master.ico")  # ou "assets/icon.ico"
    if os.path.exists(ico_path):
        app.setWindowIcon(QIcon(ico_path))

    apply_dark_blue_style(app)

    # Vérifier une éventuelle nouvelle version avant de poursuivre le démarrage.
    # Si une mise à jour est lancée, cette fonction ne revient pas (sys.exit).
    if not maybe_check_for_update_and_run_updater(None):
        return

    # Fenêtre de chargement pour éviter le fond blanc et simuler la préparation
    splash = LoadingSplash(APP_DISPLAY_NAME)
    splash.center_on_screen()
    splash.show()
    splash.start_animation()
    app.processEvents()

    def _prepare_and_show_main():
        _load_holdings_from_disk()
        ok_pw, err_pw = _ensure_playwright_ready()
        if not ok_pw:
            try:
                print("Playwright init error:", err_pw)
            except Exception:
                pass
        w = SnowMasterGUI()
        splash.finished.connect(lambda: _on_splash_closed(w))
        # Une fois la préparation terminée, on termine proprement le splash :
        # la barre progresse rapidement jusqu'à 100 %, puis le signal finished
        # sera émis et la fenêtre principale affichée.
        splash.finish()

    def _on_splash_closed(main_win):
        # Affichage plus doux : fade-in sur l'interface principale, sans flash blanc.
        main_win.setAttribute(Qt.WA_StyledBackground, True)
        main_win.setWindowOpacity(0.0)
        main_win.show()
        try:
            main_win._apply_window_maximized_after_show()
        except Exception:
            pass

        anim = QPropertyAnimation(main_win, b"windowOpacity", main_win)
        anim.setDuration(650)
        anim.setStartValue(0.0)
        anim.setEndValue(1.0)
        anim.setEasingCurve(QEasingCurve.OutCubic)
        # Garder une référence sur l'animation pour éviter le GC prématuré.
        main_win._fade_anim = anim
        anim.start()

        def _start_initial_scrape():
            fetch_reference_prices_async(
                on_done=lambda: QTimer.singleShot(0, main_win.update_revenue_counter)
            )

        anim.finished.connect(_start_initial_scrape)

    # Démarrer la préparation après un court délai pour laisser la barre démarrer
    QTimer.singleShot(220, _prepare_and_show_main)

    sys.exit(app.exec())


if __name__ == "__main__":
    # ensure_admin_or_exit()
    main()
