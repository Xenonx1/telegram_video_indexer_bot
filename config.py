"""Reads all settings from environment variables (set them in Render)."""
import os
import sys


def _get(name, default=""):
    return os.environ.get(name, default).strip()


_problems = []


def _required(name):
    value = _get(name)
    if not value:
        _problems.append(f"{name} is missing")
    return value


def _number(name, value):
    try:
        return int(value)
    except (TypeError, ValueError):
        _problems.append(f"{name} must be a number")
        return 0


API_ID = _number("API_ID", _required("API_ID"))
API_HASH = _required("API_HASH")
BOT_TOKEN = _required("BOT_TOKEN")
DATABASE_URL = _get("DATABASE_URL")            # PostgreSQL (Neon)
MONGODB_URL = _get("MONGODB_URL")              # MongoDB; used instead of DATABASE_URL when set
if not MONGODB_URL and DATABASE_URL.startswith("mongodb"):
    MONGODB_URL = DATABASE_URL
if not (DATABASE_URL or MONGODB_URL):
    _problems.append("set MONGODB_URL or DATABASE_URL")

# Your Telegram user ID(s), comma separated. Admins can add chats and use all commands.
ADMIN_IDS = set()
for _part in _required("ADMIN_ID").split(","):
    if _part.strip():
        ADMIN_IDS.add(_number("ADMIN_ID", _part.strip()))

# Optional
SESSION_STRING = _get("SESSION_STRING")          # only needed for /index (old videos)
_log = _get("LOG_CHANNEL_ID")
LOG_CHANNEL_ID = int(_log) if _log.lstrip("-").isdigit() else None
_mirror = _get("MIRROR_CHANNEL_ID")           # private channel for videos the bot cannot open
MIRROR_CHANNEL_ID = int(_mirror) if _mirror.lstrip("-").isdigit() else None
def _number(name, default):
    value = _get(name)
    return int(value) if value.isdigit() else default


MIRROR_DAILY_LIMIT = _number("MIRROR_DAILY_LIMIT", 10000)     # videos forwarded to the mirror per day
MIRROR_BATCH = max(1, min(_number("MIRROR_BATCH", 30), 30))     # videos per background step
MIRROR_INTERVAL = max(3, _number("MIRROR_INTERVAL", 3))           # seconds between steps
STORAGE_LIMIT_MB = _number("STORAGE_LIMIT_MB", 512)
INDEX_IMAGES = _get("INDEX_IMAGES").lower() in ("1", "true", "yes", "on")    # off: videos only
PUBLIC_INLINE = _get("PUBLIC_INLINE").lower() in ("1", "true", "yes")  # let anyone search
PORT = int(_get("PORT", "10000") or "10000")


def _opt_int(name, default):
    try:
        return int(_get(name) or default)
    except ValueError:
        return default


# Scene indexing (optional): speech + visual scenes with timestamps, analysed by the Gemini API
GEMINI_API_KEY = _get("GEMINI_API_KEY")
GEMINI_MODEL = _get("GEMINI_MODEL") or "gemini-flash-latest"
DEEP_MAX_MINUTES = _opt_int("DEEP_MAX_MINUTES", 45)    # longer videos are skipped
DEEP_MAX_MB = _opt_int("DEEP_MAX_MB", 1900)            # the Gemini Files API accepts 2 GB per file
DEEP_BATCH = _opt_int("DEEP_BATCH", 25)                # videos queued by one "/deep words"
SCENE_MAX = _opt_int("SCENE_MAX", 3)                   # videos sent by one "/scene words"
DEEP_PROVIDER = os.getenv("DEEP_PROVIDER", "auto").strip().lower()  # "auto" or "groq"
GROQ_API_KEY = os.getenv("GROQ_API_KEY", "").strip()
GROQ_WHISPER_MODEL = os.getenv("GROQ_WHISPER_MODEL", "whisper-large-v3-turbo").strip()
OPENROUTER_API_KEY = os.getenv("OPENROUTER_API_KEY", "").strip()
OPENROUTER_MODEL = os.getenv(
    "OPENROUTER_MODEL",
    "cognitivecomputations/dolphin-mistral-24b-venice-edition:free",
).strip()

if _problems:
    print("ERROR: fix these environment variables in Render > Environment:", file=sys.stderr)
    for p in _problems:
        print(f"  - {p}", file=sys.stderr)
    sys.exit(1)
