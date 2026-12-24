"""Pure helper functions (no third-party imports, easy to test)."""
import hashlib
import os
import re

NO_TITLE_TAG = "notitle"      # hashtag given to videos that have no caption and no file name

_HASHTAG_GROUP = re.compile(r"(?<![\w/&])((?:#\w+)+)", re.UNICODE)   # "#a#b" counts as two tags
_TOKEN_RE = re.compile(r"[^\W_]+", re.UNICODE)


def _clean(text):
    return (text or "").replace("\x00", "")


def tokenize(text):
    """Lowercase words of a text. '_', '.', '-' and other symbols separate words."""
    return _TOKEN_RE.findall(_clean(text).lower())


def extract_hashtags(text, limit=15):
    """Real #hashtags written in the caption: lowercase, no duplicates, no digit-only tags."""
    tags, seen = [], set()
    for group in _HASHTAG_GROUP.findall(_clean(text)):
        for tag in group.split("#"):
            tag = tag.lower().strip("_")
            if not tag or tag.isdigit() or len(tag) > 40 or tag in seen:
                continue
            seen.add(tag)
            tags.append(tag)
    return tags[:limit]


def make_title(caption, file_name):
    """First caption line without #tags; falls back to the file name; '' if there is neither."""
    for line in _clean(caption).splitlines():
        text = _HASHTAG_GROUP.sub(" ", line)
        text = re.sub(r"\s+", " ", text).strip(" -|:")
        if text:
            return text[:200]
    if file_name:
        name = os.path.splitext(_clean(file_name))[0]
        name = re.sub(r"[._]+", " ", name)
        name = re.sub(r"\s+", " ", name).strip()
        if name:
            return name[:200]
    return ""


IMAGE_PREFIX = "img:"


def split_image_query(q):
    """'img: beach' -> (True, 'beach'). Image and video searches never mix."""
    q = (q or "").strip()
    if q.lower().startswith(IMAGE_PREFIX):
        return True, q[len(IMAGE_PREFIX):].strip()
    return False, q


def media_of(msg):
    """The file in a message: a document, or a photo."""
    return getattr(msg, "document", None) or getattr(msg, "photo", None)


def make_meta(caption, file_name):
    """Returns (title, hashtags). Videos without any title get 'Untitled' and the #notitle tag."""
    title = make_title(caption, file_name)
    tags = extract_hashtags(caption)
    if not title:
        title = "Untitled"
        if NO_TITLE_TAG not in tags:
            tags.append(NO_TITLE_TAG)
    return title, tags


def slug(text, limit=40):
    """'Webcam/live' -> 'webcam_live'. Used as the automatic hashtag of a group or topic."""
    return "_".join(tokenize(text))[:limit].rstrip("_")


def make_search_text(title, file_name, tags, extra=()):
    """Normalised text stored in the database; searches match whole words in it.
    extra = more words to make findable (group title, topic title)."""
    return " ".join(tokenize(" ".join([title or "", file_name or "", " ".join(tags or []), " ".join(extra)])))


def make_fp(title, size):
    """Duplicate fingerprint: same normalised title + same size = same video."""
    key = " ".join(tokenize(title)) + "|" + str(int(size or 0))
    return hashlib.md5(key.encode("utf-8")).hexdigest()


def parse_query(q):
    """Split what the user typed into (hashtags, [(word, is_prefix), ...]).

    '#tag' must match a hashtag exactly. Words must match whole words; a trailing '*'
    (mom*) makes that word match as a prefix.
    """
    q = _clean(q)
    tags = []
    for t in re.findall(r"#(\w+)", q):
        t = t.lower().strip("_")
        if t and t not in tags:
            tags.append(t)
    rest = re.sub(r"#\w+", " ", q)
    terms = []
    for raw in rest.split():
        toks = tokenize(raw)
        for i, tok in enumerate(toks):
            terms.append((tok, raw.endswith("*") and i == len(toks) - 1))
    return tags[:5], terms[:8]


def fmt_dur(seconds):
    seconds = int(seconds or 0)
    if seconds <= 0:
        return ""
    h, rem = divmod(seconds, 3600)
    m, s = divmod(rem, 60)
    return f"{h}:{m:02d}:{s:02d}" if h else f"{m}:{s:02d}"


def fmt_size(n):
    n = float(n or 0)
    for unit in ("B", "KB", "MB", "GB", "TB"):
        if n < 1024 or unit == "TB":
            return f"{int(n)} B" if unit == "B" else f"{n:.1f} {unit}"
        n /= 1024


# ---------------- scenes / timestamps ----------------
def parse_ts(value):
    """'03:12', '1:03:12', '03:12.5', '75' or 75 -> whole seconds, or None."""
    if value is None:
        return None
    if isinstance(value, (int, float)):
        return max(int(value), 0)
    text = str(value).strip().lower()
    m = re.fullmatch(r"(?:(\d+):)?(\d{1,3}):(\d{1,2})(?:[.,]\d+)?", text)
    if m:
        h, mi, se = int(m.group(1) or 0), int(m.group(2)), int(m.group(3))
        return h * 3600 + mi * 60 + se
    m = re.fullmatch(r"(\d+)(?:[.,]\d+)?s?", text)
    return int(m.group(1)) if m else None


def fmt_ts(seconds):
    """75 -> '01:15', 3725 -> '1:02:05' (Telegram turns these into tappable timestamps in captions)."""
    seconds = max(int(seconds or 0), 0)
    h, rem = divmod(seconds, 3600)
    m, s = divmod(rem, 60)
    return f"{h}:{m:02d}:{s:02d}" if h else f"{m:02d}:{s:02d}"


def norm_tags(raw, limit=8):
    """Search tags from the model: lowercase, no '#', words joined by '_', no duplicates."""
    tags = []
    for item in raw if isinstance(raw, list) else []:
        tag = slug(str(item), 30)
        if tag and tag not in tags:
            tags.append(tag)
    return tags[:limit]


def seg_search_text(speech, visual, tags):
    return " ".join(tokenize(" ".join([speech or "", visual or "", " ".join(tags or [])])))


def seg_summary(seg, limit=140):
    """Short text for a scene: what happens, and what is said."""
    parts = []
    if seg.get("visual_action"):
        parts.append(seg["visual_action"].strip())
    if seg.get("transcript_text"):
        parts.append("\u201c" + seg["transcript_text"].strip() + "\u201d")
    text = " ".join(parts)
    return text if len(text) <= limit else text[:limit - 1].rstrip() + "\u2026"


def msg_link(chat_id, msg_id, topic_id=None, sec=None):
    """t.me link to a message in a supergroup/channel (works for members). '' if not possible."""
    if chat_id > -1000000000000:
        return ""
    cid = -chat_id - 1000000000000
    path = f"{cid}/{topic_id}/{msg_id}" if topic_id and topic_id != 1 else f"{cid}/{msg_id}"
    return f"https://t.me/c/{path}" + (f"?t={int(sec)}" if sec else "")
