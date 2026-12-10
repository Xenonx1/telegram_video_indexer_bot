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
