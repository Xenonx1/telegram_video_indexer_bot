"""PostgreSQL (Neon) storage. Tables are prefixed with tvs_ so they never clash with other bots."""
import asyncio
import json
import logging
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit

import asyncpg

import config
from utils import make_fp, parse_query, seg_search_text, slug, tokenize, split_image_query

log = logging.getLogger("db")
pool = None

SCHEMA = """
CREATE TABLE IF NOT EXISTS tvs_chats (
    chat_id  BIGINT PRIMARY KEY,
    title    TEXT NOT NULL DEFAULT '',
    added_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
ALTER TABLE tvs_chats ADD COLUMN IF NOT EXISTS cp_photo BIGINT NOT NULL DEFAULT 0;
ALTER TABLE tvs_chats ADD COLUMN IF NOT EXISTS cp_video BIGINT NOT NULL DEFAULT 0;
ALTER TABLE tvs_chats ADD COLUMN IF NOT EXISTS cp_doc   BIGINT NOT NULL DEFAULT 0;
ALTER TABLE tvs_chats ADD COLUMN IF NOT EXISTS indexing BOOLEAN NOT NULL DEFAULT FALSE;

CREATE TABLE IF NOT EXISTS tvs_videos (
    id          BIGSERIAL PRIMARY KEY,
    chat_id     BIGINT NOT NULL,
    msg_id      BIGINT NOT NULL,
    title       TEXT NOT NULL,
    hashtags    TEXT[] NOT NULL DEFAULT '{}',
    search_text TEXT NOT NULL DEFAULT '',
    mime        TEXT NOT NULL DEFAULT 'video/mp4',
    size        BIGINT NOT NULL DEFAULT 0,
    duration    INT NOT NULL DEFAULT 0,
    posted_at   TIMESTAMPTZ NOT NULL,
    UNIQUE (chat_id, msg_id)
);
ALTER TABLE tvs_videos ADD COLUMN IF NOT EXISTS fp TEXT;
ALTER TABLE tvs_videos ADD COLUMN IF NOT EXISTS topic_id BIGINT;
ALTER TABLE tvs_videos ADD COLUMN IF NOT EXISTS topic_title TEXT NOT NULL DEFAULT '';
CREATE TABLE IF NOT EXISTS tvs_topics (
    chat_id  BIGINT NOT NULL,
    topic_id BIGINT NOT NULL,
    title    TEXT NOT NULL DEFAULT '',
    PRIMARY KEY (chat_id, topic_id)
);
ALTER TABLE tvs_videos ADD COLUMN IF NOT EXISTS tsv tsvector
    GENERATED ALWAYS AS (to_tsvector('simple', search_text)) STORED;
CREATE INDEX IF NOT EXISTS tvs_videos_topic_idx ON tvs_videos (chat_id, topic_id);
CREATE INDEX IF NOT EXISTS tvs_videos_posted_idx ON tvs_videos (posted_at DESC);
CREATE INDEX IF NOT EXISTS tvs_videos_tsv_idx    ON tvs_videos USING GIN (tsv);
CREATE INDEX IF NOT EXISTS tvs_videos_tags_idx   ON tvs_videos USING GIN (hashtags);

ALTER TABLE tvs_chats ADD COLUMN IF NOT EXISTS deep_auto BOOLEAN NOT NULL DEFAULT FALSE;

-- Scene index: timestamped speech + visual action per video. Deleting a video deletes its scenes.
CREATE TABLE IF NOT EXISTS tvs_video_segments (
    id              BIGSERIAL PRIMARY KEY,
    video_id        BIGINT NOT NULL REFERENCES tvs_videos(id) ON DELETE CASCADE,
    seg_no          INT NOT NULL,
    start_sec       INT NOT NULL,
    end_sec         INT NOT NULL,
    transcript_text TEXT NOT NULL DEFAULT '',
    visual_action   TEXT NOT NULL DEFAULT '',
    tags            TEXT[] NOT NULL DEFAULT '{}',
    search_text     TEXT NOT NULL DEFAULT '',
    source          TEXT NOT NULL DEFAULT 'full',
    tsv             tsvector GENERATED ALWAYS AS (to_tsvector('simple', search_text)) STORED,
    UNIQUE (video_id, seg_no)
);
CREATE INDEX IF NOT EXISTS tvs_seg_tsv_idx  ON tvs_video_segments USING GIN (tsv);
CREATE INDEX IF NOT EXISTS tvs_seg_tags_idx ON tvs_video_segments USING GIN (tags);

-- Queue of videos waiting for scene analysis. One row per video, so a video is never analysed twice.
CREATE TABLE IF NOT EXISTS tvs_deep_jobs (
    video_id     BIGINT PRIMARY KEY REFERENCES tvs_videos(id) ON DELETE CASCADE,
    status       TEXT NOT NULL DEFAULT 'pending',   -- pending | running | done | partial | failed | skipped
    attempts     INT NOT NULL DEFAULT 0,
    error        TEXT,
    mode         TEXT,                              -- full | speech | fallback
    segments     INT NOT NULL DEFAULT 0,
    requested_by BIGINT,
    queued_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    started_at   TIMESTAMPTZ,
    heartbeat    TIMESTAMPTZ,
    finished_at  TIMESTAMPTZ
);
CREATE INDEX IF NOT EXISTS tvs_deep_status_idx ON tvs_deep_jobs (status, queued_at);

CREATE TABLE IF NOT EXISTS tvs_mirror (
    chat_id BIGINT NOT NULL, msg_id BIGINT NOT NULL, copy_id BIGINT NOT NULL, PRIMARY KEY (chat_id, msg_id));

CREATE TABLE IF NOT EXISTS tvs_kv (key TEXT PRIMARY KEY, value TEXT NOT NULL);

CREATE TABLE IF NOT EXISTS tvs_users (
    user_id BIGINT PRIMARY KEY,
    grid    BOOLEAN NOT NULL DEFAULT FALSE
);
"""


def clean_dsn(url):
    """asyncpg rejects a libpq option that Neon puts in its URLs."""
    parts = urlsplit(url)
    query = [(k, v) for k, v in parse_qsl(parts.query) if k != "channel_binding"]
    if "neon.tech" in parts.netloc and not any(k == "sslmode" for k, _ in query):
        query.append(("sslmode", "require"))
    return urlunsplit(parts._replace(query=urlencode(query)))


async def init():
    global pool
    dsn = clean_dsn(config.DATABASE_URL)
    last = None
    for attempt in range(1, 7):  # Neon can need a few seconds to wake up
        try:
            pool = await asyncpg.create_pool(
                dsn, min_size=1, max_size=5,
                statement_cache_size=0,                 # needed for Neon's pooled connections
                max_inactive_connection_lifetime=60,    # drop idle links before Neon suspends
                command_timeout=300,
            )
            async with pool.acquire() as con:
                await con.execute(SCHEMA)
            break
        except Exception as exc:  # noqa: BLE001
            last = exc
            pool = None
            log.warning("Database connect attempt %s failed: %s", attempt, exc)
            await asyncio.sleep(min(2 * attempt, 10))
    else:
        raise RuntimeError(f"Could not connect to the database: {last}")

    # One-time upgrade of older data: fingerprint every video, remove duplicates, then enforce uniqueness.
    filled = await _fill_fingerprints()
    removed = await dedupe()
    baked = await _bake_chat_titles()
    await _run("execute", "CREATE UNIQUE INDEX IF NOT EXISTS tvs_videos_fp_uq ON tvs_videos (fp)")
    if filled or removed or baked:
        log.info("Upgrade: fingerprinted %s videos, removed %s duplicates, added group names to %s videos",
                 filled, removed, baked)
    log.info("Database ready")


async def _run(method, query, *args):
    for attempt in (1, 2):  # retry once if Neon closed an idle connection
        try:
            return await getattr(pool, method)(query, *args)
        except (asyncpg.exceptions.ConnectionDoesNotExistError,
                asyncpg.exceptions.InterfaceError, ConnectionResetError):
            if attempt == 2:
                raise
            await asyncio.sleep(0.5)


async def _fill_fingerprints():
    total = 0
    while True:
        rows = await _run("fetch", "SELECT id, title, size FROM tvs_videos WHERE fp IS NULL ORDER BY id LIMIT 5000")
        if not rows:
            return total
        await _run(
            "execute",
            "UPDATE tvs_videos t SET fp = d.fp FROM "
            "(SELECT unnest($1::bigint[]) AS id, unnest($2::text[]) AS fp) d WHERE t.id = d.id",
            [r["id"] for r in rows], [make_fp(r["title"], r["size"]) for r in rows])
        total += len(rows)


async def apply_chat_title(chat_id, title, old_title=None):
    """Give every video of a chat its group name: words in the search text plus an automatic
    #group_name tag. If the group was renamed, the previous automatic tag is removed.
    Returns how many videos got the new tag."""
    tag, words = slug(title), " ".join(tokenize(title))
    if not tag:
        return 0
    old_tag = slug(old_title) if old_title else ""
    if old_tag and old_tag != tag:
        await _run("execute",
                   "UPDATE tvs_videos SET hashtags = array_remove(hashtags, $2::text) "
                   "WHERE chat_id = $1 AND hashtags @> ARRAY[$2::text]", chat_id, old_tag)
    n = await _run(
        "fetchval",
        "WITH u AS (UPDATE tvs_videos SET hashtags = array_append(hashtags, $2::text), "
        "search_text = search_text || ' ' || $3::text "
        "WHERE chat_id = $1 AND NOT (hashtags @> ARRAY[$2::text]) RETURNING 1) SELECT count(*) FROM u",
        chat_id, tag, words)
    return n or 0


async def _bake_chat_titles():
    """Older videos: make them findable by their group name (runs at every start, only touches
    videos that do not have the group tag yet)."""
    total = 0
    for c in await _run("fetch", "SELECT chat_id, title FROM tvs_chats"):
        total += await apply_chat_title(c["chat_id"], c["title"])
    return total


async def orphan_chats():
    """Chats that have videos in the index but are not in the list of added chats (no name, no live indexing)."""
    rows = await _run(
        "fetch",
        "SELECT DISTINCT v.chat_id FROM tvs_videos v LEFT JOIN tvs_chats c ON c.chat_id = v.chat_id "
        "WHERE c.chat_id IS NULL")
    return [r["chat_id"] for r in rows]


async def dedupe():
    """Delete duplicate videos (same title + same size), also across different chats.
    The oldest post is kept. Returns how many were removed."""
    n = await _run(
        "fetchval",
        "WITH d AS (DELETE FROM tvs_videos WHERE id IN ("
        "  SELECT id FROM (SELECT id, row_number() OVER (PARTITION BY fp ORDER BY posted_at, id) AS rn "
        "                  FROM tvs_videos WHERE fp IS NOT NULL) t WHERE rn > 1) RETURNING 1) "
        "SELECT count(*) FROM d")
    return n or 0


# ---------------- chats ----------------
async def add_chat(chat_id, title):
    await _run("execute",
               "INSERT INTO tvs_chats (chat_id, title) VALUES ($1,$2) "
               "ON CONFLICT (chat_id) DO UPDATE SET title = EXCLUDED.title", chat_id, title)


async def remove_chat(chat_id):
    deleted = await _run(
        "fetchval",
        "WITH d AS (DELETE FROM tvs_videos WHERE chat_id=$1 RETURNING 1) SELECT count(*) FROM d", chat_id)
    await _run("execute", "DELETE FROM tvs_chats WHERE chat_id=$1", chat_id)
    return deleted or 0


async def list_chats():
    return await _run(
        "fetch",
        "SELECT c.chat_id, c.title, c.indexing, (SELECT count(*) FROM tvs_videos v WHERE v.chat_id=c.chat_id) AS videos "
        "FROM tvs_chats c ORDER BY c.added_at")


async def sample_msg_ids(chat_id, n=5):
    rows = await _run("fetch", "SELECT msg_id FROM tvs_videos WHERE chat_id=$1 ORDER BY id DESC LIMIT $2", chat_id, n)
    return [r["msg_id"] for r in rows]


async def chat_ids():
    return {r["chat_id"] for r in await _run("fetch", "SELECT chat_id FROM tvs_chats")}


# ---------------- indexing progress ----------------
async def get_checkpoints(chat_id):
    row = await _run("fetchrow", "SELECT cp_video, cp_doc, cp_photo FROM tvs_chats WHERE chat_id=$1", chat_id)
    return {"cp_video": row["cp_video"] if row else 0, "cp_doc": row["cp_doc"] if row else 0,
            "cp_photo": row["cp_photo"] if row else 0}


async def set_checkpoint(chat_id, column, value):
    if column not in ("cp_video", "cp_doc", "cp_photo"):
        raise ValueError(column)
    await _run("execute", f"UPDATE tvs_chats SET {column}=$2 WHERE chat_id=$1", chat_id, value)


async def reset_checkpoints(chat_id):
    await _run("execute", "UPDATE tvs_chats SET cp_video=0, cp_doc=0, cp_photo=0 WHERE chat_id=$1", chat_id)


async def set_indexing(chat_id, flag):
    await _run("execute", "UPDATE tvs_chats SET indexing=$2 WHERE chat_id=$1", chat_id, flag)


async def indexing_chats():
    return [r["chat_id"] for r in await _run("fetch", "SELECT chat_id FROM tvs_chats WHERE indexing ORDER BY added_at")]


# ---------------- videos ----------------
_INSERT_MANY = """
INSERT INTO tvs_videos (chat_id, msg_id, title, hashtags, search_text, mime, size, duration, posted_at, fp,
                        topic_id, topic_title)
SELECT x.chat_id, x.msg_id, x.title, COALESCE(string_to_array(NULLIF(x.tags, ''), ' '), '{}'::text[]),
       x.search_text, x.mime, x.size, x.duration, x.posted_at, x.fp, x.topic_id, COALESCE(x.topic_title, '')
FROM jsonb_to_recordset($1::jsonb) AS x(chat_id bigint, msg_id bigint, title text, tags text, search_text text,
                                        mime text, size bigint, duration int, posted_at timestamptz, fp text,
                                        topic_id bigint, topic_title text)
ON CONFLICT DO NOTHING
RETURNING id
"""

_UPSERT_ONE = """
INSERT INTO tvs_videos (chat_id, msg_id, title, hashtags, search_text, mime, size, duration, posted_at, fp,
                        topic_id, topic_title)
VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12)
ON CONFLICT (chat_id, msg_id) DO UPDATE SET title=EXCLUDED.title, hashtags=EXCLUDED.hashtags,
    search_text=EXCLUDED.search_text, mime=EXCLUDED.mime, size=EXCLUDED.size,
    duration=EXCLUDED.duration, fp=EXCLUDED.fp, topic_id=EXCLUDED.topic_id, topic_title=EXCLUDED.topic_title
RETURNING (xmax = 0) AS inserted
"""


async def add_videos(rows, update=False):
    """Save many videos at once. A video whose chat/message or title+size already exists is skipped
    (nothing is overwritten, no duplicates). With update=True existing rows get refreshed instead.
    Returns the number of NEW videos."""
    if not rows:
        return 0
    if not update:
        payload = json.dumps([{
            "chat_id": v["chat_id"], "msg_id": v["msg_id"], "title": v["title"],
            "tags": " ".join(v["hashtags"]), "search_text": v["search_text"], "mime": v["mime"],
            "size": v["size"], "duration": v["duration"], "posted_at": v["posted_at"].isoformat(),
            "fp": v["fp"], "topic_id": v.get("topic_id"), "topic_title": v.get("topic_title") or "",
        } for v in rows])
        return len(await _run("fetch", _INSERT_MANY, payload))
    new = 0
    for v in rows:
        try:
            r = await _run("fetchrow", _UPSERT_ONE, v["chat_id"], v["msg_id"], v["title"], v["hashtags"],
                           v["search_text"], v["mime"], v["size"], v["duration"], v["posted_at"], v["fp"],
                           v.get("topic_id"), v.get("topic_title") or "")
        except asyncpg.exceptions.UniqueViolationError:
            # the refreshed title+size now equals another video: this one is the duplicate
            await _run("execute", "DELETE FROM tvs_videos WHERE chat_id=$1 AND msg_id=$2", v["chat_id"], v["msg_id"])
            continue
        if r and r["inserted"]:
            new += 1
    return new


async def delete_by_ids(video_ids):
    if video_ids:
        await _run("execute", "DELETE FROM tvs_videos WHERE id = ANY($1::bigint[])", list(video_ids))


async def delete_messages(chat_id, msg_ids):
    if msg_ids:
        await _run("execute", "DELETE FROM tvs_videos WHERE chat_id=$1 AND msg_id = ANY($2::bigint[])",
                   chat_id, list(msg_ids))


_COLUMNS = ("SELECT v.id, v.chat_id, v.msg_id, v.title, v.hashtags, v.size, v.duration, v.posted_at, "
            "v.topic_title, c.title AS chat_title FROM tvs_videos v LEFT JOIN tvs_chats c ON c.chat_id = v.chat_id")


async def _query(tags, terms, limit, offset, regex, images, f):
    args, where, order = [], [], "v.posted_at DESC, v.id DESC"
    if terms:
        if regex:   # slow fallback: whole-word regex, used only when the fast search finds nothing
            for tok, prefix in terms:
                args.append(r"\m" + tok + ("" if prefix else r"\M"))
                where.append(f"v.search_text ~ ${len(args)}")
        else:       # fast path: full-text index, on the video text and on its scenes
            args.append(" & ".join(f"{t}:*" if p else t for t, p in terms))
            n = len(args)
            where.append(
                f"v.id IN (SELECT id FROM tvs_videos WHERE tsv @@ to_tsquery('simple', ${n}) "
                f"UNION ALL SELECT video_id FROM tvs_video_segments WHERE tsv @@ to_tsquery('simple', ${n}))")
            if len(terms) > 1:      # videos containing the words as an exact phrase come first
                args.append(" ".join(t for t, _ in terms))
                order = f"(v.tsv @@ phraseto_tsquery('simple', ${len(args)})) DESC, " + order
    if tags:
        args.append(tags)
        n = len(args)
        where.append(
            f"v.id IN (SELECT id FROM tvs_videos WHERE hashtags @> ${n}::text[] "
            f"UNION ALL SELECT video_id FROM tvs_video_segments WHERE tags @> ${n}::text[])")
    where.append("v.mime LIKE 'image/%'" if images else "v.mime NOT LIKE 'image/%'")
    def add(cond, value):
        args.append(value)
        where.append(cond.format(f"${len(args)}"))

    for key, cond in (("min_dur", "v.duration >= {}"), ("max_dur", "v.duration <= {}"),
                      ("min_size", "v.size >= {}"), ("max_size", "v.size <= {}"),
                      ("after", "v.posted_at >= {}"), ("before", "v.posted_at < {}"),
                      ("chat_id", "v.chat_id = {}"), ("exclude_id", "v.id <> {}")):
        if f.get(key) is not None:
            add(cond, f[key])
    if f.get("ids") is not None:
        add("v.id = ANY({}::bigint[])", f["ids"])
    for word in f.get("topic") or []:
        add("v.topic_title ILIKE {}", f"%{word}%")
    if f.get("any_words"):
        add("v.tsv @@ to_tsquery('simple', {})", " | ".join(f["any_words"]))
    if f.get("random"):
        order = "random()"
    sql = _COLUMNS + " WHERE " + " AND ".join(where)
    args += [limit + 1, offset]
    sql += f" ORDER BY {order} LIMIT ${len(args) - 1} OFFSET ${len(args)}"
    return await _run("fetch", sql, *args)


async def search(q, limit, offset, f=None):
    """Whole-word search. '#tag' = exact hashtag, 'word*' = prefix. Empty query = newest videos.
    Returns (rows, has_more)."""
    images, q = split_image_query(q)
    tags, terms = parse_query(q)
    try:
        rows = await _query(tags, terms, limit, offset, regex=False, images=images, f=f or {})
    except asyncpg.PostgresError as exc:
        log.warning("Full-text search failed (%s), using fallback", exc)
        rows = []
    if not rows and terms and offset == 0:
        rows = await _query(tags, terms, limit, offset, regex=True, images=images, f=f or {})
    return rows[:limit], len(rows) > limit and not (f or {}).get("random")


async def stats():
    return await _run(
        "fetchrow",
        "SELECT count(*) AS videos, COALESCE(sum(size),0) AS bytes, (SELECT count(*) FROM tvs_chats) AS chats "
        "FROM tvs_videos")


# ---------------- per-user view mode ----------------
async def get_grid(user_id):
    return bool(await _run("fetchval", "SELECT grid FROM tvs_users WHERE user_id=$1", user_id))


async def set_grid(user_id, grid):
    await _run("execute",
               "INSERT INTO tvs_users (user_id, grid) VALUES ($1,$2) "
               "ON CONFLICT (user_id) DO UPDATE SET grid = EXCLUDED.grid", user_id, grid)


# ---------------- forum topics ----------------
async def set_topic(chat_id, topic_id, title):
    await _run("execute",
               "INSERT INTO tvs_topics (chat_id, topic_id, title) VALUES ($1,$2,$3) "
               "ON CONFLICT (chat_id, topic_id) DO UPDATE SET title = EXCLUDED.title", chat_id, topic_id, title)


async def apply_topic_title(chat_id, topic_id, title):
    """Give a topic's videos its current name: column, #tag and search words."""
    if not title:
        return
    tag, words = slug(title), " ".join(tokenize(title))
    olds = await _run(
        "fetch",
        "SELECT DISTINCT topic_title FROM tvs_videos WHERE chat_id=$1 AND topic_id=$2 AND topic_title <> $3",
        chat_id, topic_id, title)
    for r in olds:
        old = r["topic_title"]
        await _run(
            "execute",
            "UPDATE tvs_videos SET topic_title=$4, "
            "hashtags = CASE WHEN $5::text = '' THEN array_remove(hashtags, $6::text) "
            "ELSE array_append(array_remove(array_remove(hashtags, $6::text), $5::text), $5::text) END, "
            "search_text = search_text || ' ' || $7::text "
            "WHERE chat_id=$1 AND topic_id=$2 AND topic_title=$3",
            chat_id, topic_id, old, title, tag, slug(old), words)


async def all_topics():
    return await _run("fetch", "SELECT chat_id, topic_id, title FROM tvs_topics")


async def topic_stats(chat_id):
    return await _run(
        "fetch",
        "SELECT topic_title AS topic, count(*) AS n FROM tvs_videos WHERE chat_id=$1 "
        "GROUP BY topic_title ORDER BY n DESC LIMIT 60", chat_id)


# ---------------- scenes ----------------
async def matching_segments(video_ids, q, per_video=3):
    """Scenes of the given videos that match the search. Returns {video_id: [scene, ...]} best first."""
    tags, terms = parse_query(q)
    if not video_ids or not (tags or terms):
        return {}
    args, conds, rank = [list(video_ids)], [], "0"
    if terms:
        args.append(" & ".join(f"{t}:*" if p else t for t, p in terms))
        conds.append(f"s.tsv @@ to_tsquery('simple', ${len(args)})")
        rank = f"ts_rank(s.tsv, to_tsquery('simple', ${len(args)}))"
    if tags:
        args.append(tags)
        conds.append(f"s.tags @> ${len(args)}::text[]")
    args.append(per_video)
    sql = (
        "SELECT * FROM (SELECT s.video_id, s.seg_no, s.start_sec, s.end_sec, s.transcript_text, s.visual_action, "
        f"row_number() OVER (PARTITION BY s.video_id ORDER BY {rank} DESC, s.start_sec) AS rn "
        "FROM tvs_video_segments s WHERE s.video_id = ANY($1::bigint[]) AND " + " AND ".join(conds) +
        f") t WHERE rn <= ${len(args)} ORDER BY video_id, rn")
    out = {}
    for r in await _run("fetch", sql, *args):
        out.setdefault(r["video_id"], []).append(dict(r))
    return out


_INSERT_SEGMENTS = """
INSERT INTO tvs_video_segments (video_id, seg_no, start_sec, end_sec, transcript_text, visual_action, tags, search_text, source)
SELECT $1, x.seg_no, x.start_sec, x.end_sec, x.transcript_text, x.visual_action,
       COALESCE(string_to_array(NULLIF(x.tags, ''), ' '), '{}'::text[]), x.search_text, x.source
FROM jsonb_to_recordset($2::jsonb) AS x(seg_no int, start_sec int, end_sec int, transcript_text text,
                                        visual_action text, tags text, search_text text, source text)
"""


async def save_segments(video_id, segments, source):
    """Replace all scenes of a video (all or nothing)."""
    payload = json.dumps([{
        "seg_no": i, "start_sec": g["start"], "end_sec": g["end"], "transcript_text": g["speech"],
        "visual_action": g["visual"], "tags": " ".join(g["tags"]),
        "search_text": seg_search_text(g["speech"], g["visual"], g["tags"]), "source": source,
    } for i, g in enumerate(segments)])
    async with pool.acquire() as con:
        async with con.transaction():
            await con.execute("DELETE FROM tvs_video_segments WHERE video_id=$1", video_id)
            if segments:
                await con.execute(_INSERT_SEGMENTS, video_id, payload)


# ---------------- scene-analysis queue ----------------
async def video_row(video_id):
    return await _run("fetchrow", "SELECT v.*, c.title AS chat_title FROM tvs_videos v "
                                  "LEFT JOIN tvs_chats c ON c.chat_id = v.chat_id WHERE v.id=$1", video_id)


async def video_row_by_msg(chat_id, msg_id):
    return await _run("fetchrow", "SELECT * FROM tvs_videos WHERE chat_id=$1 AND msg_id=$2", chat_id, msg_id)


async def video_row_by_fp(fp):
    return await _run("fetchrow", "SELECT * FROM tvs_videos WHERE fp=$1", fp)


async def enqueue_deep(video_ids, requested_by=None, force=False):
    """Queue videos for scene analysis. A video that is already queued/analysed is NOT queued again
    (so no duplicate API calls), unless force=True. Returns how many were queued."""
    ids = list(video_ids)
    if not ids:
        return 0
    if force:
        rows = await _run(
            "fetch",
            "INSERT INTO tvs_deep_jobs (video_id, requested_by) SELECT unnest($1::bigint[]), $2 "
            "ON CONFLICT (video_id) DO UPDATE SET status='pending', attempts=0, error=NULL, "
            "requested_by=EXCLUDED.requested_by, queued_at=now(), finished_at=NULL "
            "WHERE tvs_deep_jobs.status <> 'running' RETURNING video_id", ids, requested_by)
    else:
        rows = await _run(
            "fetch",
            "INSERT INTO tvs_deep_jobs (video_id, requested_by) SELECT unnest($1::bigint[]), $2 "
            "ON CONFLICT (video_id) DO NOTHING RETURNING video_id", ids, requested_by)
    return len(rows)


async def claim_deep_job():
    """Take the oldest pending job (atomic: two workers can never get the same one)."""
    return await _run(
        "fetchrow",
        "UPDATE tvs_deep_jobs SET status='running', attempts=attempts+1, started_at=now(), heartbeat=now() "
        "WHERE video_id = (SELECT video_id FROM tvs_deep_jobs WHERE status='pending' "
        "ORDER BY queued_at, video_id LIMIT 1 FOR UPDATE SKIP LOCKED) "
        "RETURNING video_id, attempts, requested_by")


async def touch_deep_job(video_id):
    await _run("execute", "UPDATE tvs_deep_jobs SET heartbeat=now() WHERE video_id=$1", video_id)


async def finish_deep_job(video_id, status, error=None, mode=None, segments=0):
    await _run(
        "execute",
        "UPDATE tvs_deep_jobs SET status=$2, error=$3, mode=$4, segments=$5, "
        "finished_at = CASE WHEN $2 = 'pending' THEN NULL ELSE now() END WHERE video_id=$1",
        video_id, status, (error or None) and error[:500], mode, segments)


async def requeue_stale_deep_jobs():
    """Jobs left 'running' by a process that died (no heartbeat for 5 minutes) go back to the queue."""
    rows = await _run(
        "fetch",
        "UPDATE tvs_deep_jobs SET status='pending' WHERE status='running' "
        "AND COALESCE(heartbeat, started_at) < now() - interval '5 minutes' RETURNING video_id")
    return len(rows)


async def deep_counts():
    return {r["status"]: r["n"] for r in await _run("fetch", "SELECT status, count(*) AS n FROM tvs_deep_jobs GROUP BY status")}


async def unanalyzed_videos(chat_id, limit):
    rows = await _run(
        "fetch",
        "SELECT v.id FROM tvs_videos v LEFT JOIN tvs_deep_jobs j ON j.video_id = v.id "
        "WHERE v.chat_id=$1 AND v.mime NOT LIKE 'image/%' AND j.video_id IS NULL ORDER BY v.posted_at DESC LIMIT $2", chat_id, limit)
    return [r["id"] for r in rows]


async def set_deep_auto(chat_id, flag):
    """chat_id=None sets it for all chats."""
    if chat_id is None:
        await _run("execute", "UPDATE tvs_chats SET deep_auto=$1", flag)
    else:
        await _run("execute", "UPDATE tvs_chats SET deep_auto=$2 WHERE chat_id=$1", chat_id, flag)


async def deep_auto_chats():
    return {r["chat_id"] for r in await _run("fetch", "SELECT chat_id FROM tvs_chats WHERE deep_auto")}


# ---------------- mirror copies ----------------
async def mirror_map(chat_id, msg_ids):
    rows = await _run("fetch", "SELECT msg_id, copy_id FROM tvs_mirror WHERE chat_id=$1 AND msg_id = ANY($2::bigint[])",
                      chat_id, list(msg_ids))
    return {r["msg_id"]: r["copy_id"] for r in rows}


async def mirror_save(chat_id, msg_id, copy_id):
    await _run("execute", "INSERT INTO tvs_mirror VALUES ($1,$2,$3) ON CONFLICT (chat_id, msg_id) "
                          "DO UPDATE SET copy_id=EXCLUDED.copy_id", chat_id, msg_id, copy_id)


async def mirror_delete(chat_id, msg_id):
    await _run("execute", "DELETE FROM tvs_mirror WHERE chat_id=$1 AND msg_id=$2", chat_id, msg_id)


# ---------------- extras: settings store, filters, backup ----------------
async def kv_get(key, default=None):
    value = await _run("fetchval", "SELECT value FROM tvs_kv WHERE key=$1", key)
    return default if value is None else json.loads(value)


async def kv_set(key, value):
    await _run("execute", "INSERT INTO tvs_kv (key, value) VALUES ($1,$2) "
                          "ON CONFLICT (key) DO UPDATE SET value=EXCLUDED.value", key, json.dumps(value))


async def db_bytes():
    return int(await _run("fetchval", "SELECT pg_database_size(current_database())"))


async def failed_jobs(limit=10):
    return await _run("fetch", "SELECT video_id, error FROM tvs_deep_jobs WHERE status='failed' "
                               "ORDER BY finished_at DESC NULLS LAST LIMIT $1", limit)


async def retry_failed():
    return await _run("fetchval", "WITH u AS (UPDATE tvs_deep_jobs SET status='pending', attempts=0, error=NULL "
                                  "WHERE status='failed' RETURNING 1) SELECT count(*) FROM u")


async def add_tags(video_id, tags):
    await _run("execute", "UPDATE tvs_videos SET hashtags = ARRAY(SELECT DISTINCT x FROM unnest(hashtags || $2::text[]) x), "
                          "search_text = search_text || ' ' || $3::text WHERE id=$1",
               video_id, list(tags), " ".join(tokenize(" ".join(tags))))


async def export_videos(after, limit=1000):
    rows = await _run("fetch", "SELECT id, chat_id, msg_id, title, hashtags, search_text, mime, size, duration, "
                               "posted_at, fp, topic_id, topic_title FROM tvs_videos WHERE id > $1 "
                               "ORDER BY id LIMIT $2", after, limit)
    return [dict(r) for r in rows]


async def export_segments(video_ids):
    rows = await _run("fetch", "SELECT video_id, seg_no, start_sec, end_sec, transcript_text, visual_action, tags, "
                               "source FROM tvs_video_segments WHERE video_id = ANY($1::bigint[]) "
                               "ORDER BY video_id, seg_no", list(video_ids))
    return [dict(r) for r in rows]


# ---------------- removing images ----------------
async def count_images():
    return await _run("fetchval", "SELECT count(*) FROM tvs_videos WHERE mime LIKE 'image/%'")


async def delete_images():
    total = 0
    while True:      # small batches: a free plan has little disk for the change log
        n = await _run("fetchval", "WITH d AS (DELETE FROM tvs_videos WHERE id IN "
                       "(SELECT id FROM tvs_videos WHERE mime LIKE 'image/%' LIMIT 5000) RETURNING 1) "
                       "SELECT count(*) FROM d")
        total += n
        if not n:
            break
    await _run("execute", "UPDATE tvs_chats SET cp_photo=0")
    return total


async def compact():
    """Give the freed space back to the disk. Searches wait while this runs."""
    async with pool.acquire() as con:
        await con.execute("VACUUM FULL ANALYZE tvs_videos", timeout=1800)
