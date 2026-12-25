"""Copy everything from PostgreSQL (DATABASE_URL) into MongoDB (MONGODB_URL).
Run with /migrate. Safe to run again: what is already in MongoDB is not copied twice."""
import asyncpg

import config
import db_mongo as mg
import db_postgres as pg
from db_postgres import clean_dsn

BATCH = 500


async def _pages(con, sql, key):
    """Rows in batches, ordered by a unique integer column."""
    last = 0
    while True:
        rows = await con.fetch(f"{sql} WHERE {key} > $1 ORDER BY {key} LIMIT {BATCH}", last)
        if not rows:
            return
        yield rows
        last = rows[-1][key]


async def _copy_videos(con, progress):
    ids, total = {}, 0          # old Postgres id -> MongoDB id
    async for rows in _pages(con, "SELECT * FROM tvs_videos", "id"):
        found = await mg.d.tvs_videos.find(
            {"$or": [{"fp": {"$in": [r["fp"] for r in rows if r["fp"]]}},
                     {"$or": [{"chat_id": r["chat_id"], "msg_id": r["msg_id"]} for r in rows]}]},
            {"chat_id": 1, "msg_id": 1, "fp": 1}).to_list()
        by_msg = {(v["chat_id"], v["msg_id"]): v["_id"] for v in found}
        by_fp = {v["fp"]: v["_id"] for v in found}
        new = []
        for r in rows:
            have = by_msg.get((r["chat_id"], r["msg_id"]), by_fp.get(r["fp"]))
            if have is None:
                new.append(r)
            else:
                ids[r["id"]] = have
        if new:
            docs = []
            for new_id, r in zip(await mg._next_ids(len(new)), new):
                v = dict(r)
                v["fp"] = v["fp"] or mg.make_fp(v["title"], v["size"])
                docs.append({"_id": new_id, **mg._doc(v)})
                ids[r["id"]] = new_id
            await mg.d.tvs_videos.insert_many(docs, ordered=False)
        total += len(rows)
        if total % 5000 == 0:
            await progress(f"{total} videos copied...")
    return ids


async def _copy_segments(con, ids):
    done = set(await mg.d.tvs_segments.distinct("video_id"))
    total = 0
    async for rows in _pages(con, "SELECT * FROM tvs_video_segments", "id"):
        docs = []
        for r in rows:
            vid = ids.get(r["video_id"])
            if vid is None or vid in done:
                continue
            doc = {k: r[k] for k in ("seg_no", "start_sec", "end_sec", "transcript_text",
                                     "visual_action", "source")}
            doc.update(_id=f"pg{r['id']}", video_id=vid, tags=list(r["tags"]),
                       words=sorted(set(r["search_text"].split())))
            docs.append(doc)
        if docs:
            # "done" is read once, so a video split over two batches is copied whole
            await mg.d.tvs_segments.insert_many(docs, ordered=False)
            total += len(docs)
    return total


async def run(progress):
    """Returns a short summary. progress(text) is awaited now and then."""
    if not (config.DATABASE_URL.startswith("postgres") and config.MONGODB_URL):
        return "Set both DATABASE_URL (Neon) and MONGODB_URL, then send /migrate again."
    con = await asyncpg.connect(clean_dsn(config.DATABASE_URL), statement_cache_size=0)
    try:
        for r in await con.fetch("SELECT * FROM tvs_chats"):
            await mg.d.tvs_chats.update_one(
                {"_id": r["chat_id"]},
                {"$set": {k: r[k] for k in ("title", "added_at", "deep_auto")},
                 "$max": {"cp_video": r["cp_video"], "cp_doc": r["cp_doc"]},
                 "$setOnInsert": {"indexing": False}},
                upsert=True)
        for r in await con.fetch("SELECT * FROM tvs_topics"):
            await mg.set_topic(r["chat_id"], r["topic_id"], r["title"])
        for r in await con.fetch("SELECT * FROM tvs_users"):
            await mg.set_grid(r["user_id"], r["grid"])
        ids = await _copy_videos(con, progress)
        await progress(f"{len(ids)} videos done. Copying scenes...")
        segments = await _copy_segments(con, ids)
        jobs = 0
        async for rows in _pages(con, "SELECT * FROM tvs_deep_jobs", "video_id"):
            for r in rows:
                vid = ids.get(r["video_id"])
                if vid is None:
                    continue
                doc = dict(r)
                doc["video_id"] = vid
                if doc["status"] == "running":
                    doc["status"] = "pending"
                await mg.d.tvs_jobs.update_one({"_id": vid}, {"$setOnInsert": doc}, upsert=True)
                jobs += 1
        if await con.fetchval("SELECT to_regclass('tvs_mirror')"):
            for r in await con.fetch("SELECT * FROM tvs_mirror"):
                await mg.mirror_save(r["chat_id"], r["msg_id"], r["copy_id"])
    finally:
        await con.close()
    return f"Migration done: {len(ids)} videos, {segments} scenes, {jobs} scene jobs."


async def _batches(coll):
    """MongoDB documents with integer _id, in batches."""
    last = 0
    while True:
        docs = await coll.find({"_id": {"$gt": last}}).sort("_id", 1).limit(BATCH).to_list()
        if not docs:
            return
        yield docs
        last = docs[-1]["_id"]


def _insert(table, columns):
    marks = ",".join(f"${i + 1}" for i in range(len(columns)))
    return f"INSERT INTO {table} ({','.join(columns)}) VALUES ({marks}) ON CONFLICT DO NOTHING"


async def to_postgres(progress):
    """MongoDB -> DATABASE_URL, keeping video ids so favorites and tags stay attached.
    Safe to run again. Returns a short summary."""
    if not (config.DATABASE_URL.startswith("postgres") and config.MONGODB_URL):
        return "Set DATABASE_URL (the new PostgreSQL) and keep MONGODB_URL, then send /migrate back again."
    await pg.init()

    async def many(table, columns, rows):
        if rows:
            await pg.pool.executemany(_insert(table, columns), rows)

    chats = await mg.d.tvs_chats.find().to_list()
    await many("tvs_chats", ["chat_id", "title", "added_at", "deep_auto", "cp_video", "cp_doc", "cp_photo"],
               [(c["_id"], c["title"], c.get("added_at") or mg._now(), c.get("deep_auto", False),
                 c.get("cp_video", 0), c.get("cp_doc", 0), c.get("cp_photo", 0)) for c in chats])

    cols = ["id", "chat_id", "msg_id", "title", "hashtags", "search_text", "mime", "size", "duration",
            "posted_at", "fp", "topic_id", "topic_title"]
    copied, skipped = set(), 0
    async for docs in _batches(mg.d.tvs_videos):
        rows = []
        for v in docs:
            v = dict(v, id=v["_id"], search_text=" ".join(v.get("words", [])))
            rows.append(tuple(v.get(c) for c in cols))
        await many("tvs_videos", cols, rows)
        there = await pg.pool.fetch("SELECT id, chat_id, msg_id FROM tvs_videos WHERE id = ANY($1::bigint[])",
                                    [v["_id"] for v in docs])
        match = {(r["id"], r["chat_id"], r["msg_id"]) for r in there}
        ok = {v["_id"] for v in docs if (v["_id"], v["chat_id"], v["msg_id"]) in match}
        copied |= ok
        skipped += len(docs) - len(ok)
        if len(copied) % 10000 < BATCH:
            await progress(f"{len(copied)} files copied...")
    await pg.pool.execute("SELECT setval(pg_get_serial_sequence('tvs_videos','id'), "
                          "(SELECT COALESCE(MAX(id), 1) FROM tvs_videos))")

    await progress(f"{len(copied)} files done. Copying the rest...")
    seg_cols = ["video_id", "seg_no", "start_sec", "end_sec", "transcript_text", "visual_action", "tags",
                "search_text", "source"]
    rows, scenes = [], 0
    async for s in mg.d.tvs_segments.find():
        if s["video_id"] not in copied:
            continue
        s["search_text"] = " ".join(s.get("words", []))
        rows.append(tuple(s.get(c) for c in seg_cols))
        scenes += 1
        if len(rows) >= BATCH:
            await many("tvs_video_segments", seg_cols, rows)
            rows = []
    await many("tvs_video_segments", seg_cols, rows)

    job_cols = ["video_id", "status", "attempts", "error", "mode", "segments", "requested_by", "queued_at",
                "started_at", "heartbeat", "finished_at"]
    async for docs in _batches(mg.d.tvs_jobs):
        rows = []
        for j in docs:
            j = dict(j, video_id=j["_id"], attempts=j.get("attempts", 0), segments=j.get("segments") or 0)
            if j["status"] == "running":
                j["status"] = "pending"
            if j["video_id"] in copied:
                rows.append(tuple(j.get(c) for c in job_cols))
        await many("tvs_deep_jobs", job_cols, rows)

    await many("tvs_topics", ["chat_id", "topic_id", "title"],
               [(t["chat_id"], t["topic_id"], t["title"]) for t in await mg.d.tvs_topics.find().to_list()])
    await many("tvs_users", ["user_id", "grid"],
               [(u["_id"], u.get("grid", False)) for u in await mg.d.tvs_users.find().to_list()])
    for r in await mg.d.tvs_mirror.find().to_list():      # so nothing is forwarded a second time
        await pg.mirror_save(int(r["_id"].split(":")[0]), r["msg_id"], r["copy_id"])
    for r in await mg.d.tvs_kv.find().to_list():
        await pg.kv_set(r["_id"], r["value"])
    await pg.pool.close()
    note = f" {skipped} skipped as duplicates." if skipped else ""
    return (f"Migration done: {len(copied)} files, {scenes} scenes.{note}\n"
            "Now remove MONGODB_URL in Render and set STORAGE_LIMIT_MB=1024.")


async def _main():
    async def show(text):
        print(text, flush=True)

    await mg.init()
    await show(await run(show))


if __name__ == "__main__":
    import asyncio
    asyncio.run(_main())
