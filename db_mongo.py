"""MongoDB storage with the same functions as db_postgres.py. Collections are prefixed with tvs_."""
import logging
import re
from datetime import datetime, timedelta, timezone

from pymongo import ASCENDING, DESCENDING, AsyncMongoClient, ReturnDocument
from pymongo.errors import BulkWriteError, DuplicateKeyError

import config
from utils import make_fp, parse_query, seg_search_text, slug, split_image_query, tokenize

log = logging.getLogger("db")
client = None
d = None


def _now():
    return datetime.now(timezone.utc)


def _row(doc):
    if doc is None:
        return None
    doc = dict(doc)
    doc["id"] = doc.pop("_id")
    return doc


async def init():
    global client, d
    client = AsyncMongoClient(config.MONGODB_URL, tz_aware=True, serverSelectionTimeoutMS=30000)
    d = client.get_default_database(default="tvs_bot")
    await client.admin.command("ping")
    try:
        await d.tvs_videos.create_index([("chat_id", 1), ("msg_id", 1)], unique=True)
        await d.tvs_videos.create_index("fp", unique=True)
        await d.tvs_videos.create_index([("chat_id", 1), ("topic_id", 1)])
        await d.tvs_videos.create_index([("posted_at", -1), ("_id", -1)])
        await d.tvs_videos.create_index([("words", 1), ("posted_at", -1)])
        await d.tvs_videos.create_index("hashtags")
        await d.tvs_segments.create_index("video_id")
        await d.tvs_segments.create_index("words")
        await d.tvs_segments.create_index("tags")
        await d.tvs_jobs.create_index([("status", 1), ("queued_at", 1)])
    except Exception as exc:  # noqa: BLE001 - a full database must still start, to be read
        log.warning("Could not create indexes: %s", exc)
    log.info("Database ready (MongoDB)")


async def _next_ids(n):
    doc = await d.tvs_counters.find_one_and_update(
        {"_id": "video"}, {"$inc": {"n": n}}, upsert=True, return_document=ReturnDocument.AFTER)
    return range(doc["n"] - n + 1, doc["n"] + 1)


# ---------------- chats ----------------
async def add_chat(chat_id, title):
    await d.tvs_chats.update_one(
        {"_id": chat_id},
        {"$set": {"title": title},
         "$setOnInsert": {"added_at": _now(), "cp_video": 0, "cp_doc": 0, "cp_photo": 0, "indexing": False, "deep_auto": False}},
        upsert=True)


async def _delete_videos(query):
    ids = [v["_id"] for v in await d.tvs_videos.find(query, {"_id": 1}).to_list()]
    if ids:
        await d.tvs_segments.delete_many({"video_id": {"$in": ids}})
        await d.tvs_jobs.delete_many({"_id": {"$in": ids}})
        await d.tvs_videos.delete_many({"_id": {"$in": ids}})
    return len(ids)


async def remove_chat(chat_id):
    deleted = await _delete_videos({"chat_id": chat_id})
    await d.tvs_chats.delete_one({"_id": chat_id})
    return deleted


async def list_chats():
    out = []
    for c in await d.tvs_chats.find().sort("added_at", ASCENDING).to_list():
        out.append({"chat_id": c["_id"], "title": c["title"], "indexing": c.get("indexing", False),
                    "videos": await d.tvs_videos.count_documents({"chat_id": c["_id"]})})
    return out


async def chat_ids():
    return set(await d.tvs_chats.distinct("_id"))


async def orphan_chats():
    return list(set(await d.tvs_videos.distinct("chat_id")) - await chat_ids())


async def sample_msg_ids(chat_id, n=5):
    cur = d.tvs_videos.find({"chat_id": chat_id}).sort("_id", DESCENDING).limit(n)
    return [v["msg_id"] for v in await cur.to_list()]


async def apply_chat_title(chat_id, title, old_title=None):
    tag, words = slug(title), tokenize(title)
    if not tag:
        return 0
    old_tag = slug(old_title) if old_title else ""
    if old_tag and old_tag != tag:
        await d.tvs_videos.update_many({"chat_id": chat_id}, {"$pull": {"hashtags": old_tag}})
    res = await d.tvs_videos.update_many(
        {"chat_id": chat_id, "hashtags": {"$ne": tag}},
        {"$addToSet": {"hashtags": tag, "words": {"$each": words}}})
    return res.modified_count


async def dedupe():
    return 0    # the unique index on fp never lets duplicates in


# ---------------- indexing progress ----------------
async def get_checkpoints(chat_id):
    c = await d.tvs_chats.find_one({"_id": chat_id}) or {}
    return {"cp_video": c.get("cp_video", 0), "cp_doc": c.get("cp_doc", 0), "cp_photo": c.get("cp_photo", 0)}


async def set_checkpoint(chat_id, column, value):
    if column not in ("cp_video", "cp_doc", "cp_photo"):
        raise ValueError(column)
    await d.tvs_chats.update_one({"_id": chat_id}, {"$set": {column: value}})


async def reset_checkpoints(chat_id):
    await d.tvs_chats.update_one({"_id": chat_id}, {"$set": {"cp_video": 0, "cp_doc": 0, "cp_photo": 0}})


async def set_indexing(chat_id, flag):
    await d.tvs_chats.update_one({"_id": chat_id}, {"$set": {"indexing": flag}})


async def indexing_chats():
    return [c["_id"] for c in await d.tvs_chats.find({"indexing": True}).sort("added_at", 1).to_list()]


# ---------------- videos ----------------
def _doc(v):
    return {"chat_id": v["chat_id"], "msg_id": v["msg_id"], "title": v["title"], "hashtags": list(v["hashtags"]),
            "words": sorted(set(v["search_text"].split())), "mime": v["mime"], "size": v["size"],
            "duration": v["duration"], "posted_at": v["posted_at"], "fp": v["fp"],
            "topic_id": v.get("topic_id"), "topic_title": v.get("topic_title") or ""}


async def add_videos(rows, update=False):
    if not rows:
        return 0
    if not update:
        docs = [{"_id": i, **_doc(v)} for i, v in zip(await _next_ids(len(rows)), rows)]
        try:
            await d.tvs_videos.insert_many(docs, ordered=False)
        except BulkWriteError as exc:
            if any(e["code"] != 11000 for e in exc.details["writeErrors"]):
                raise
            return exc.details["nInserted"]
        return len(docs)
    new = 0
    for v in rows:
        key = {"chat_id": v["chat_id"], "msg_id": v["msg_id"]}
        fields = _doc(v)
        posted = fields.pop("posted_at")
        try:
            if (await d.tvs_videos.update_one(key, {"$set": fields})).matched_count:
                continue
            await d.tvs_videos.insert_one({"_id": (await _next_ids(1))[0], **fields, "posted_at": posted})
            new += 1
        except DuplicateKeyError:
            await _delete_videos(key)       # same title+size as another video: this one is the duplicate
    return new


async def delete_by_ids(video_ids):
    if video_ids:
        await _delete_videos({"_id": {"$in": list(video_ids)}})


async def delete_messages(chat_id, msg_ids):
    if msg_ids:
        await _delete_videos({"chat_id": chat_id, "msg_id": {"$in": list(msg_ids)}})


def _word_conds(terms):
    return [{"words": {"$regex": "^" + re.escape(t)} if prefix else t} for t, prefix in terms]


def _filter_conds(f):
    out = []
    for key, field, op in (("min_dur", "duration", "$gte"), ("max_dur", "duration", "$lte"),
                           ("min_size", "size", "$gte"), ("max_size", "size", "$lte"),
                           ("after", "posted_at", "$gte"), ("before", "posted_at", "$lt"),
                           ("exclude_id", "_id", "$ne")):
        if f.get(key) is not None:
            out.append({field: {op: f[key]}})
    if f.get("chat_id") is not None:
        out.append({"chat_id": f["chat_id"]})
    if f.get("ids") is not None:
        out.append({"_id": {"$in": f["ids"]}})
    for word in f.get("topic") or []:
        out.append({"topic_title": {"$regex": re.escape(word), "$options": "i"}})
    if f.get("any_words"):
        out.append({"words": {"$in": f["any_words"]}})
    return out


async def search(q, limit, offset, f=None):
    images, q = split_image_query(q)
    tags, terms = parse_query(q)
    is_image = re.compile("^image/")
    where = [{"mime": is_image if images else {"$not": is_image}}]
    if terms:
        ids = await d.tvs_segments.distinct("video_id", {"$and": _word_conds(terms)})
        where.append({"$or": [{"$and": _word_conds(terms)}, {"_id": {"$in": ids}}]})
    if tags:
        ids = await d.tvs_segments.distinct("video_id", {"tags": {"$all": tags}})
        where.append({"$or": [{"hashtags": {"$all": tags}}, {"_id": {"$in": ids}}]})
    f = f or {}
    where += _filter_conds(f)
    if f.get("random"):
        cur = await d.tvs_videos.aggregate([{"$match": {"$and": where}}, {"$sample": {"size": limit}}])
    else:
        cur = (d.tvs_videos.find({"$and": where})
               .sort([("posted_at", -1), ("_id", -1)]).skip(offset).limit(limit + 1))
    rows = [_row(v) for v in await cur.to_list()]
    titles = {c["_id"]: c["title"] for c in await d.tvs_chats.find().to_list()}
    for r in rows:
        r["chat_title"] = titles.get(r["chat_id"])
    return rows[:limit], len(rows) > limit


async def stats():
    cur = await d.tvs_videos.aggregate([{"$group": {"_id": None, "bytes": {"$sum": "$size"}}}])
    total = await cur.to_list()
    return {"videos": await d.tvs_videos.count_documents({}), "bytes": total[0]["bytes"] if total else 0,
            "chats": await d.tvs_chats.count_documents({})}


# ---------------- view mode, topics, mirror ----------------
async def get_grid(user_id):
    return bool((await d.tvs_users.find_one({"_id": user_id}) or {}).get("grid"))


async def set_grid(user_id, grid):
    await d.tvs_users.update_one({"_id": user_id}, {"$set": {"grid": grid}}, upsert=True)


async def set_topic(chat_id, topic_id, title):
    await d.tvs_topics.update_one({"_id": f"{chat_id}:{topic_id}"},
                                  {"$set": {"chat_id": chat_id, "topic_id": topic_id, "title": title}}, upsert=True)


async def all_topics():
    return await d.tvs_topics.find().to_list()


async def apply_topic_title(chat_id, topic_id, title):
    if not title:
        return
    base = {"chat_id": chat_id, "topic_id": topic_id}
    for old in await d.tvs_videos.distinct("topic_title", base):
        if old == title:
            continue
        query = {**base, "topic_title": old}
        ids = [v["_id"] for v in await d.tvs_videos.find(query, {"_id": 1}).to_list()]
        match = {"_id": {"$in": ids}}
        if slug(old):
            await d.tvs_videos.update_many(match, {"$pull": {"hashtags": slug(old)}})
        add = {"words": {"$each": tokenize(title)}}
        if slug(title):
            add["hashtags"] = slug(title)
        await d.tvs_videos.update_many(match, {"$set": {"topic_title": title}, "$addToSet": add})


async def topic_stats(chat_id):
    cur = await d.tvs_videos.aggregate([
        {"$match": {"chat_id": chat_id}}, {"$group": {"_id": "$topic_title", "n": {"$sum": 1}}},
        {"$sort": {"n": -1}}, {"$limit": 60}])
    return [{"topic": r["_id"], "n": r["n"]} for r in await cur.to_list()]


async def mirror_map(chat_id, msg_ids):
    cur = d.tvs_mirror.find({"_id": {"$in": [f"{chat_id}:{i}" for i in msg_ids]}})
    return {r["msg_id"]: r["copy_id"] for r in await cur.to_list()}


async def mirror_save(chat_id, msg_id, copy_id):
    await d.tvs_mirror.update_one({"_id": f"{chat_id}:{msg_id}"},
                                  {"$set": {"msg_id": msg_id, "copy_id": copy_id}}, upsert=True)


async def mirror_delete(chat_id, msg_id):
    await d.tvs_mirror.delete_one({"_id": f"{chat_id}:{msg_id}"})


# ---------------- scenes ----------------
async def matching_segments(video_ids, q, per_video=3):
    tags, terms = parse_query(q)
    if not video_ids or not (tags or terms):
        return {}
    conds = [{"video_id": {"$in": list(video_ids)}}] + _word_conds(terms)
    if tags:
        conds.append({"tags": {"$all": tags}})
    out = {}
    for s in await d.tvs_segments.find({"$and": conds}).sort([("video_id", 1), ("start_sec", 1)]).to_list():
        found = out.setdefault(s["video_id"], [])
        if len(found) < per_video:
            found.append(s)
    return out


async def save_segments(video_id, segments, source):
    await d.tvs_segments.delete_many({"video_id": video_id})
    if segments:
        await d.tvs_segments.insert_many([{
            "video_id": video_id, "seg_no": i, "start_sec": g["start"], "end_sec": g["end"],
            "transcript_text": g["speech"], "visual_action": g["visual"], "tags": list(g["tags"]),
            "words": sorted(set(seg_search_text(g["speech"], g["visual"], g["tags"]).split())), "source": source,
        } for i, g in enumerate(segments)])


# ---------------- scene-analysis queue ----------------
async def _video(query):
    row = _row(await d.tvs_videos.find_one(query))
    if row:
        row["chat_title"] = (await d.tvs_chats.find_one({"_id": row["chat_id"]}) or {}).get("title")
    return row


async def video_row(video_id):
    return await _video({"_id": video_id})


async def video_row_by_msg(chat_id, msg_id):
    return await _video({"chat_id": chat_id, "msg_id": msg_id})


async def video_row_by_fp(fp):
    return await _video({"fp": fp})


async def enqueue_deep(video_ids, requested_by=None, force=False):
    queued = 0
    for vid in list(video_ids):
        fresh = {"video_id": vid, "status": "pending", "attempts": 0, "error": None,
                 "requested_by": requested_by, "queued_at": _now(), "finished_at": None}
        try:
            if force:       # a running job makes the upsert collide on _id, so it is left alone
                await d.tvs_jobs.update_one({"_id": vid, "status": {"$ne": "running"}}, {"$set": fresh}, upsert=True)
            else:
                await d.tvs_jobs.insert_one({"_id": vid, **fresh})
            queued += 1
        except DuplicateKeyError:
            pass
    return queued


async def claim_deep_job():
    return await d.tvs_jobs.find_one_and_update(
        {"status": "pending"},
        {"$set": {"status": "running", "started_at": _now(), "heartbeat": _now()}, "$inc": {"attempts": 1}},
        sort=[("queued_at", 1), ("_id", 1)], return_document=ReturnDocument.AFTER)


async def touch_deep_job(video_id):
    await d.tvs_jobs.update_one({"_id": video_id}, {"$set": {"heartbeat": _now()}})


async def finish_deep_job(video_id, status, error=None, mode=None, segments=0):
    await d.tvs_jobs.update_one({"_id": video_id}, {"$set": {
        "status": status, "error": error[:500] if error else None, "mode": mode, "segments": segments,
        "finished_at": None if status == "pending" else _now()}})


async def requeue_stale_deep_jobs():
    res = await d.tvs_jobs.update_many(
        {"status": "running", "heartbeat": {"$lt": _now() - timedelta(minutes=5)}}, {"$set": {"status": "pending"}})
    return res.modified_count


async def deep_counts():
    cur = await d.tvs_jobs.aggregate([{"$group": {"_id": "$status", "n": {"$sum": 1}}}])
    return {r["_id"]: r["n"] for r in await cur.to_list()}


async def unanalyzed_videos(chat_id, limit):
    cur = await d.tvs_videos.aggregate([
        {"$match": {"chat_id": chat_id, "mime": {"$not": re.compile("^image/")}}}, {"$sort": {"posted_at": -1}},
        {"$lookup": {"from": "tvs_jobs", "localField": "_id", "foreignField": "_id", "as": "job"}},
        {"$match": {"job": []}}, {"$limit": limit}, {"$project": {"_id": 1}}])
    return [r["_id"] for r in await cur.to_list()]


async def set_deep_auto(chat_id, flag):
    await d.tvs_chats.update_many({} if chat_id is None else {"_id": chat_id}, {"$set": {"deep_auto": flag}})


async def deep_auto_chats():
    return set(await d.tvs_chats.distinct("_id", {"deep_auto": True}))


# ---------------- extras: settings store, filters, backup ----------------
async def kv_get(key, default=None):
    doc = await d.tvs_kv.find_one({"_id": key})
    return default if doc is None else doc["value"]


async def kv_set(key, value):
    await d.tvs_kv.update_one({"_id": key}, {"$set": {"value": value}}, upsert=True)


async def db_bytes():
    s = await d.command("dbStats")
    return int(s.get("dataSize", 0) + s.get("indexSize", 0))


async def failed_jobs(limit=10):
    return await d.tvs_jobs.find({"status": "failed"}).sort("finished_at", -1).limit(limit).to_list()


async def retry_failed():
    res = await d.tvs_jobs.update_many({"status": "failed"},
                                       {"$set": {"status": "pending", "attempts": 0, "error": None}})
    return res.modified_count


async def add_tags(video_id, tags):
    await d.tvs_videos.update_one({"_id": video_id}, {"$addToSet": {
        "hashtags": {"$each": list(tags)}, "words": {"$each": tokenize(" ".join(tags))}}})


async def export_videos(after, limit=1000):
    out = []
    for v in await d.tvs_videos.find({"_id": {"$gt": after}}).sort("_id", 1).limit(limit).to_list():
        row = _row(v)
        row["search_text"] = " ".join(row.pop("words", []))
        out.append(row)
    return out


async def export_segments(video_ids):
    cur = d.tvs_segments.find({"video_id": {"$in": list(video_ids)}}, {"_id": 0, "words": 0})
    return await cur.sort([("video_id", 1), ("seg_no", 1)]).to_list()


# ---------------- removing images ----------------
async def count_images():
    return await d.tvs_videos.count_documents({"mime": {"$regex": "^image/"}})


async def delete_images():
    total = 0
    while True:
        rows = await d.tvs_videos.find({"mime": {"$regex": "^image/"}}, {"_id": 1}).limit(5000).to_list()
        if not rows:
            break
        total += await _delete_videos({"_id": {"$in": [r["_id"] for r in rows]}})
    await d.tvs_chats.update_many({}, {"$set": {"cp_photo": 0}})
    return total


async def compact():
    pass
