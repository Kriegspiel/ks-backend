"""A single ordered consumer. The service runs these synchronous operations on a worker thread."""

from collections import Counter, defaultdict
from datetime import datetime, UTC, timedelta
from hashlib import sha256
from itertools import batched
from pathlib import Path
from bson import BSON, ObjectId
from pymongo import UpdateOne
from pymongo.read_concern import ReadConcern
from pymongo.write_concern import WriteConcern
import structlog

from app.achievements.source import PROJECTION
from app.achievements.ratings import history, recover
from app.achievements.evidence import facts
from app.achievements.rules import apply_game

log = structlog.get_logger("achievements")
ORDER = [("at", 1), ("_id", 1)]
META = {"_id": "publication"}


def indexes(db):
    db.achievement_jobs.create_index([("status", 1), *ORDER])
    db.achievement_jobs.create_index(ORDER)
    db.achievement_progress.create_index([("g", 1), ("player", 1)], unique=True)
    db.achievement_opponents.create_index([("g", 1), ("player", 1), ("opponent", 1)], unique=True)
    db.achievement_awards.create_index([("g", 1), ("badge", 1), ("level", 1), ("player", 1)], unique=True)
    db.achievement_awards.create_index([("g", 1), ("game", 1)])
    db.achievement_awards.create_index([("g", 1), ("player", 1), ("badge", 1), ("level", 1)])
    db.achievement_rarity.create_index([("g", 1), ("badge", 1)], unique=True)
    db.achievement_jobs.update_one(META, {"$setOnInsert": {"epoch": 0, "members": []}}, upsert=True)


# Exact controlled identity registry. Names and account roles can change over time.
CONTROLLED = frozenset(Path(__file__).with_name("controlled.txt").read_text().splitlines())


def eligible(uid, role):
    return role in ("user", "admin", "bot") and sha256(uid.encode()).hexdigest() not in CONTROLLED


def accounts(db):
    roles = {
        str(row["_id"]): row.get("role", "user")
        for row in db.users.find({"role": {"$in": ["user", "admin", "bot"]}}, {"role": 1})
    }
    return {uid for uid, role in roles.items() if eligible(uid, role)}, {k for k, v in roles.items() if v == "bot"}


def distribution(players, members):
    # A histogram of highest levels is bounded by the number of players, even for very old badges.
    result = defaultdict(Counter)
    for uid in members:
        for badge, level in players[uid].get("levels", {}).items():
            result[badge][str(level)] += 1
    return result


def document(g, uid, p):
    return {"g": g, "player": uid, "state": p, "levels": p.get("levels", {})}


def write_many(collection, rows):
    for chunk in batched(rows, 1000):
        collection.insert_many(list(chunk))


def fold(db, target=None, observe=None):
    """Evaluate a generation in isolation. A missing target makes this a read-only dry run."""
    roles, bots = accounts(db)
    players, pairs = {}, {}
    audit = Counter()
    digest = sha256()
    buffer = []
    last = None
    times = history(db)
    jobs = db.achievement_jobs.find({"status": "done"}, {"evidence": 1}).sort(ORDER)
    for job in jobs:
        f = job["evidence"]
        recover(f, times)
        awards, rated = apply_game(f, players, pairs, bots)
        last = [f["at"], f["game"]]
        audit.update(f["issues"])
        audit["games"] += 1
        audit["awards"] += len(awards)
        audit["unknown_elo"] += int(not rated)
        audit["without_awards"] += int(not awards)
        for row in awards:
            if observe:
                observe(row)
            digest.update(BSON.encode(row))
            if target:
                buffer.append({**row, "g": target})
        if len(buffer) >= 1000:
            write_many(db.achievement_awards, buffer)
            buffer.clear()
    members = sorted(roles.intersection(players))
    histogram = distribution(players, members)
    for record in (players, {f"{a}/{b}": p for (a, b), p in pairs.items()}, histogram):
        for k in sorted(record):
            digest.update(BSON.encode({k: dict(record[k])}))
    if target:
        write_many(db.achievement_awards, buffer)
        write_many(db.achievement_progress, (document(target, uid, p) for uid, p in players.items()))
        write_many(
            db.achievement_opponents, ({"g": target, "player": a, "opponent": b, "state": p} for (a, b), p in pairs.items())
        )
        write_many(db.achievement_rarity, ({"g": target, "badge": c, "hist": dict(h)} for c, h in histogram.items()))
    return {"members": members, "last": last, "audit": dict(audit), "digest": digest.hexdigest()}


def publish(db, expected=None):
    meta = db.achievement_jobs.find_one(META)
    generation = ObjectId()
    report = fold(db, generation)
    if expected is not None and expected != report:
        raise RuntimeError("Replay changed during verification")
    if db.achievement_awards.count_documents({"g": generation}) != report["audit"].get("awards", 0):
        raise RuntimeError("Incomplete achievement generation")
    saved = db.achievement_jobs.update_one(
        {**META, "epoch": meta["epoch"]},
        {
            "$set": {**report, "active": generation, "previous": meta.get("active"), "published": datetime.now(UTC)},
            "$unset": {"rebuild": 1},
            "$inc": {"epoch": 1},
        },
    )
    if not saved.matched_count:
        raise RuntimeError("Concurrent achievement update, retry replay")
    log.info("achievements_published", **report["audit"], members=len(report["members"]), generation=str(generation))
    return report


def archive_rows(db, ids):
    return db.game_archives.aggregate([{"$match": {"_id": {"$in": ids}}}, {"$project": PROJECTION}])


def backfill(db, stopping):
    """Restart from durable per-game evidence. Scan IDs, since codes can predate completion by days."""
    existing = set(db.achievement_jobs.distinct("_id", {"status": {"$exists": True}}))
    missing = [r["_id"] for r in db.game_archives.find({}, {"_id": 1}).hint("_id_") if r["_id"] not in existing]
    if missing:
        db.achievement_jobs.update_one(META, {"$set": {"rebuild": True}})
    for ids in batched(missing, 50):
        if stopping.is_set():
            return
        operations = []
        for row in archive_rows(db, list(ids)):
            f = facts(row)
            operations.append(
                UpdateOne(
                    {"_id": row["_id"]},
                    {"$setOnInsert": {"evidence": f, "at": f["at"], "status": "done", "live": False}},
                    upsert=True,
                )
            )
        if operations:
            db.achievement_jobs.bulk_write(operations, ordered=False)
    meta = db.achievement_jobs.find_one(META)
    if meta.get("rebuild") or not meta.get("active"):
        publish(db, fold(db))


def transact(db, fn):
    with db.client.start_session() as session:
        return session.with_transaction(
            fn, read_concern=ReadConcern("snapshot"), write_concern=WriteConcern(w="majority", j=True)
        )


def root_update(db, session, meta, values):
    result = db.achievement_jobs.update_one(
        {**META, "epoch": meta["epoch"]}, {"$inc": {"epoch": 1}, "$set": values}, session=session
    )
    if not result.matched_count:
        raise RuntimeError("Lost publication fence")


def sync_members(db, force=False):
    """Guest registration retains the user ID and admits all earlier levels exactly once."""
    roles, _ = accounts(db)
    meta = db.achievement_jobs.find_one(META)
    g = meta["active"]
    members = sorted(roles.intersection(db.achievement_progress.distinct("player", {"g": g})))
    if not force and members == meta["members"]:
        return

    def refresh(s):
        players = {r["player"]: r for r in db.achievement_progress.find({"g": g}, {"player": 1, "levels": 1}, session=s)}
        histogram = distribution(players, members)
        db.achievement_rarity.delete_many({"g": g}, session=s)
        if histogram:
            db.achievement_rarity.insert_many([{"g": g, "badge": k, "hist": dict(v)} for k, v in histogram.items()], session=s)
        root_update(db, s, meta, {"members": members})

    transact(db, refresh)


def complete(db, job, f, session):
    # Callbacks may be replayed on conflict. All mutable progress is read inside the transaction.
    meta = db.achievement_jobs.find_one(META, session=session)
    g = meta["active"]
    current = db.achievement_jobs.find_one(
        {"_id": job["_id"], "status": "pending", "attempts": job.get("attempts")}, session=session
    )
    if not current:
        return
    if meta["last"] and [f["at"], f["game"]] < meta["last"]:
        # A previously interrupted finish can arrive out of order. Reconcile from cached evidence.
        db.achievement_jobs.update_one(
            {"_id": job["_id"]}, {"$set": {"status": "done", "evidence": f, "live": False}}, session=session
        )
        root_update(db, session, meta, {"rebuild": True})
        return
    ids = f["players"]
    query = {"g": g, "player": {"$in": ids}}
    players = {r["player"]: r["state"] for r in db.achievement_progress.find(query, session=session)}
    pairs = {
        (r["player"], r["opponent"]): r["state"]
        for r in db.achievement_opponents.find({**query, "opponent": {"$in": ids}}, session=session)
    }
    members = set(meta["members"])
    roles = {
        str(u["_id"]): u.get("role")
        for u in db.users.find({"_id": {"$in": [ObjectId(i) for i in ids]}}, {"role": 1}, session=session)
    }
    before = distribution(players, members.intersection(players))
    awards, _ = apply_game(f, players, pairs, {uid for uid in ids if roles.get(uid) == "bot"})
    members.update(uid for uid in ids if eligible(uid, roles.get(uid)))
    after = distribution(players, members.intersection(players))
    for uid, p in players.items():
        db.achievement_progress.replace_one({"g": g, "player": uid}, document(g, uid, p), upsert=True, session=session)
    for (a, b), data in pairs.items():
        key = {"g": g, "player": a, "opponent": b}
        db.achievement_opponents.replace_one(key, {**key, "state": data}, upsert=True, session=session)
    if awards:
        db.achievement_awards.insert_many([{**a, "g": g} for a in awards], session=session)
    for code in after.keys() | before.keys():
        delta = after[code]
        delta.subtract(before[code])
        inc = {"hist." + k: v for k, v in delta.items() if v}
        if inc:
            db.achievement_rarity.update_one({"g": g, "badge": code}, {"$inc": inc}, upsert=True, session=session)
    db.achievement_jobs.update_one(
        {"_id": job["_id"]}, {"$set": {"status": "done", "evidence": f}, "$unset": {"failure": 1, "until": 1}}, session=session
    )
    root_update(db, session, meta, {"last": [f["at"], f["game"]], "members": sorted(members)})


def consume(db):
    meta = db.achievement_jobs.find_one(META)
    if meta.get("rebuild"):
        publish(db, fold(db))
    now = datetime.now(UTC)
    job = db.achievement_jobs.find_one(
        {"status": "pending", "$or": [{"until": {"$exists": False}}, {"until": {"$lte": now}}]}, sort=ORDER
    )
    if not job:
        return False
    claimed = db.achievement_jobs.update_one(
        {"_id": job["_id"], "status": "pending", "$or": [{"until": {"$exists": False}}, {"until": {"$lte": now}}]},
        {"$set": {"until": now + timedelta(seconds=15)}, "$inc": {"attempts": 1}},
    )
    if not claimed.modified_count:
        return False
    job["attempts"] = job.get("attempts", 0) + 1
    try:
        f = facts(next(archive_rows(db, [job["_id"]])))
        transact(db, lambda s: complete(db, job, f, s))
    except Exception as exc:
        db.achievement_jobs.update_one(
            {"_id": job["_id"], "status": "pending", "attempts": job["attempts"]},
            {"$set": {"failure": type(exc).__name__}},
        )
        raise
    return True
