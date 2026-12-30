"""Compare a replay to every receipt. Read-only unless explicitly activated by digest.

Run from the repository root with PYTHONPATH=src and a database-qualified MONGO_URI.
Keep --diff files private. A scope limits permissible corrections, never the input history.
"""

import argparse
import json
import os
import sqlite3
from contextlib import closing
from hashlib import sha256

from bson import ObjectId
from pymongo import MongoClient

from app.achievements import rules, store


def audit(db, scope, emit):
    meta = db.achievement_jobs.find_one(store.META)
    counts = dict(added=0, removed=0, changed=0, outside=0, versions=0)
    fingerprint = sha256(str(meta["active"]).encode())

    def difference(key, old, new):
        uid, badge, level = key
        counts["changed" if old and new else "removed" if old else "added"] += 1
        counts["outside"] += int(not scope(uid, badge))
        counts["versions"] += int(bool(old and old[2] != rules.CATALOGUE[badge]["version"]))
        change = dict(player=uid, badge=badge, level=level, before=old, after=new)
        fingerprint.update(json.dumps(change, sort_keys=True).encode())
        emit(change)

    with closing(sqlite3.connect("")) as cache:
        cache.execute(
            "CREATE TABLE levels (player,badge,level,game,earned,version,PRIMARY KEY(player,badge,level)) WITHOUT ROWID"
        )

        def row(r):
            return (r["player"], r["badge"], r["level"], str(r["game"]), r["at"].isoformat(), r["version"])

        receipts = db.achievement_awards.find({"g": meta["active"]})
        cache.executemany("INSERT INTO levels VALUES (?,?,?,?,?,?)", map(row, receipts))

        def compare(receipt):
            value = row(receipt)
            old = cache.execute(
                "DELETE FROM levels WHERE player=? AND badge=? AND level=? RETURNING game,earned,version", value[:3]
            ).fetchone()
            if old != value[3:]:
                difference(value[:3], old, value[3:])

        replay = store.fold(db, observe=compare)
        for record in cache.execute("SELECT * FROM levels ORDER BY player,badge,level"):
            difference(record[:3], record[3:], None)
    if db.achievement_jobs.find_one(store.META)["epoch"] != meta["epoch"]:
        raise RuntimeError("Publication advanced. Repeat the comparison.")
    fingerprint.update(replay["digest"].encode())
    return replay, counts, fingerprint.hexdigest()


def run(db, args, emit):
    if args.rarity:
        if args.publish or args.badge or args.player or args.category:
            raise ValueError("Rarity refresh is a separate operation")
        store.sync_members(db, force=True)
        return {"refreshed": "rarity"}

    def selected(uid, badge):
        item = rules.CATALOGUE[badge]
        return (
            (not args.badge or item["id"] == args.badge)
            and (not args.category or item["category"] == args.category)
            and (not args.player or uid == args.player)
        )

    replay, changes, token = audit(db, selected, emit)
    if args.publish:
        if changes["outside"] or changes["versions"] or args.publish != token:
            raise RuntimeError("Review the complete diff and preserve earlier rule versions before publishing")
        store.publish(db, replay)
    return dict(
        audit=replay["audit"], members=len(replay["members"]), changes=changes, approval=token, published=bool(args.publish)
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--player", type=lambda value: str(ObjectId(value)))
    parser.add_argument("--badge", choices=rules.IDS)
    parser.add_argument("--category", choices=sorted({i["category"] for i in rules.CATALOGUE.values()}))
    parser.add_argument("--publish", metavar="REVIEWED_DIGEST")
    parser.add_argument("--rarity", action="store_true", help="Refresh membership and rarity only, writing to MongoDB")
    parser.add_argument("--diff", help="Create a private JSONL file with level and source changes")
    args = parser.parse_args()
    with MongoClient(os.environ["MONGO_URI"], tz_aware=True) as client:
        if args.diff:
            with os.fdopen(os.open(args.diff, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), "w") as output:
                result = run(client.get_default_database(), args, lambda d: print(json.dumps(d), file=output))
        else:
            result = run(client.get_default_database(), args, lambda _: None)
        print(json.dumps(result, sort_keys=True))


if __name__ == "__main__":
    main()
