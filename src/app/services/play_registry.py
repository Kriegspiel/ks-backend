"""Unique short references and clock recovery for the single serving game writer."""

import asyncio
from datetime import timedelta
from random import SystemRandom

from bson import ObjectId
from pymongo import UpdateOne
from pymongo.errors import DuplicateKeyError
from pymongo.read_concern import ReadConcern
from pymongo.write_concern import WriteConcern

from app.services.code_generator import _default_code_factory


async def transact(db, callback):
    async with await db.client.start_session() as session:
        return await session.with_transaction(
            callback, read_concern=ReadConcern("snapshot"), write_concern=WriteConcern(w="majority", j=True)
        )


async def backfill(db):
    """Retry-safe. A differently owned code fails the unique index and blocks activation."""
    if await db.play_health.find_one({"_id": "codes-v1"}):
        return
    for source in (db.game_archives, db.games):
        cursor = source.find({"game_code": {"$type": "string"}}, {"game_code": 1, "expires_at": 1})
        while batch := await cursor.to_list(length=500):
            await db.play_codes.bulk_write(
                [
                    UpdateOne(
                        {"_id": row["game_code"], "owner": row["_id"]},
                        {"$set": {"kind": "game", "check": row.get("expires_at")}},
                        upsert=True,
                    )
                    for row in batch
                ]
            )
    await db.play_health.insert_one({"_id": "codes-v1", "count": await db.play_codes.count_documents({})})


async def reserve(db, doc, kind, callback):
    """Insert a reservation and its owner in one transaction, never publish an unused code."""
    doc.setdefault("_id", ObjectId())

    async def issue(session):
        await db.play_codes.insert_one(
            {"_id": doc["game_code"], "kind": kind, "owner": doc["_id"], "check": doc.get("expires_at")}, session=session
        )
        return await callback(session)

    while True:
        try:
            return await transact(db, issue)
        except DuplicateKeyError:
            if not await db.play_codes.find_one({"_id": doc["game_code"]}):
                raise
            doc["game_code"] = _default_code_factory(SystemRandom())


async def reconcile_expiry(db, now):
    # The TTL monitor can delete a waiting row before the application sweep sees it.
    async for item in db.play_codes.find({"check": {"$lte": now}}):
        owner = {"_id": item["owner"]}
        if await db.games.find_one(owner, {"_id": 1}) or await db.game_archives.find_one(owner, {"_id": 1}):
            continue
        await db.play_codes.delete_one({"_id": item["_id"], "owner": item["owner"]})


class Availability:
    """Persist a heartbeat and per-board write failures. Never shift competition schedules."""

    def __init__(self, db, games):
        self.db, self.games = db, games
        self.last = None

    async def interrupt(self, ref, when):
        self.games.receipts.interrupted.setdefault(ref.upper(), when)
        await self.db.play_health.update_one({"_id": "board:" + ref.upper()}, {"$min": {"since": when}}, upsert=True)

    async def heartbeat(self, now):
        if self.last is None:
            previous = await self.db.play_health.find_one({"_id": "serving"})
            self.last = (previous or {}).get("at", now)
        failures = self.games.receipts.interrupted
        async for board in self.db.play_health.find({"since": {"$exists": True}}):
            failures[board["_id"][6:]] = board["since"]
        if failures or now - self.last > timedelta(seconds=3):
            await self.recover(now, failures)
            failures.clear()
        await self.db.play_health.update_one({"_id": "serving"}, {"$set": {"at": now}}, upsert=True)
        self.last = now

    async def recover(self, now, failures):
        whole = now - self.last > timedelta(seconds=3)
        async for game in self.db.games.find({"state": "active", "time_control.active_color": {"$ne": None}}):
            refs = (game["game_code"], str(game["_id"]).upper())
            since = min([self.last if whole else now, *(failures.get(ref, now) for ref in refs)])
            if since == now:
                continue
            entry = self.games._cache.get(game["_id"])
            async with entry.lock if entry else asyncio.Lock():
                current = entry.game if entry else game
                control = current["time_control"]
                start = max(
                    since,
                    control["last_updated_at"].replace(tzinfo=now.tzinfo),
                    control.get("recovered_at", since).replace(tzinfo=now.tzinfo),
                )
                if start >= now or self.games._clock.check_timeout(time_control=control, now=start):
                    continue
                adjusted = {**control, "last_updated_at": control["last_updated_at"] + (now - start), "recovered_at": now}
                if "opening_deadline" in control:
                    adjusted["opening_deadline"] += now - start
                saved = await self.db.games.update_one(
                    {"_id": game["_id"], "state": "active", "play_checkpoint": current.get("play_checkpoint")},
                    {"$set": {"time_control": adjusted}},
                )
                if saved.matched_count and entry:
                    entry.game = {**current, "time_control": adjusted}
                await self.db.play_outages.update_one(
                    {"game": game["_id"], "start": start}, {"$set": {"end": now}}, upsert=True
                )
        await self.db.play_health.delete_many({"_id": {"$in": ["board:" + key for key in failures]}})
