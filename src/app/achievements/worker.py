"""Keep legal replay and synchronous PyMongo cursors off the gameplay event loop."""

import asyncio
from threading import Event
from time import monotonic
from bson import ObjectId
import structlog
from app.achievements.store import indexes, backfill, consume, sync_members
from app.models.user import normalize_user_stats_payload

log = structlog.get_logger("achievements")


async def capture(db, doc, at, session):
    ids = [ObjectId(doc[c]["user_id"]) for c in ("white", "black")]
    ratings = {
        u["_id"]: normalize_user_stats_payload(u.get("stats"))["ratings"]["overall"]["elo"]
        async for u in db.users.find({"_id": {"$in": ids}}, {"stats": 1}, session=session)
    }
    doc["achievement_start"] = {"at": at, "elo": [ratings[k] for k in ids] if all(k in ratings for k in ids) else None}


class Worker:
    def __init__(self, db):
        self.db = db.with_options(codec_options=db.codec_options.with_options(tz_aware=True))
        self.stopping = Event()

    def start(self):
        self.task = asyncio.create_task(asyncio.to_thread(self.run), name="achievements")

    async def shutdown(self):
        self.stopping.set()
        await self.task

    def run(self):
        initialized = False
        next_check = 0
        while not self.stopping.is_set():
            try:
                if not initialized:
                    indexes(self.db)
                    backfill(self.db, self.stopping)
                    initialized = True
                if not self.stopping.is_set() and monotonic() >= next_check:
                    sync_members(self.db)
                    next_check = monotonic() + 30
                if not self.stopping.is_set() and not consume(self.db):
                    self.stopping.wait(0.4)
            except Exception as exc:
                log.error("achievement_retry", error=type(exc).__name__)
                self.stopping.wait(5)
