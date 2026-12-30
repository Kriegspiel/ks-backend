"""Tournament persistence and Arena scheduling for the single game-service writer."""

import asyncio
from contextlib import suppress
from datetime import timedelta
import random
import secrets

from bson import ObjectId
from bson.codec_options import CodecOptions
from fastapi import HTTPException
import structlog

from app.llm_bot_policy import (
    bot_required_tier_for_document,
    is_llm_bot_document,
    llm_bot_ply_limit_for_tier,
    normalize_llm_bot_tier,
    tier_allows_bot,
)
from app.models.tournament import MIN_BOTS, Pairing
from app.services import arena
from app.achievements.worker import capture
from app.services.bot_service import BotService, CATALOG_HIDDEN_BOT_USERNAMES
from app.services.code_generator import generate_game_code
from app.services.engine_adapter import create_new_game, serialize_game_state
from app.services.game_service import GameConflictError
from app.services.play_registry import Availability, backfill, reconcile_expiry, reserve, transact
from app.services.spectators import effective

log = structlog.get_logger("app.tournaments")
SUMMARY = (
    "format",
    "name",
    "rule_variant",
    "minutes",
    "duration",
    "start",
    "end",
    "private",
    "participants",
    "official",
    "organizer",
    "phase",
    "completed",
)
CAPS = {"randobot": 10, "randobotany": 10, "simpleheuristics": 10}


def require_player(user):
    if not user or user.role not in {"user", "admin"} or user.status != "active":
        raise HTTPException(403, "A registered player account is required")


def summary(event):
    return {
        **{k: event[k] for k in SUMMARY},
        "id": str(event["_id"]),
        "code": event["game_code"],
        "entrants": len(event["members"]),
    }


def allowed(event, uid, token):
    if token and not secrets.compare_digest(event["invitation"].encode(), token.encode()):
        return False
    return (
        not event["private"]
        or uid == event["host"]
        or uid in event["members"]
        or secrets.compare_digest(event["invitation"].encode(), token.encode())
    )


def eligible(doc, variant, tier):
    return (
        doc["username"] not in CATALOG_HIDDEN_BOT_USERNAMES
        and (doc.get("bot_profile") or {}).get("listed", True)
        and variant in BotService._supported_rule_variants(doc)
        and tier_allows_bot(tier, bot_required_tier_for_document(doc))
    )


def slot_key(since, tournament):
    return since, not tournament, random.random()


class TournamentService:
    def __init__(self, db, games, settings):
        self.db = db.with_options(codec_options=CodecOptions(tz_aware=True))
        self.games = games
        self.settings = settings
        self.lock = asyncio.Lock()
        self.availability = Availability(self.db, games)
        self.requests = {}
        self.waiting = {}
        self.ready = set()
        self.discovery = {}
        self.task = None
        self.now = games.utcnow

    def discover(self, uid):
        self.ready.add(uid)
        self.discovery[uid] = self.now()

    async def prepare(self):
        await self.db.tournaments.create_index("game_code", unique=True)
        await self.db.tournaments.create_index("qualifiers")
        await self.db.tournaments.create_index([("phase", 1), ("start", -1)])
        await self.db.tournaments.create_index([("host", 1), ("start", -1)])
        await self.db.tournaments.create_index([("members", 1), ("start", -1)])
        await self.db.play_codes.create_index("check", sparse=True)
        await self.db.play_codes.create_index("owner")
        await backfill(self.db)
        self.games.tournaments = self
        await self.availability.heartbeat(self.now())
        # Recover a kill between a journal acknowledgement and the results transaction.
        async for game in self.db.games.find({"state": "completed"}):
            await self.games._finalize_completed_game(game)

    async def start(self):
        await self.tick()
        self.task = asyncio.create_task(self.run(), name="arena-scheduler")

    async def shutdown(self):
        if self.task:
            self.task.cancel()
            with suppress(asyncio.CancelledError):
                await self.task
            self.task = None

    async def run(self):
        while True:
            await asyncio.sleep(1)
            try:
                await self.availability.heartbeat(self.now())
                await self.games.schedule_due_clocks(self.now())
                await self.tick()
            except Exception as exc:
                log.error("arena_tick_failed", error=type(exc).__name__)

    async def bots(self, ids):
        query = {"role": "bot", "status": "active"}
        query["_id"] = {"$in": [ObjectId(i) for i in ids if ObjectId.is_valid(i)]}
        return {str(doc["_id"]): doc async for doc in self.db.users.find(query, {"username": 1, "bot_profile": 1, "role": 1})}

    async def roster(self, event, tier):
        docs = await self.bots(event["bot_ids"])
        return [
            {
                "id": uid,
                "username": doc["username"],
                "limit": llm_bot_ply_limit_for_tier(tier) if is_llm_bot_document(doc) else None,
            }
            for uid, doc in docs.items()
            if eligible(doc, event["rule_variant"], tier)
        ]

    async def configure(self, settings, user, code=None, identity=None):
        require_player(user)
        async with self.lock:
            now = self.now()
            if not self.settings.ARENA_CREATION_ENABLED and user.role != "admin":
                raise HTTPException(503, "Tournament creation is temporarily disabled")
            event = {
                "_id": ObjectId(),
                "host": user.id,
                "organizer": user.username,
                "phase": "upcoming",
                "invitation": secrets.token_urlsafe(32),
                "players": {},
                "members": [],
                "completed": 0,
                "pairs": [],
            }
            if code:
                event = await self.find(code, user.id, "")
                self.editable(event, user.id, identity, now)
            event.update(arena.settings_payload(settings, now, user.role == "admin"))
            tier = normalize_llm_bot_tier(user.llm_bot_tier, role=user.role)
            event["roster"] = await self.roster(event, tier)
            if len(event["roster"]) != len(settings.bot_ids):
                raise HTTPException(422, "Only compatible bots included in your account can be selected")
            query = {"host": user.id, "_id": {"$ne": event["_id"]}, "phase": {"$in": ["upcoming", "live"]}, "end": {"$gt": now}}
            window = {**query, "start": {"$lt": event["end"]}, "end": {"$gt": event["start"]}}
            if await self.db.tournaments.find_one(window):
                raise HTTPException(409, "Your matchmaking periods cannot overlap")
            if event["start"] > now and await self.db.tournaments.count_documents({**query, "start": {"$gt": now}}) >= 3:
                raise HTTPException(409, "You may schedule up to three Arenas")
            if code:
                await self.save(event)
            else:
                event["game_code"] = await generate_game_code(self.db)
                await reserve(self.db, event, "tournament", lambda s: self.db.tournaments.insert_one(event, session=s))
            if event["start"] <= now and not await self.open_event(event):
                raise HTTPException(409, "The Arena is no longer eligible to start")
            return await self.view(event, user.id)

    @staticmethod
    def editable(event, uid, identity, now):
        if event["host"] != uid or str(event["_id"]) != identity or event["start"] <= now:
            raise HTTPException(409, "Only the organizer can change this event before it starts")

    async def save(self, event, session=None):
        await self.db.tournaments.replace_one({"_id": event["_id"]}, event, session=session)

    async def discard(self, event):
        async def remove(session):
            await self.db.tournaments.delete_one({"_id": event["_id"]}, session=session)
            await self.db.play_codes.delete_one({"owner": event["_id"]}, session=session)
            await self.db.opening_misses.delete_many({"tournament": event["_id"]}, session=session)

        await transact(self.db, remove)

    async def open_event(self, event):
        host = await self.db.users.find_one({"_id": ObjectId(event["host"]), "status": "active"})
        tier = normalize_llm_bot_tier((host or {}).get("llm_bot_tier"))
        roster = await self.roster(event, tier)
        if not host or len(roster) < MIN_BOTS[event["participants"]] or self.now() >= event["end"]:
            await self.discard(event)
            return False
        event.update(phase="live", roster=roster, bot_ids=[bot["id"] for bot in roster], tier=tier)
        for bot in roster:
            event["players"][bot["id"]] = arena.entrant(bot["id"], bot["username"], self.now(), True)
            event["members"].append(bot["id"])
        await self.save(event)
        return True

    async def find(self, code, uid, token):
        event = await self.db.tournaments.find_one({"game_code": code.upper()})
        if not event or not allowed(event, uid, token):
            raise HTTPException(404, "Tournament not found")
        return event

    async def resolve(self, code, uid, token):
        row = await self.db.play_codes.find_one({"_id": code.upper()})
        if not row:
            raise HTTPException(404, "Unknown or expired code")
        owner = str(row["owner"])
        if row["kind"] == "tournament":
            await self.find(code, uid, token)
            destination = "/tournaments/" + row["_id"]
        else:
            game = await self.games._get_live_or_archived_game_document(game_id=owner)
            if game["state"] == "waiting":
                destination = "/join/" + row["_id"]
            elif game["state"] == "completed":
                destination = "/game/" + row["_id"] + "/review"
            elif self.games._player_color_for_user(game, uid):
                destination = "/game/" + row["_id"]
            else:
                destination = "/game/" + row["_id"] + "/watch"
        return {"kind": row["kind"], "id": owner, "code": row["_id"], "path": destination}

    async def listing(self, scope, uid, offset):
        query = {"private": False, "phase": {"$in": ["upcoming", "live", "finishing"]}}
        if scope == "mine":
            if not uid:
                raise HTTPException(401, "Sign in to view your tournaments")
            query = {"$or": [{"host": uid}, {"members": uid}]}
        elif scope == "history":
            query["phase"] = "completed"
        projection = {k: 1 for k in (*SUMMARY, "game_code", "members")}
        cursor = self.db.tournaments.find(query, projection).sort([("start", 1 if scope == "lobby" else -1), ("_id", 1)])
        rows = [summary(doc) async for doc in cursor.skip(offset).limit(51)]
        return {"events": rows[:50], "more": len(rows) > 50, "now": self.now()}

    async def profile(self, username):
        user = await self.db.users.find_one({"username": username.lower()}, {"_id": 1})
        uid = str((user or {}).get("_id"))
        query = {"phase": "completed", "qualifiers": uid}
        return {
            "participations": await self.db.tournaments.count_documents(query),
            "victories": await self.db.tournaments.count_documents({**query, "winners": uid}),
            "podiums": await self.db.tournaments.count_documents({**query, "podium": uid}),
        }

    async def view(self, event, uid):
        rows, pending = arena.standings(event["players"])
        me = event["players"].get(uid)
        pairs = []
        active = [ObjectId(pair["game_id"]) for pair in event["pairs"] if not pair["outcome"]]
        modes = {
            str(g["_id"]): effective(g.get("spectators", {}))
            async for g in self.db.games.find({"_id": {"$in": active}}, {"spectators": 1})
        }
        for pair in reversed(event["pairs"]):
            seated = uid in (pair["white"], pair["black"])
            mode = modes.get(pair["game_id"], "off")
            visible = seated or mode == "public" or (bool(uid) and (mode == "approval" or bool(pair["outcome"])))
            pairs.append(
                {
                    **pair,
                    "game_id": pair["game_id"] if seated else None,
                    "game_code": pair["game_code"] if visible else None,
                    "mine": seated,
                    "watch": mode,
                }
            )
        owner = event["host"] == uid
        return {
            **summary(event),
            "now": self.now(),
            "owner": owner,
            "me": me,
            "standings": rows,
            "pending": pending,
            "pairs": pairs,
            "roster": event["roster"],
            "invitation": event["invitation"] if owner and event["private"] else None,
        }

    async def action(self, code, user, token, request):
        require_player(user)
        async with self.lock:
            event = await self.find(code, user.id, token)
            now = self.now()
            if request.action == "cancel":
                self.editable(event, user.id, request.tournament_id, now)
                await self.discard(event)
                return {"canceled": True}
            if str(event["_id"]) != request.tournament_id or event["phase"] != "live" or now >= event["end"]:
                raise HTTPException(409, "Matchmaking is closed")
            if event["participants"] == "bots":
                raise HTTPException(403, "This is a bots-only event")
            if user.id not in event["players"]:
                if request.action != "join":
                    raise HTTPException(409, "Join before changing queue state")
                event["players"][user.id] = arena.entrant(user.id, user.username, now)
                event["members"].append(user.id)
            player = event["players"][user.id]
            arena.queue(player, request.action, now)
            await self.save(event)
            return await self.view(event, user.id)

    async def discard_game(self, game, session):
        if "tournament_id" in game:
            await self.db.opening_misses.update_one(
                {"_id": game["_id"]},
                {
                    "$setOnInsert": {
                        "tournament": game["tournament_id"],
                        "result": game["result"],
                        "updated_at": game["updated_at"],
                    }
                },
                upsert=True,
                session=session,
            )
        await self.db.play_codes.delete_one({"owner": game["_id"]}, session=session)

    async def settle_games(self, event):
        pending = {ObjectId(pair["game_id"]): pair for pair in event["pairs"] if not pair["outcome"]}
        if not pending:
            return
        query = {"_id": {"$in": list(pending)}}
        for source in (self.db.game_archives, self.db.opening_misses):
            async for game in source.find(query, {"result": 1, "updated_at": 1}):
                pair = pending[game["_id"]]
                loser = "white" if game["result"]["winner"] == "black" else "black"
                absent = game["updated_at"] - event["players"][pair[loser]]["seen"] >= timedelta(seconds=30)
                arena.settle(event, pair, game["result"], game["updated_at"], absent)

    async def advance(self, event):
        now = self.now()
        if event["phase"] == "upcoming" and not await self.open_event(event):
            return False
        if now >= event["end"]:
            event["phase"] = "finishing"
        await self.settle_games(event)
        if event["phase"] == "finishing":
            for player in event["players"].values():
                if player["status"] in {"queued", "countdown"}:
                    player.update(status="finished", ready_at=None)
            if all(pair["outcome"] for pair in event["pairs"]):
                if not event["completed"]:
                    await self.discard(event)
                    return False
                rows, _ = arena.standings(event["players"])
                event.update(
                    phase="completed",
                    qualifiers=[r["id"] for r in rows],
                    winners=[r["id"] for r in rows if r["rank"] == 1],
                    podium=[r["id"] for r in rows if r["medal"]],
                )

        for bot in event["bot_ids"]:
            player = event["players"][bot]
            if event["phase"] == "live" and player["status"] == "paused" and bot in self.ready:
                arena.queue(player, "resume", now)
        arena.advance_queue(event["players"], now)
        await self.save(event)
        if event["phase"] == "completed":
            await self.db.opening_misses.delete_many({"tournament": event["_id"]})
        return event["phase"] == "live"

    async def capacities(self, ids):
        bots = await self.bots(ids)
        remaining = {
            uid: (bot.get("bot_profile") or {}).get("max_active_games", CAPS.get(bot["username"], 1))
            for uid, bot in bots.items()
            if BotService.bot_can_start_games(bot, now=self.now())
        }
        if remaining:
            query = {"state": "active", "$or": [{c + ".user_id": {"$in": list(remaining)}} for c in ("white", "black")]}
            async for game in self.db.games.find(query, {"white.user_id": 1, "black.user_id": 1}):
                for side in (game["white"], game["black"]):
                    if side["user_id"] in remaining:
                        remaining[side["user_id"]] -= 1
        return remaining

    async def tick(self):
        async with self.lock:
            now = self.now()
            await reconcile_expiry(self.db, now)
            events = []
            async for event in self.db.tournaments.find(
                {"phase": {"$in": ["upcoming", "live", "finishing"]}, "start": {"$lte": now}}
            ):
                if await self.advance(event):
                    events.append(event)
            self.ready.clear()
            await self.allocate(events, now)

    async def allocate(self, events, now):
        """One writer orders competing board requests, including ordinary games."""
        ids = {uid for event in events for uid in event["bot_ids"]}
        pending = {key: req for key, req in self.requests.items() if req["until"] > now}
        self.requests = pending
        ids.update(uid for request in pending.values() for uid in request["bots"])
        available = await self.capacities(ids) if ids else {}
        # A roster entry outlives a worker outage. Seat only workers still polling for assignments.
        online = {uid for uid in available if uid in self.discovery and now - self.discovery[uid] < timedelta(seconds=30)}
        waits = {}
        proposals = []
        for event in events:
            for priority, white, black in arena.candidates(event, now, online):
                key = (event["_id"], *sorted([white, black]))
                bots = {white, black}.intersection(event["bot_ids"])
                # Only capacity-blocked pairs accrue slot priority. With spare capacity use Arena order.
                since = self.waiting.get(key, now)
                waits[key] = since
                proposals.append(((since, False, priority), bots, event, white, black))
        for request in pending.values():
            proposals.append((request["key"], request["bots"], None, request, None))
            request["ready"] = False
        for _, bots, event, white, black in sorted(proposals, key=lambda row: row[0]):
            if any(available.get(uid, 0) <= 0 for uid in bots):
                continue
            if event is None:
                white["ready"] = True
            else:
                if not all(event["players"][uid]["status"] == "queued" for uid in (white, black)):
                    continue
                await self.seat(event, white, black)
            for uid in bots:
                available[uid] -= 1
        self.waiting = {
            key: since
            for key, since in waits.items()
            if any(row["_id"] == key[0] and all(row["players"][uid]["status"] == "queued" for uid in key[1:]) for row in events)
        }

    async def seat(self, event, white, black):
        game_id = ObjectId()
        game = {
            "_id": game_id,
            "tournament_id": event["_id"],
            "game_code": await generate_game_code(self.db),
            "rule_variant": event["rule_variant"],
            "creator_color": "white",
            "opponent_type": "human",
            "state": "active",
            "turn": "white",
            "move_number": 1,
            "moves": [],
            "expires_at": None,
            "play_checkpoint": ObjectId(),
            "llm_bot_tier": event["tier"],
            "llm_bot_ply_limits": {},
            "engine_state": serialize_game_state(create_new_game(rule_variant=event["rule_variant"])),
        }
        seats = event["players"]
        for color, uid in (("white", white), ("black", black)):
            player = seats[uid]
            game[color] = self.games._player_embed(
                user_id=uid, username=player["username"], role="bot" if player["bot"] else "user"
            )
            for bot in event["roster"]:
                if bot["id"] == uid and bot["limit"] is not None:
                    game["llm_bot_ply_limits"][color] = bot["limit"]
        pair = Pairing(id=str(ObjectId()), game_id=str(game_id), white=white, black=black).model_dump()
        now = self.now()
        if now >= event["end"]:
            return
        for uid, delta in ((white, 1), (black, -1)):
            seats[uid].update(status="playing", balance=seats[uid]["balance"] + delta, last=pair["id"])
        event["pairs"].append(pair)

        async def commit(session):
            at = self.now()
            if at >= event["end"]:
                raise GameConflictError(code="ARENA_CLOSED", message="Matchmaking closed")
            game.update(
                created_at=at,
                **self.games._shared_update_timestamps(event["rule_variant"], at),
                time_control=self.games._clock.seated(at, event["minutes"]),
            )
            await capture(self.db, game, at, session)
            pair.update(started=at, game_code=game["game_code"])
            await self.db.games.insert_one(game, session=session)
            await self.save(event, session)
            if self.now() >= event["end"]:
                raise GameConflictError(code="ARENA_CLOSED", message="Matchmaking closed")

        await reserve(self.db, game, "game", commit)
        await self.games._prime_cache(game, persisted=True)

    async def ordinary(self, doc, key, callback):
        bots = {p["user_id"] for p in (doc.get("white"), doc.get("black")) if p and p["role"] == "bot"}
        if doc["state"] == "waiting" or not bots:
            return await callback()
        async with self.lock:
            now = self.now()
            item = self.requests.setdefault(key, {"key": slot_key(now, False), "bots": bots})
            item["until"] = now + timedelta(seconds=8)
            events = await self.db.tournaments.find({"phase": "live", "end": {"$gt": now}}).to_list(None)
            for event in events:
                arena.advance_queue(event["players"], now)
            await self.allocate(events, now)
            if not item["ready"]:
                raise GameConflictError(
                    code="BOT_BUSY",
                    message="Waiting for a bot slot. Retry shortly.",
                    details={"game_id": str(key[1])} if key[0] == "join" else {},
                )
            self.requests.pop(key)
            doc["time_control"] = self.games._clock.seated(self.now())
            return await callback()

    async def insert_ordinary(self, doc):
        key = ("create", *(p["user_id"] for p in (doc["white"], doc["black"]) if p))

        async def insert(s):
            if doc["state"] == "active":
                await capture(self.db, doc, self.now(), s)
            return await self.db.games.insert_one(doc, session=s)

        return await self.ordinary(doc, key, lambda: reserve(self.db, doc, "game", insert))

    async def join_ordinary(self, query, update, **kwargs):
        doc = update["$set"]
        key = ("join", query["_id"], doc["white"]["user_id"], doc["black"]["user_id"])

        async def join(s):
            at = self.now()
            await capture(self.db, doc, at, s)
            result = await self.db.games.find_one_and_update({**query, "expires_at": {"$gt": at}}, update, session=s, **kwargs)
            if result:
                await self.db.play_codes.update_one({"owner": query["_id"]}, {"$unset": {"check": 1}}, session=s)
            return result

        return await self.ordinary(doc, key, lambda: transact(self.db, join))
