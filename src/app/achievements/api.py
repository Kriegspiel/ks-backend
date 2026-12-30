"""Public profile data and authenticated, archived-game awards. No private facts in responses."""

from bson import ObjectId
from fastapi import APIRouter, Depends, HTTPException, Query
from app.achievements.store import META
from app.achievements.rules import CATALOGUE, IDS
from app.dependencies import require_db, get_current_user

router = APIRouter(tags=["achievements"])


async def snapshot(db):
    publication = await db.achievement_jobs.find_one(META)
    if not publication or not publication.get("active") or publication.get("disabled"):
        raise HTTPException(503, "Achievements are being prepared")
    return publication


def holders(hist, level):
    return sum(count for n, count in hist.items() if int(n) >= level)


async def counts(db, g, levels):
    return {
        r["badge"]: holders(r["hist"], levels[r["badge"]])
        async for r in db.achievement_rarity.find({"g": g, "badge": {"$in": list(levels)}})
    }


async def player(db, username):
    doc = await db.users.find_one({"username": username.lower()}, {"_id": 1})
    if doc is None:
        raise HTTPException(404, "Player unavailable")
    return str(doc["_id"])


def identify(badge):
    if badge not in IDS:
        raise HTTPException(404, "Unknown achievement")
    return IDS[badge]


async def award_dates(db, awards, key):
    """Pair each date with its receipt's public review code in one archive read."""
    if not awards:
        return {}
    query = {"_id": {"$in": [a["game"] for a in awards if "game" in a]}, "state": "completed"}
    codes = {g["_id"]: g.get("game_code") async for g in db.game_archives.find(query, {"game_code": 1})}
    return {a[key]: {"at": a["at"], "game_code": codes.get(a.get("game"))} for a in awards}


@router.get("/achievements")
async def catalogue():
    return list(CATALOGUE.values())


@router.get("/user/{username}/achievements")
async def profile(username: str):
    db = require_db()
    meta = await snapshot(db)
    g = meta["active"]
    uid = await player(db, username)
    doc = await db.achievement_progress.find_one({"g": g, "player": uid}, {"levels": 1})
    levels = (doc or {}).get("levels", {})
    totals = await counts(db, g, levels)
    items = [{**CATALOGUE[k], "level": level, "holders": totals.get(k, 0)} for k, level in levels.items()]
    items.sort(key=lambda r: (r["holders"], r["name"]))
    return {"items": items, "population": len(meta["members"])}


@router.get("/achievements/{badge}/levels")
async def ladder(badge: str, username: str = "", level: int = Query(0, ge=0, le=2**31 - 1)):
    key = identify(badge)
    db = require_db()
    meta = await snapshot(db)
    g = meta["active"]
    uid = await player(db, username) if username else ""
    mine = 0
    if uid:
        current = await db.achievement_progress.find_one({"g": g, "player": uid}, {"levels": 1})
        mine = (current or {}).get("levels", {}).get(key, 0)
    tally = await db.achievement_rarity.find_one({"g": g, "badge": key})
    hist = (tally or {}).get("hist", {})
    highest = max([1, mine] + [int(n) for n, c in hist.items() if c])
    selected = min(level or mine or 1, highest)
    start = (selected - 1) // 8 * 8 + 1
    end = min(highest, start + 7)
    window = {"g": g, "badge": key, "level": {"$gte": start, "$lte": end}}
    # The public list is paged by player ID. Its first page may omit the earliest award.
    first_dates = {
        row["_id"]: row["at"]
        async for row in db.achievement_awards.aggregate(
            [
                {"$match": {**window, "player": {"$in": meta["members"]}}},
                {"$group": {"_id": "$level", "at": {"$min": "$at"}}},
            ]
        )
    }
    dates = {}
    if start <= mine:
        awards = await db.achievement_awards.find({**window, "player": uid}, {"level": 1, "at": 1, "game": 1}).to_list(None)
        dates = await award_dates(db, awards, "level")
    return {
        **CATALOGUE[key],
        "population": len(meta["members"]),
        "generation": str(g),
        "current": mine,
        "selected": selected,
        "highest": highest,
        "items": [
            {
                "level": n,
                "holders": holders(hist, n),
                "first_at": first_dates.get(n),
                **dates.get(n, {"at": None, "game_code": None}),
            }
            for n in range(start, end + 1)
        ],
    }


@router.get("/achievements/{badge}/levels/{level}/players")
async def earners(badge: str, level: int, page: int = Query(1, ge=1, le=100000), generation: str = ""):
    key = identify(badge)
    db = require_db()
    meta = await snapshot(db)
    if generation and generation != str(meta["active"]):
        raise HTTPException(409, "Reload this level after recalculation")
    rows = (
        await db.achievement_awards.find(
            {"g": meta["active"], "badge": key, "level": level, "player": {"$in": meta["members"]}},
            {"player": 1, "at": 1, "game": 1},
        )
        .sort("player", 1)
        .skip((page - 1) * 25)
        .limit(26)
        .to_list(None)
    )
    visible = rows[:25]
    dates = await award_dates(db, visible, "player")
    players = {
        str(u["_id"]): {"username": u["username"], "is_bot": u.get("role") == "bot"}
        async for u in db.users.find({"_id": {"$in": [ObjectId(r["player"]) for r in visible]}}, {"username": 1, "role": 1})
    }
    return {
        "more": len(rows) > 25,
        "items": [{**players[uid], **date} for uid, date in dates.items() if uid in players],
    }


@router.get("/game/{game_code}/achievements")
async def game_awards(game_code: str, user=Depends(get_current_user)):
    db = require_db()
    query = {"_id": ObjectId(game_code)} if ObjectId.is_valid(game_code) else {"game_code": game_code.upper()}
    game = await db.game_archives.find_one({**query, "state": "completed"}, {"white": 1, "black": 1})
    if not game:
        raise HTTPException(404, "Archived game unavailable")
    meta = await snapshot(db)
    job = await db.achievement_jobs.find_one({"_id": game["_id"]}, {"status": 1, "live": 1, "at": 1})
    if not job or job["status"] != "done" or meta.get("rebuild"):
        return {"status": "pending"}
    g = meta["active"]
    awards = await db.achievement_awards.find({"g": g, "game": game["_id"]}).to_list(None)
    hist = {
        r["badge"]: r["hist"]
        async for r in db.achievement_rarity.find({"g": g, "badge": {"$in": [a["badge"] for a in awards]}})
    }
    names = {
        str(u["_id"]): u["username"]
        async for u in db.users.find(
            {"_id": {"$in": [ObjectId(game[c]["user_id"]) for c in ("white", "black")]}}, {"username": 1}
        )
    }
    rows = []
    for color in ("white", "black"):
        seat = game[color]
        uid = str(seat["user_id"])
        items = [
            {
                **CATALOGUE[a["badge"]],
                "level": a["level"],
                "previous": a["previous"],
                "holders": holders(hist.get(a["badge"], {}), a["level"]),
            }
            for a in awards
            if a["player"] == uid
        ]
        if items:
            rows.append({"username": names.get(uid, seat["username"]), "color": color, "mine": uid == user.id, "items": items})
    return {
        "status": "ready",
        "groups": sorted(rows, key=lambda r: not r["mine"]),
        "population": len(meta["members"]),
        "live": job["live"] and job["at"] >= meta["published"],
    }
