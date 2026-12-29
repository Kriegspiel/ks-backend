"""Arena policy. All dates are UTC instants. No database, transport or game engine dependencies."""

from datetime import timedelta
from itertools import combinations
import random
import re
import unicodedata

from fastapi import HTTPException

from app.models.tournament import MIN_BOTS, TournamentSettings

ACTIVE = {"queued", "playing", "countdown"}
RULE_NAMES = {
    "berkeley_any": "Berkeley + Any",
    "rand": "RAND",
    "dutch": "Dutch",
    "wild16": "Wild 16",
    "crazykrieg": "CrazyKrieg",
}
MEDALS = {1: "gold", 2: "silver", 3: "bronze"}


def settings_payload(settings: TournamentSettings, now, admin):
    settings.name = " ".join(unicodedata.normalize("NFKC", settings.name).split())
    if re.search(r"://|\bwww\.|[\w-]+\.[a-z]{2,}|[\u200b-\u200f\u202a-\u202e\u2066-\u2069]", settings.name, re.I):
        raise HTTPException(422, "Use plain text without links for the tournament name")
    if not admin and (settings.official or re.search("championship|official", settings.name, re.I)):
        raise HTTPException(403, "Official events are reserved for the platform")
    if settings.participants == "bots" and not settings.official:
        raise HTTPException(403, "Only the platform may host bots-only Arenas")
    if settings.participants == "humans" and settings.bot_ids:
        raise HTTPException(422, "Humans-only Arenas cannot select bots")
    if len(set(settings.bot_ids)) < MIN_BOTS[settings.participants]:
        raise HTTPException(422, "Select enough distinct compatible bots")
    start = settings.start or now
    if not now <= start <= now + timedelta(days=30):
        raise HTTPException(422, "Schedule within the next 30 days")
    name = RULE_NAMES.get(settings.rule_variant, settings.rule_variant.title())
    return {
        **settings.model_dump(),
        "name": settings.name or f"{name} {settings.minutes}+10 Arena",
        "start": start,
        "end": start + timedelta(minutes=settings.duration),
    }


def entrant(uid, username, now, bot=False):
    return dict(
        id=uid,
        username=username,
        bot=bot,
        status="queued",
        since=now,
        seen=now,
        misses=0,
        wins=0,
        losses=0,
        draws=0,
        forfeits=0,
        points=0,
        balance=0,
        last=None,
        ready_at=None,
    )


def queue(player, action, now):
    state = player["status"]
    if action == "heartbeat":
        if state == "queued" and now - player["seen"] >= timedelta(seconds=30):
            player["status"] = "paused"
        player["seen"] = now
        return
    if state in {"removed", "playing"}:
        raise HTTPException(409, "This seat cannot change queue state")
    if action in {"pause", "leave"}:
        player.update(status={"pause": "paused", "leave": "left"}[action], ready_at=None)
    elif state != "queued":
        player.update(status="queued", since=now, seen=now, ready_at=None)


def advance_queue(players, now):
    for player in players.values():
        if player["status"] == "countdown" and player["ready_at"] <= now:
            queue(player, "next", player["ready_at"])
        if player["status"] == "queued" and not player["bot"] and now - player["seen"] >= timedelta(seconds=30):
            player["status"] = "paused"


def settle(event, pair, result, when, disconnected=False):
    """Consume one authoritative game result, including a no-game opening miss."""
    if pair["outcome"] is not None:
        return
    white, black = (event["players"][pair[c]] for c in ("white", "black"))
    reason = result["reason"]
    outcome = result["winner"] or "draw"
    missed = None
    if reason == "opening":
        outcome = "forfeit" if outcome == "white" else "canceled"
        pair["game_code"] = None
        missed = black if outcome == "forfeit" else white
        missed["misses"] += 1
        if missed is black:
            white["forfeits"] += 1
            white["points"] += 1
    else:
        event["completed"] += 1
        for color, player in (("white", white), ("black", black)):
            if outcome == "draw":
                player["draws"] += 1
                player["points"] += 0.5
            elif outcome == color:
                player["wins"] += 1
                player["points"] += 1
            else:
                player["losses"] += 1
                if reason == "timeout" and disconnected:
                    missed = player
    pair.update(ended=when, outcome=outcome, reason=reason)
    for player in (white, black):
        player.update(status="queued", since=when, seen=when, ready_at=None)
        if player["misses"] >= 3:
            player["status"] = "removed"
        elif event["phase"] != "live":
            player["status"] = "finished"
        elif player is missed:
            player["status"] = "paused"
        elif not player["bot"] and reason != "opening":
            player.update(status="countdown", ready_at=when + timedelta(seconds=10))


def standings(players):
    ordered = sorted(players.values(), key=lambda p: (-p["points"], -p["wins"], p["losses"]))
    rows, pending = [], []
    previous = None
    for player in ordered:
        row = {
            k: player[k] for k in ("id", "username", "bot", "status", "wins", "draws", "losses", "forfeits", "points", "misses")
        }
        if not (row["wins"] + row["draws"] + row["losses"]):
            pending.append(row)
            continue
        score = row["points"], row["wins"], row["losses"]
        if score != previous:
            rank = len(rows) + 1
            previous = score
        rows.append({**row, "rank": rank})
    for row in rows:
        row["medal"] = MEDALS.get(row["rank"]) if len(rows) > row["rank"] else None
    return rows, pending


def candidates(event, now, available):
    """Rank legal pairs independently of capacity, which is awarded across events."""
    players = event["players"]
    if (
        event["participants"] == "mixed"
        and not event["official"]
        and not any(not p["bot"] and p["status"] in ACTIVE for p in players.values())
    ):
        return []
    ready = [p for p in players.values() if p["status"] == "queued" and (not p["bot"] or p["id"] in available)]
    meetings = {}
    for pair in event["pairs"]:
        meetings.setdefault(frozenset((pair["white"], pair["black"])), []).append(pair)
    choices = []
    for a, b in combinations(ready, 2):
        history = meetings.get(frozenset((a["id"], b["id"])), [])
        if history:
            last = history[-1]
            if a["last"] == b["last"] and now < last["ended"] + timedelta(seconds=60):
                continue
            white, black = players[last["black"]], players[last["white"]]
        else:
            white, black = sorted((a, b), key=lambda p: (p["balance"], random.random()))
        priority = (
            len(history),
            abs(a["points"] - b["points"]),
            min(a["since"], b["since"]),
            max(a["since"], b["since"]),
            abs(white["balance"] + 1) + abs(black["balance"] - 1),
            random.random(),
        )
        choices.append((priority, white["id"], black["id"]))
    return sorted(choices)
