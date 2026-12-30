"""The same ordered fold serves live completion, historical replay and repair."""

import calendar
from datetime import timedelta
import json
from pathlib import Path
from app.achievements.source import COLORS

CATALOGUE = json.loads(Path(__file__).with_name("catalogue.json").read_text(encoding="utf8"))
IDS = {item["id"]: code for code, item in CATALOGUE.items()}
HOURS = tuple(map(str, range(24)))
VARIANTS = ("berkeley", "berkeley_any", "cincinnati", "wild16", "rand", "english", "dutch", "crazykrieg")


def bump(data, key):
    data[key] = data.get(key, 0) + 1
    return data[key]


def cycle(data, code, component, required, block=1):
    """Bank excess independently, spending only the components of a complete set."""
    counts = data.setdefault(code, {})
    bump(counts, component)
    if all(counts.get(k, 0) >= block for k in required):
        for key in required:
            counts[key] -= block
        return True
    return False


def bridge(seen, index, blocks):
    """A late completion may join two runs. Credit only the additional whole blocks."""
    if str(index) in seen:
        return []
    left = seen.get(str(index - 1), 0)
    right = seen.get(str(index + 1), 0)
    n = left + right + 1
    seen[str(index)] = seen[str(index - left)] = seen[str(index + right)] = n
    return [code for size, code in blocks if n // size > left // size + right // size]


def dates(f):
    lo, hi = f["lo"], f["hi"]
    day = lo.date()
    monday = day - timedelta(days=day.weekday())
    week = monday.toordinal() // 7 if hi.date() < monday + timedelta(days=7) else None
    month = day.year * 12 + day.month if (lo.year, lo.month) == (hi.year, hi.month) else None
    return day if day == hi.date() else None, week, month


def dedication(state, f, day, week, month):
    if bump(state, "games") % 100 == 0:
        yield "D01"
    if f["n"] >= 200:
        yield "D08"
    if month and bump(state, "month" + str(month)) % 100 == 0:
        yield "D06"
    if week:
        yield from bridge(state.setdefault("weeks", {}), week, [(4, "D13"), (52, "D14")])
    if not day:
        return
    lo, hi = f["lo"], f["hi"]
    if 5 <= lo.hour <= hi.hour < 7:
        yield "D09"
    if hi.hour < 5:
        yield "D10"
    if lo.hour == hi.hour and cycle(state, "hours", str(lo.hour), HOURS):
        yield "D12"
    count = bump(state, "day" + str(day))
    if count % 10 == 0:
        yield "D07"
    if count == 1:
        yield from bridge(state.setdefault("days", {}), day.toordinal(), [(30, "D05")])
        if bump(state, "weekdays" + str(week)) == 7:
            yield "D02"
        if bump(state, "monthdays" + str(month)) == calendar.monthrange(day.year, day.month)[1]:
            yield "D03"
        if bump(state, "year" + str(day.year)) == 365 + calendar.isleap(day.year):
            yield "D04"
        if day.month == day.day == 1:
            yield "D11"


def victories(p, f, color, won, gap):
    if not won:
        p["wins"] = 0
    if not f["reason"] or (f["winner"] and not won):
        p["unbeaten"] = 0
        return
    if not f["qualifies"]:
        return
    unbeaten = bump(p, "unbeaten")
    if unbeaten % 5 == 0:
        yield "S10"
    if unbeaten % 20 == 0:
        yield "S11"
    if not won:
        if gap >= 200:
            yield "S15"
        return
    streak = bump(p, "wins")
    for size, code in ((3, "V02"), (5, "V03"), (10, "V04")):
        if streak % size == 0:
            yield code
    if bump(p, "victories") % 100 == 0:
        yield "V01"
    if bump(p, color) % 100 == 0:
        yield "V11" if color == "white" else "V10"
    if gap >= 200:
        yield "V06"
    if gap >= 500:
        yield "V07"


def explore(p, pair, v, color, outcome, mate, day, week, variants):
    if v not in pair.setdefault("variants", {}):
        yield "E06"
    pair["variants"][v] = 1
    for code, enabled, block in [
        ("E01", True, 1),
        ("E03", outcome == "win", 1),
        ("E04", mate, 1),
        ("E05", True, 10),
        ("E13", outcome == "draw", 1),
    ]:
        if enabled and cycle(p, code, v, variants, block):
            yield code
    both = [x + c for x in variants for c in COLORS]
    if cycle(p, "E02", v + color, both):
        yield "E02"
    if outcome == "win" and cycle(p, "E12", v + color, both):
        yield "E12"
    periods = [("day", day, 3, "E07", "E10"), ("week", week, 5, "E08", "E09")]
    if outcome == "win":
        periods.append(("won", day, 3, "E11", "E14"))
    for prefix, when, limit, subset, full in periods:
        if when:
            group = p.setdefault(prefix + "Variants" + str(when), {})
            if v not in group:
                group[v] = 1
                if len(group) == limit:
                    yield subset
                if all(x in group for x in variants):
                    yield full


def community(p, pair, v, color, outcome, rematch, day, month, variants):
    games = bump(pair, "games")
    if games == 1:
        yield "C01"
        if bump(p, "met") % 10 == 0:
            yield "C02"
    if games % 10 == 0:
        yield "C03"
    previous = pair.get("last")
    if {previous, outcome} == {"win", "loss"}:
        yield "C04"
    if rematch:
        if previous == "draw":
            yield "C05"
        if pair.get("color") != color:
            yield "C06"
    pair.update(last=outcome, color=color)
    if cycle(pair, "C07", color, COLORS):
        yield "C07"
    if day:
        when = str(day)
        daily = bump(pair, "day" + when)
        if daily == 1:
            if bump(pair, "dates") % 5 == 0:
                yield "C08"
            if bump(p, "table" + when) == 5:
                yield "C12"
        if daily == 3:
            yield "C09"
    kinds = pair.setdefault("kinds", {})
    bump(kinds, v)
    if len(kinds) >= 4:
        for k in sorted(kinds, key=kinds.get, reverse=True)[:4]:
            kinds[k] -= 1
            if not kinds[k]:
                del kinds[k]
        yield "C10"
    if month:
        yield from bridge(pair.setdefault("months", {}), month, [(12, "C11")])
    if cycle(pair, "C13", v, variants):
        yield "C13"
    if cycle(pair, "C14", outcome, ("win", "loss", "draw")):
        yield "C14"


def apply_game(f, players, pairs, bots, variants=VARIANTS):
    """Mutate exactly two player and two directed pair records. Return level receipts."""
    seats = f["players"]
    states = [players.setdefault(key, {}) for key in seats]
    day, week, month = dates(f)
    prior = states[0].get("previous")
    rematch = bool(prior and prior == states[1].get("previous") and f["lo"] >= prior["at"])
    ratings = f["ratings"]
    if "gaps" not in f and not ratings and f["snapshot"] and all(p.get("recorded", f["lo"]) <= f["lo"] for p in states):
        ratings = [f["snapshot"][c + "_before"] for c in COLORS]
    receipts = []
    for i, color in enumerate(COLORS):
        uid, opponent = seats[i], seats[1 - i]
        p = states[i]
        pair = pairs.setdefault((uid, opponent), {})
        won = f["winner"] == color
        outcome = "win" if won else "loss" if f["winner"] else "draw"
        gap = ratings[1 - i] - ratings[i] if ratings else f.get("gaps", (0, 0))[i]
        codes = set(dedication(p, f, day, week, month))
        codes.update(victories(p, f, color, won, gap))
        if f["qualifies"]:
            codes.update(f["earned"][i])
            v = f["variant"]
            codes.update(explore(p, pair, v, color, outcome, won and f["reason"] == "checkmate", day, week, variants))
            if opponent not in bots and not f["bots"][1 - i]:
                codes.update(community(p, pair, v, color, outcome, rematch, day, month, variants))
            p["previous"] = {"at": f["at"], "game": f["game"]}
        p["recorded"] = max(f["recorded"], p.get("recorded", f["recorded"]))
        for code in sorted(codes):
            level = bump(p.setdefault("levels", {}), code)
            receipts.append(
                dict(
                    player=uid,
                    badge=code,
                    level=level,
                    previous=level - 1,
                    game=f["game"],
                    at=f["at"],
                    version=CATALOGUE[code]["version"],
                )
            )
    return receipts, bool(ratings or "gaps" in f)
