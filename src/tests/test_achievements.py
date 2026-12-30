"""Black-box archive, rule, worker and visibility tests for #218."""

from collections import Counter
from datetime import UTC, datetime, timedelta
from threading import Event
from types import SimpleNamespace
import os

import chess
from bson import ObjectId
from chess.variant import CrazyhouseBoard
from fastapi import HTTPException
from pymongo import MongoClient
import pytest

from app.achievements import api, evidence as ev, rules as r, store, worker, ratings

START = datetime(2024, 1, 1, 6, tzinfo=UTC)
IDS = [str(ObjectId()), str(ObjectId())]
ONE = timedelta(seconds=1)
CYCLE = "g1f3 g8f6 f3g1 f6g8 ".split()
MATE = "e2e4 e7e5 f1c4 b8c6 d1h5 g8f6 h5f7".split()
ASK = ["ASK_ANY", None, "HAS_ANY", "NONE"]
BAD = ["COMMON", "a1a5", "ILLEGAL_MOVE", "NONE"]


def game(moves=MATE, reason="checkmate", winner="white", at=START, variant="berkeley", code="ABCD23"):
    board = CrazyhouseBoard() if variant == "crazykrieg" else chess.Board()
    g = dict(
        _id=ObjectId(),
        game_code=code,
        rule_variant=variant,
        created_at=at,
        updated_at=at + ONE,
        state="completed",
        result=dict(winner=winner, reason=reason),
        white_turns=[],
        black_turns=[],
    )
    for i, color in enumerate(r.COLORS):
        g[color] = {"user_id": IDS[i], "username": color, "role": "user"}
    for i, uci in enumerate(moves):
        board.push_uci(uci)
        g[r.COLORS[i % 2] + "_turns"].append([["COMMON", uci, "REGULAR_MOVE", "NONE"]])
    g["engine_state"] = {"game_state": {"board_fen": board.fen(), "move_stack": moves}}
    return g


def archive(**kwargs):
    g = game(**kwargs)
    g["moves"] = [{"special_announcement": "NONE", "timestamp": g["created_at"]}]
    for color in r.COLORS:
        turns = g.pop(color + "_turns")
        g["engine_state"]["game_state"][color + "_scoresheet"] = {
            "moves_own": [
                [
                    [{"question_type": q, "chess_move": u}, {"main_announcement": a, "special_announcement": s}]
                    for q, u, a, s in turn
                ]
                for turn in turns
            ]
        }
    return g


def test_catalogue_and_ordered_streaks():
    assert len(r.CATALOGUE) == len(r.IDS) == 101
    assert Counter(k[0] for k in r.CATALOGUE) == dict(D=14, V=15, M=15, S=15, E=14, C=14, K=14)
    p = {}
    win = ev.facts(game())
    assert list(r.victories(p, win, "white", True, 199)) == []
    assert list(r.victories(p, win, "white", True, 200)) == ["V06"]
    loss = ev.facts(game([], "resignation", "black"))
    assert not list(r.victories(p, loss, "black", True, 550))
    assert "V02" in r.victories(p, win, "white", True, 0)
    assert not list(r.victories(p, loss, "white", False, 0))
    assert p["wins"] == p["unbeaten"] == 0
    calls = Counter(c for n in range(200) for c in r.victories(p, win, "white" if n < 100 else "black", True, 500))
    assert calls == dict(V01=2, V02=66, V03=40, V04=20, V06=200, V07=200, V10=1, V11=1, S10=40, S11=10)
    draw = ev.facts(game([], "agreement", None))
    assert list(r.victories(p, draw, "white", False, 200)) == ["S15"]
    assert p["wins"] == 0 and p["unbeaten"] == 201
    assert "S15" not in r.victories(p, draw, "white", False, 199)


def test_calendar_coverage_and_late_games():
    p = {}

    def play(at, until=None):
        f = {"n": 200, "lo": at, "hi": until or at}
        return list(r.dedication(p, f, *r.dates(f)))

    counts = Counter(c for n in range(366) for c in play(START + timedelta(days=n)))
    assert counts == dict(D08=366, D01=3, D02=52, D03=12, D04=1, D05=12, D09=366, D11=1, D13=13, D14=1)
    p.clear()
    assert "D10" in play(START.replace(hour=4))
    assert "D09" in play(START.replace(hour=5))
    assert "D09" not in play(START.replace(hour=7))
    assert sum("D12" in play(START.replace(hour=x)) for x in range(24)) == 1
    p.clear()
    assert sum("D06" in play(START) for _ in range(250)) == 2
    assert "D06" not in play(START + timedelta(days=32))
    assert sum("D07" in play(START) for _ in range(10)) == 1
    assert play(START, START + timedelta(days=60)) == ["D08"]
    assert "D12" not in play(START, START + timedelta(hours=1))
    seen = {}
    assert not any(r.bridge(seen, i, [(30, "D05")]) for i in range(29))
    assert r.bridge(seen, 30, [(30, "D05")]) == []
    assert r.bridge(seen, 29, [(30, "D05")]) == ["D05"]
    assert r.bridge(seen, 29, [(30, "D05")]) == []


def test_exploration_and_community():
    p, pair = {}, {}
    all_codes = Counter()
    for round_no in range(10):
        for v in r.VARIANTS:
            all_codes.update(
                r.explore(
                    p,
                    pair,
                    v,
                    r.COLORS[round_no % 2],
                    "draw" if round_no >= 8 else "win",
                    round_no < 8,
                    START.date(),
                    1,
                    r.VARIANTS,
                )
            )
    assert all_codes == dict(E01=10, E02=5, E03=8, E04=8, E05=1, E06=8, E07=1, E08=1, E09=1, E10=1, E11=1, E12=4, E13=2, E14=1)
    updated = (*r.VARIANTS, "future")
    for v in r.VARIANTS:
        assert "E01" not in r.explore(p, pair, v, "white", "draw", False, None, None, updated)
    assert "E01" in r.explore(p, pair, "future", "white", "draw", False, None, None, updated)
    p, pair = {}, {}
    earned = Counter()
    for i in range(36):
        earned.update(
            r.community(
                p,
                pair,
                r.VARIANTS[i % 8],
                r.COLORS[i % 2],
                ("win", "loss", "draw")[i % 3],
                i > 0,
                START.date() + timedelta(days=i // 3),
                1 + i // 3,
                r.VARIANTS,
            )
        )
    for _ in range(9):
        earned.update(r.community(p, {}, "berkeley", "white", "draw", False, START.date(), None, r.VARIANTS))
    assert earned == dict(
        C01=10, C02=1, C03=3, C04=12, C05=11, C06=35, C07=18, C08=2, C09=12, C10=9, C11=1, C12=1, C13=4, C14=12
    )
    assert list(r.community(p, {}, "berkeley", "white", "win", False, None, None, r.VARIANTS)) == ["C01"]


def test_result_evidence_and_attempts():
    for n in (199, 200, 201, 400):
        g = game((CYCLE * 100)[:n], "timeout", "black")
        g["white_turns"][0].insert(0, ASK)
        f = ev.facts(g)
        assert f["qualifies"] == (n >= 200)
        assert ("K01" in f["earned"][0]) == (n >= 200)
        assert ("K12" in f["earned"][1]) == (n >= 200)
        assert ("D08" in r.dedication({}, f, *r.dates(f))) == (n >= 200)
    g = game(CYCLE * 25, "too_many_reversible_moves", None)
    assert set(ev.facts(g)["earned"][0]) == {"K01", "K02", "S12", "S13", "S14"}
    g["white_turns"][25].insert(0, BAD)
    assert "K01" not in ev.facts(g)["earned"][0]
    g["white_turns"] = []
    assert "attempts" in ev.facts(g)["issues"]
    g = game(CYCLE * 50, "stalemate", None)
    f = ev.facts(g)
    assert {"S03", "S05"} <= set(f["earned"][0]) and "S05" not in f["earned"][1]
    g = game([], "stalemate", "black", variant="rand")
    f = ev.facts(g)
    assert f["qualifies"] and f["earned"] == [[], ["V12"]]
    g = game()
    g["created_at"] -= timedelta(days=1)
    assert set(ev.facts(g)["issues"]) == {"hour", "day"}
    g["achievement_start"] = {"at": START}
    assert ev.facts(g)["issues"] == []
    assert {"M05", "M15", "V05", "V12", "K05"} <= set(ev.facts(g)["earned"][0])
    g["engine_state"]["game_state"]["board_fen"] = "bad"
    del g["result"]
    assert set(ev.facts(g)["issues"]) == {"board", "result"}
    g = game(["e2e4", "a7a6", "e4e5", "d7d5", "e5d6"], "agreement", None)
    g["white_turns"][-1].insert(0, ASK)
    assert set(ev.facts(g)["earned"][0]) == {"K05", "K09", "K10"}
    g["white_turns"][-1].insert(1, BAD)
    assert set(ev.facts(g)["earned"][0]) == {"K09"}
    g = game(["e2e4", "d7d5", "e4d5", "e7e6", "P@d7"], "agreement", None, variant="crazykrieg")
    assert "K14" in ev.facts(g)["earned"][0]


def test_both_seats_and_intervening_games():
    players, pairs = {}, {}
    f = ev.facts(game())
    f["snapshot"] = {"white_before": 1200, "black_before": 1700}
    a, rated = r.apply_game(f, players, pairs, {IDS[1]})
    assert rated and {"V06", "V07"} <= {x["badge"] for x in a}
    assert all(x["player"] == IDS[1] for x in a if x["badge"][0] == "C")
    f["players"] = IDS[::-1]
    f["lo"] = f["hi"] = f["at"] + ONE
    a, _ = r.apply_game(f, players, pairs, {IDS[1]})
    assert "C06" in {x["badge"] for x in a}
    f["bots"] = [True, True]
    a, _ = r.apply_game(f, players, pairs, set())
    assert not any(x["badge"].startswith("C") for x in a)
    f = ev.facts(game([], "resignation", "black"))
    assert not r.apply_game(f, {}, {}, set())[1]


def position(fen, sequence, **extra):
    board = chess.Board(fen)
    end = board.copy()
    moves = sequence.split()
    for u in moves:
        end.push_uci(u)
    g = {c + "_turns": [[["COMMON", u, "REGULAR_MOVE", "NONE"]] for u in moves[i::2]] for i, c in enumerate(r.COLORS)}
    return ev.analyse({**g, **extra}, board, moves, end.fen())[0]


def test_board_patterns():
    assert [ev.direction(a, 0, a == 10) for a in [1, 8, 9, 10]] == ["rank", "file", "long", "knight"]
    assert ev.direction(10, 3, False) == "short"
    assert ev.direction(18, 11, False) == "short"
    assert {"M02", "M08", "M10", "M11", "M15"} <= position("6rk/6pp/8/6N1/8/8/8/K7 w - - 0 1", "g5f7")[0]
    assert {"M04", "M12"} <= position("6k1/5ppp/8/8/8/8/8/R5K1 w - - 0 1", "a1a8")[0]
    assert "K11" in position("7k/P7/8/8/8/8/8/K7 w - - 0 1", "a7a8r")[0]
    assert "V13" in position("7k/P7/8/8/8/8/8/K7 w - - 0 1", "a7a8q")[0]
    assert "V14" in position("4k3/8/8/8/8/8/8/R3K2R w KQ - 0 1", "e1g1")[0]
    assert "K08" in position("4k3/8/8/8/8/8/8/R3K2R w KQ - 0 1", "e1c1")[0]
    assert "K08" not in position("4k3/8/8/8/8/8/8/R3K2R w KQ - 0 1", "e1c1", white_turns=[])[0]
    assert "K04" in position("7k/8/8/8/8/8/4r3/4K3 w - - 0 1", "e1e2")[0]
    assert "K06" in position("4k3/3q4/8/3N4/8/8/8/K7 w - - 0 1", "d5f6")[0]
    assert "K07" in position("4k3/8/8/8/8/8/4B3/K3R3 w - - 0 1", "e2b5")[0]
    assert "K13" in position("4k3/8/8/8/8/8/4r2R/4K3 w - - 0 1", "h2e2")[0]
    assert {"S04", "V08", "S09"} <= position("3qk3/8/8/8/8/8/3r4/3QK3 w - - 0 1", "e1f1 d2d1 f1g2")[0]
    assert "S02" in position("7k/8/8/8/8/8/P7/K7 w - - 0 1", "a2a3")[0]
    assert "S01" in position("7k/8/8/8/8/8/8/K7 w - - 0 1", "a1a2")[0]
    assert (
        "S07"
        in position(
            "7k/8/8/8/8/8/R7/4K3 w - - 0 1",
            "a2a8 h8g7 a8a7 g7h8 a7a8 h8g7 a8a7 g7h8 a7a8 h8g7 a8a7 g7h8 a7a8 h8g7 a8a7 g7h8 a7a8 h8g7 a8a7",
        )[1]
    )


def test_recovery_and_mate_combinations(monkeypatch):
    special = "DRAW_INSUFFICIENT"
    g = game([], None, None)
    g.update(result=None, last=special)
    g["engine_state"]["game_state"]["board_fen"] = "7k/8/8/8/8/8/8/K7 w - - 0 1"
    monkeypatch.setattr(ev.chess, "Board", lambda: original(g["engine_state"]["game_state"]["board_fen"]))
    f = ev.facts(g)
    assert "recovered_draw" in f["issues"] and "S06" in f["earned"][0]
    board = original("4k3/8/8/1B6/8/8/8/K3R3 b - - 0 1")
    assert {"M03", "M04", "M06", "M07", "M09", "M13"} <= ev.mate_badges(board, chess.Move.from_uci("a7a8b"), True, False, False)
    assert "M14" in ev.mate_badges(board, chess.Move.from_uci("e1c1"), False, True, True)
    assert "M14" in ev.mate_badges(board, chess.Move.from_uci("e1g1"), False, True, True)
    assert "M01" in ev.mate_badges(original("4k3/3P4/8/8/8/8/8/K7 b - - 0 1"), chess.Move.from_uci("d6d7"), False, False, False)
    assert "M11" not in ev.mate_badges(
        original("8/4k3/8/8/8/8/8/K3R3 b - - 0 1"), chess.Move.from_uci("e2e1"), False, False, False
    )


original = chess.Board


def test_all_six_directions_and_queen_history():
    assert "V05" not in ev.facts(game("e2e4 d7d5 e4d5 d8d5".split(), winner="black"))["earned"][1]
    pair = {}
    for v in ["a", "a", "b", "c", "d"]:
        list(r.community({}, pair, v, "white", "win", False, None, None, r.VARIANTS))
    assert pair["kinds"] == {"a": 1}
    assert (
        "K03"
        in position(
            "4k3/8/8/8/3Q1N2/3N4/4B3/K3R3 w - - 0 1",
            "e2f1 e8f7 e1e7 f7e7 d4d6 e7e8 d6g6 e8d7 d3c5 d7c7 c5e6 c7b6 f4d5 b6c6 e6d8",
        )[0]
    )
    assert "V08" not in position("3qk3/8/8/8/8/8/3r4/3QK3 w - - 0 1", "e1f1 e8f8 f1e1 f8e8 " * 5 + "e1f1 d2d1 f1g2")[0]
    assert "S02" not in position("7k/8/8/8/8/8/PP6/K7 w - - 0 1", "a2a3")[0]
    assert "K05" in position("7k/8/8/8/8/8/8/rQ2K3 w - - 0 1", "b1a1")[0]


def test_elo_continuity():
    f = ev.facts(game())
    f["hi"] = f["lo"] + ONE
    f["recorded"] += ONE
    earlier = (START, ObjectId(), 1200, 1300)
    own = (f["recorded"], f["game"], 1300, 1400)
    assert ratings.bounds([earlier, own], f) == (1200, 1300)
    assert ratings.bounds([earlier, (START + ONE, ObjectId(), 1200, 1400), own], f) is None
    assert ratings.bounds([own], dict(f, lo=START + 4 * ONE)) is None
    times = {uid: [earlier, own] for uid in IDS}
    ratings.recover(f, times)
    assert f["gaps"] == [-100, -100] and "elo_interval" in f["issues"]
    f["issues"] = []
    ratings.recover(f, {uid: [own] for uid in IDS})
    assert f["gaps"] == [0, 0] and f["issues"] == []
    ratings.recover(dict(f, ratings=[1000, 1400]), {})


@pytest.fixture
def db():
    if os.getenv("RUN_MONGO_INTEGRATION") != "1":
        pytest.skip("Disposable replica set required")
    with MongoClient(os.environ["KRIEGSPIEL_TEST_MONGO_URI"], tz_aware=True) as client:
        database = client["kriegspiel_ci_test_achievements_" + str(ObjectId())]
        try:
            store.indexes(database)
            yield database
        finally:
            client.drop_database(database.name)


@pytest.fixture
async def motor(db, monkeypatch):
    from motor.motor_asyncio import AsyncIOMotorClient

    client = AsyncIOMotorClient(os.environ["KRIEGSPIEL_TEST_MONGO_URI"])
    monkeypatch.setattr(api, "require_db", lambda: client[db.name])
    try:
        yield client[db.name]
    finally:
        client.close()


def enqueue(db, g):
    db.game_archives.insert_one(g)
    doc = {"_id": g["_id"], "status": "pending", "live": True, "at": g["updated_at"]}
    db.achievement_jobs.insert_one(doc)
    return doc


@pytest.mark.integration
async def test_publication_and_permissions(db, motor, monkeypatch):
    with pytest.raises(HTTPException) as exc:
        await api.snapshot(motor)
    assert exc.value.status_code == 503
    with pytest.raises(HTTPException):
        await api.player(motor, "absent")
    with pytest.raises(HTTPException):
        api.identify("none")
    assert len(await api.catalogue()) == 101
    user = SimpleNamespace(id=IDS[1])
    with pytest.raises(HTTPException) as exc:
        await api.game_awards("LIVE01", user)
    assert exc.value.status_code == 404
    g = archive()
    await worker.capture(motor, g, START, None)
    assert g["achievement_start"]["elo"] is None
    db.users.insert_many(
        [{"_id": ObjectId(uid), "username": r.COLORS[i], "role": ["guest", "bot"][i]} for i, uid in enumerate(IDS)]
    )
    await worker.capture(motor, g, START, None)
    assert g["achievement_start"] == {"at": START, "elo": [1200, 1200]}
    db.game_archives.insert_one(g)
    stop = Event()
    stop.set()
    store.backfill(db, stop)
    assert not db.achievement_jobs.find_one(store.META).get("active")
    stop.clear()
    with monkeypatch.context() as m:
        m.setattr(store, "archive_rows", lambda *args: [])
        store.backfill(db, stop)
    assert await api.game_awards("abcd23", user) == {"status": "pending"}
    assert (await api.profile("white"))["items"] == []
    store.backfill(db, stop)
    store.backfill(db, stop)
    row = await api.game_awards(str(g["_id"]), user)
    assert row["population"] == 1 and row["groups"][0]["mine"] and not row["live"]
    assert "evidence" not in str(row)
    assert await api.earners("her-majesty", 1, 1) == dict(more=False, items=[])
    assert (await api.ladder("her-majesty", "", 0))["current"] == 0
    assert (await api.profile("WHITE"))["items"][0]["holders"] == 0
    db.users.update_one({"role": "guest"}, {"$set": {"role": "user", "username": "newname"}})
    store.sync_members(db)
    store.sync_members(db)
    assert (await api.profile("newname"))["population"] == 2
    earner = (await api.earners("her-majesty", 1, 1))["items"][0]
    assert (earner["username"], earner["game_code"]) == ("newname", g["game_code"])
    ladder = await api.ladder("her-majesty", "newname", 800)
    assert ladder["current"] == ladder["selected"] == ladder["items"][0]["holders"] == 1
    assert ladder["items"][0]["at"] == g["updated_at"].replace(tzinfo=None)
    assert ladder["items"][0]["game_code"] == g["game_code"]
    with pytest.raises(HTTPException):
        await api.earners("her-majesty", 1, 1, "expired")
    db.users.delete_many({})
    assert (await api.earners("her-majesty", 1, 1))["items"] == []
    store.sync_members(db)
    assert not (await api.snapshot(motor))["members"]


@pytest.mark.integration
async def test_ladder_first_dates_use_all_public_earners_and_preserve_personal_dates(db, motor):
    key = r.IDS["double-trouble"]
    g = ObjectId()
    members = [str(ObjectId()) for _ in range(26)]
    db.users.insert_many(
        [
            {"_id": ObjectId(uid), "username": f"player{i}", "role": "bot" if i == 25 else "user"}
            for i, uid in enumerate(members)
        ]
    )
    db.achievement_jobs.update_one(store.META, {"$set": {"active": g, "members": members}})
    db.achievement_progress.insert_one({"g": g, "player": members[0], "levels": {key: 1}})
    db.achievement_rarity.insert_one({"g": g, "badge": key, "hist": {"1": 24, "8": 1, "9": 1}})

    def award(uid, level, day, generation=g):
        return {"g": generation, "badge": key, "player": uid, "level": level, "at": START + timedelta(days=day)}

    db.achievement_awards.insert_many(
        [award(uid, 1, 2) for uid in members[:-1]]
        + [
            award(members[-1], 1, 1),  # Bot on the second page earned level 1 first.
            award(str(ObjectId()), 1, 0),  # Outside the public population.
            award(members[0], 1, 0, ObjectId()),  # Previous generation.
            award(members[-1], 8, 6),
            award(members[1], 8, 4),
            award(members[1], 9, 7),
        ]
    )
    day = START.replace(tzinfo=None)
    public = await api.ladder("double-trouble", "", 0)
    assert public["items"][0] == {"level": 1, "holders": 26, "at": None, "game_code": None, "first_at": day + timedelta(days=1)}
    assert public["items"][-1]["first_at"] == day + timedelta(days=4)
    personal = await api.ladder("double-trouble", "player0", 0)
    assert personal["items"][0] == {**public["items"][0], "at": day + timedelta(days=2)}
    assert personal["items"][-1] == public["items"][-1]
    last = await api.ladder("double-trouble", "player0", 9)
    assert last["items"] == [{"level": 9, "holders": 1, "at": None, "game_code": None, "first_at": day + timedelta(days=7)}]


@pytest.mark.integration
async def test_review_codes_follow_each_public_award_across_players_levels_and_pages(db, motor):
    users = [{"_id": ObjectId(), "username": f"player{i}", "role": "user"} for i in range(26)]
    users[0].update(role="admin", username="looks_like_a_bot")
    users[1]["role"] = users[-1]["role"] = "bot"
    db.users.insert_many(users)
    members = [str(u["_id"]) for u in users]
    generation = ObjectId()
    db.achievement_jobs.update_one(store.META, {"$set": {"active": generation, "members": members}})
    key = r.IDS["double-trouble"]
    db.achievement_progress.insert_one({"g": generation, "player": members[1], "levels": {key: 2}})
    # Same timestamp for every award, including two levels earned by the same player.
    games = [archive(code=code) for code in ("HUMAN1", "ROBOT1", "ROBOT2", "PAGE02", "LIVE01")]
    games[-1]["state"] = "active"
    db.game_archives.insert_many(games)
    sources = {0: games[0], 1: games[1], 2: games[-1], 25: games[3]}
    awards = [
        dict(g=generation, badge=key, level=1, player=uid, at=START, game=sources[i]["_id"] if i in sources else ObjectId())
        for i, uid in enumerate(members)
    ]
    db.achievement_awards.insert_many(awards + [dict(awards[1], level=2, game=games[2]["_id"])])

    first = await api.earners("double-trouble", 1, 1)
    assert first["more"] and len(first["items"]) == 25
    at = START.replace(tzinfo=None)
    assert first["items"][:4] == [
        {"username": "looks_like_a_bot", "is_bot": False, "at": at, "game_code": "HUMAN1"},
        {"username": "player1", "is_bot": True, "at": at, "game_code": "ROBOT1"},
        {"username": "player2", "is_bot": False, "at": at, "game_code": None},
        {"username": "player3", "is_bot": False, "at": at, "game_code": None},
    ]
    assert await api.earners("double-trouble", 1, 2) == {
        "more": False,
        "items": [{"username": "player25", "is_bot": True, "at": at, "game_code": "PAGE02"}],
    }
    second = await api.earners("double-trouble", 2, 1)
    assert second["items"] == [{"username": "player1", "is_bot": True, "at": at, "game_code": "ROBOT2"}]
    personal = await api.ladder("double-trouble", "player1", 0)
    assert [row["game_code"] for row in personal["items"]] == ["ROBOT1", "ROBOT2"]


@pytest.mark.integration
async def test_live_replay_and_transaction_rollback(db, motor):
    db.users.insert_many([{"_id": ObjectId(uid), "username": r.COLORS[i], "role": "user"} for i, uid in enumerate(IDS)])
    store.backfill(db, Event())
    first = archive(at=datetime.now(UTC).replace(month=4, day=10, hour=14) + timedelta(days=365))
    job = enqueue(db, first)
    db.achievement_jobs.update_one(job, {"$set": {"until": datetime.now(UTC) + ONE}})
    assert not store.consume(db)
    db.achievement_jobs.update_one(job, {"$set": {"until": START}})
    f = ev.facts(next(store.archive_rows(db, [job["_id"]])))

    def abort(s):
        store.complete(db, job, f, s)
        raise ValueError

    with pytest.raises(ValueError):
        store.transact(db, abort)
    assert not db.achievement_awards.count_documents({})
    assert store.consume(db) and not store.consume(db)
    store.transact(db, lambda s: store.complete(db, job, f, s))
    assert (await api.game_awards("abcd23", SimpleNamespace(id=IDS[0])))["live"]
    for n in range(1, 10):
        enqueue(db, archive(at=first["created_at"] + n * 2 * ONE))
        assert store.consume(db)
    ladder = await api.ladder("her-majesty", "white", 0)
    assert (ladder["current"], ladder["items"][0]["level"], ladder["items"][0]["holders"]) == (10, 9, 1)
    enqueue(db, archive(at=START.replace(month=2, hour=13), moves=[], reason="timeout", winner="black"))
    assert store.consume(db)
    assert db.achievement_jobs.find_one(store.META)["rebuild"]
    assert not store.consume(db)
    assert not (
        await api.game_awards(
            str(db.achievement_jobs.find_one({"evidence.reason": "timeout"})["_id"]), SimpleNamespace(id=IDS[0])
        )
    )["groups"]
    assert db.achievement_jobs.find_one(store.META)["audit"]["without_awards"] == 1
    enqueue(
        db,
        archive(
            at=(first["created_at"] + timedelta(days=2)).replace(month=3, hour=14) + timedelta(days=365),
            moves=[],
            reason="resignation",
            winner="black",
        ),
    )
    assert store.consume(db)
    assert (await api.ladder("her-majesty", "white", 0))["current"] == 10


@pytest.mark.integration
def test_rebuild_guards_and_large_batch(db, monkeypatch):
    rows = [ev.facts(game(at=START + i * ONE)) for i in range(125)]
    db.achievement_jobs.insert_many([dict(_id=g["game"], status="done", at=g["at"], evidence=g) for g in rows])
    dry = store.fold(db)
    receipts = []
    assert store.fold(db, observe=receipts.append) == dry
    assert dry["audit"]["awards"] == len(receipts) > 1000
    with pytest.raises(RuntimeError, match="changed"):
        store.publish(db, {})
    with monkeypatch.context() as m:
        m.setattr(type(db.achievement_awards), "count_documents", lambda *args: 0)
        with pytest.raises(RuntimeError, match="Incomplete"):
            store.publish(db, dry)
    with monkeypatch.context() as m:
        m.setattr(type(db.achievement_jobs), "update_one", lambda *args: SimpleNamespace(matched_count=0))
        with pytest.raises(RuntimeError, match="Concurrent"):
            store.publish(db, dry)
    with pytest.raises(RuntimeError, match="fence"):
        store.root_update(db, None, {"epoch": 500}, {})
    assert store.publish(db, dry) == dry


@pytest.mark.integration
async def test_worker_retry_and_stop(db, monkeypatch):
    w = worker.Worker(db)
    tries = []

    def run(d):
        tries.append(1)
        if len(tries) == 1:
            raise ValueError("transient failure")
        if len(tries) == 2:
            return True
        w.stopping.set()
        return False

    monkeypatch.setattr(worker, "consume", run)
    monkeypatch.setattr(w.stopping, "wait", lambda timeout: None)
    w.start()
    await w.task
    await w.shutdown()
    assert len(tries) == 3


@pytest.mark.integration
def test_claim_race_and_retry_diagnostics(db, monkeypatch):
    store.backfill(db, Event())
    job = enqueue(db, archive())
    with monkeypatch.context() as m:
        m.setattr(type(db.achievement_jobs), "update_one", lambda *args: SimpleNamespace(modified_count=0))
        assert not store.consume(db)
    with monkeypatch.context() as m:
        m.setattr(store, "archive_rows", lambda *args: iter([]))
        with pytest.raises(StopIteration):
            store.consume(db)
    assert db.achievement_jobs.find_one(job)["failure"] == "StopIteration"
    db.achievement_jobs.update_one(job, {"$set": {"until": START}})
    assert store.consume(db)
    assert "failure" not in db.achievement_jobs.find_one({"_id": job["_id"]})


@pytest.mark.integration
async def test_controlled_accounts_keep_history_outside_rarity(db, motor, monkeypatch):
    assert len(store.CONTROLLED) == 39
    monkeypatch.setattr(store, "CONTROLLED", {store.sha256(IDS[0].encode()).hexdigest()})
    db.users.insert_many([{"_id": ObjectId(uid), "username": r.COLORS[i], "role": "user"} for i, uid in enumerate(IDS)])
    db.game_archives.insert_one(archive())
    store.backfill(db, Event())
    assert (await api.profile("white"))["population"] == 1
    enqueue(db, archive(at=START + 4 * ONE))
    assert store.consume(db)
    db.users.update_one({"username": "white"}, {"$set": {"username": "changed"}})
    for force in [False, True]:
        store.sync_members(db, force)
        assert db.achievement_jobs.find_one(store.META)["members"] == [IDS[1]]
        ladder = await api.ladder("her-majesty", "changed", 0)
        assert ladder["current"] == 2 and ladder["items"][0]["holders"] == 0
        assert ladder["items"][0]["at"] and ladder["items"][0]["first_at"] is None
        assert (await api.earners("her-majesty", 1, 1))["items"] == []
