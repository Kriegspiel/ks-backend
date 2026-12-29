"""Arena policy, API and end-to-end transaction tests on the disposable replica set."""

import asyncio
from datetime import UTC, datetime, timedelta
import os
from types import SimpleNamespace

from bson import ObjectId
from fastapi import HTTPException
from httpx import ASGITransport, AsyncClient
from pymongo.errors import BulkWriteError, DuplicateKeyError, PyMongoError
import pytest
from pydantic import ValidationError

from app.models.game import CreateGameRequest
from app.models.tournament import TournamentSettings, Pairing, Bye
from app.models.user import UserModel
from app.services import arena
from app.services.clock_service import ClockService
from app.services.game_service import GameConflictError, GameValidationError, GameNotFoundError
from app.services.play_registry import backfill, reserve, reconcile_expiry, Availability
from app.services.tournaments import eligible, slot_key
from app.routers import tournaments as routes

NOW = datetime.now(UTC).replace(microsecond=0)
CONFIG = {"rule_variant": "berkeley", "minutes": 5, "duration": 30}
ONE = timedelta(seconds=1)
integration = pytest.mark.skipif(os.getenv("RUN_MONGO_INTEGRATION") != "1", reason="Requires disposable MongoDB")


def settings(**kwargs):
    return TournamentSettings(**{**CONFIG, **kwargs})


def test_format_settings_and_schedule():
    for key, value in (
        ("format", "swiss"),
        ("format", "round_robin"),
        ("name", "x" * 61),
        ("minutes", 10),
        ("duration", 90),
        ("rule_variant", "bughouse"),
        ("start", "2026-12-29T12:00:00"),
        ("increment", 0),
    ):
        with pytest.raises(ValidationError):
            settings(**{key: value})
    for values in (
        {"name": "chess.org"},
        {"name": "Ｏfficial party"},
        {"name": "Championship"},
        {"official": True},
        {"bot_ids": ["x"]},
        {"participants": "mixed"},
        {"participants": "bots", "bot_ids": ["x", "y"]},
        {"start": NOW + timedelta(days=31)},
        {"start": NOW - ONE},
    ):
        with pytest.raises(HTTPException):
            arena.settings_payload(settings(**values), NOW, False)
    assert arena.settings_payload(settings(start=NOW + timedelta(days=30)), NOW, False)["name"] == "Berkeley 5+10 Arena"
    assert arena.settings_payload(settings(name=" Official   Cup ", official=True), NOW, True)["name"] == "Official Cup"
    assert Pairing(id="p", white="a", black="b", round_number=4).game_code is None


def field(n=4):
    return dict(
        phase="live",
        participants="humans",
        official=False,
        completed=0,
        pairs=[],
        players={uid: arena.entrant(uid, uid, NOW) for uid in "abcdefgh"[:n]},
    )


def finish(event, a, b, winner, reason="resignation", **kwargs):
    pair = Pairing(id=str(ObjectId()), white=a, black=b, game_code="AAAAAA").model_dump()
    event["pairs"].append(pair)
    for uid in (a, b):
        event["players"][uid]["last"] = pair["id"]
    result = dict(winner=winner, reason=reason)
    arena.settle(event, pair, result, NOW, **kwargs)
    arena.settle(event, pair, result, NOW)
    return pair


def test_results_and_competition_ranks():
    e = field(8)
    for a, b in zip("abcd", "efgh"):
        finish(e, a, b, "white")
    finish(e, "a", "b", None, "stalemate")
    finish(e, "c", "d", "white")
    finish(e, "e", "f", "white", "opening")
    assert e["completed"] == 6
    rows, pending = arena.standings(e["players"])
    assert [r["rank"] for r in rows] == [1, 2, 2, 4, 5, 6, 6, 6]
    assert [r["medal"] for r in rows[:4]] == ["gold", "silver", "silver", None]
    assert rows[3]["wins"] == 1 and rows[4]["forfeits"] == 1 and not pending
    finish(e, "a", "b", "white", "opening")
    finish(e, "a", "b", "white", "opening")
    finish(e, "a", "b", "white", "opening")
    p = e["players"]["b"]
    assert p["status"] == "removed" and p["points"] == 1.5
    with pytest.raises(HTTPException):
        arena.queue(p, "join", NOW)
    assert any(r["id"] == "b" for r in arena.standings(e["players"])[0])
    small = field()
    finish(small, "a", "b", "white", "opening")
    assert not arena.standings(small["players"])[0]
    finish(small, "a", "b", "black")
    assert arena.standings(small["players"])[0][1]["medal"] is None
    finish(small, "a", "c", "black", "timeout", disconnected=True)
    assert small["players"]["a"]["status"] == "paused"
    finish(small, "a", "d", "black")
    finish(small, "b", "d", "white")
    assert any(r["medal"] == "bronze" for r in arena.standings(small["players"])[0])
    small["phase"] = "finishing"
    finish(small, "a", "b", "black", "opening")
    assert small["players"]["a"]["status"] == "finished"


def test_queue_disconnect_and_rematch():
    e = field(2)
    a, b = e["players"].values()
    finish(e, "a", "b", "white")
    arena.advance_queue(e["players"], NOW + 9 * ONE)
    assert not arena.candidates(e, NOW + 9 * ONE, {})
    arena.queue(a, "next", NOW + 9 * ONE)
    arena.advance_queue(e["players"], NOW + 10 * ONE)
    assert b["since"] == NOW + 10 * ONE
    assert not arena.candidates(e, NOW + 59 * ONE, {})
    assert arena.candidates(e, NOW + 60 * ONE, {})[0][1:] == ("b", "a")
    arena.queue(a, "heartbeat", NOW + 38 * ONE)
    arena.queue(b, "heartbeat", NOW + 40 * ONE)
    assert a["status"] == "queued" and b["status"] == "paused"
    arena.queue(b, "resume", NOW + 42 * ONE)
    arena.queue(b, "join", NOW + 43 * ONE)
    assert b["since"] == NOW + 42 * ONE
    arena.advance_queue(e["players"], NOW + 68 * ONE)
    assert a["status"] == "paused"
    arena.queue(a, "leave", NOW)
    assert a["status"] == "left"
    e["participants"] = "mixed"
    b["bot"] = True
    assert not arena.candidates(e, NOW + 100 * ONE, {"b"})
    arena.queue(a, "resume", NOW)
    assert not arena.candidates(e, NOW + 100 * ONE, {})
    p = finish(e, "b", "a", "black", "opening")
    assert p["outcome"] == "canceled" and not p["game_code"]
    arena.queue(b, "resume", NOW)
    assert not arena.candidates(e, NOW + 30 * ONE, {"b"})
    e["players"]["c"] = arena.entrant("c", "c", NOW)
    finish(e, "c", "b", "white", "opening")
    arena.queue(b, "resume", NOW)
    choices = arena.candidates(e, NOW + 3 * ONE, {"b"})
    assert choices[0][0][0] == 0 and choices[-1][1:] == ("a", "b")
    assert slot_key(NOW, False) < slot_key(NOW + ONE, True)
    assert slot_key(NOW, True) < slot_key(NOW, False)


def test_clock_deadlines_and_receipts():
    c = ClockService.seated(NOW, 5)
    for i, color in enumerate(("white", "black")):
        received = NOW + ONE * (45 + 50 * i)
        assert not ClockService.check_timeout(time_control=c, now=received)
        assert ClockService.check_timeout(time_control=c, now=c["opening_deadline"])["reason"] == "opening"
        c = ClockService.deduct_and_increment(
            time_control=c, mover_color=color, now=received, move_done=False, next_active_color=color
        )
        assert c["opening_deadline"] == received + 15 * ONE
        c = ClockService.deduct_and_increment(
            time_control=c,
            mover_color=color,
            now=received,
            move_done=True,
            completed_at=received + 5 * ONE,
            next_active_color="white" if i else "black",
        )
    assert "opening_deadline" not in c and c["white_remaining"] == c["black_remaining"] == 265


@pytest.fixture
async def runtime(test_app):
    api = test_app.state.tournaments
    assert api
    await api.shutdown()
    api.time = NOW
    api.now = lambda: api.time
    api.games.utcnow = api.now
    return api


async def client(app, name):
    http = AsyncClient(transport=ASGITransport(app=app), base_url="http://testserver")
    result = await http.post("/auth/register", json={"username": name, "password": "secret0123", "email": name + "@test.com"})
    assert result.status_code == 201, result.text
    return http


async def account(api, name="malik", role="user", **fields):
    data = dict(
        username=name,
        username_display=name,
        email=name + "@test.com",
        password_hash="unused",
        role=role,
        status="active",
        updated_at=NOW,
        last_active_at=NOW,
        created_at=NOW,
        **fields,
    )
    await api.db.users.insert_one(data)
    if role == "bot":
        api.discover(str(data["_id"]))
    return UserModel.from_mongo(data)


async def enter(api, event, user, action="join", token=""):
    return await api.action(event["code"], user, token, SimpleNamespace(action=action, tournament_id=event["id"]))


@integration
async def test_private_journey_real_boards(runtime, test_app, test_client):
    api = runtime
    alice, bob = await client(test_app, "alice"), await client(test_app, "bobby")
    base = "/api/tournaments"
    assert (await test_client.get(base + "?scope=mine")).status_code == 401
    conf = {**CONFIG, "start": (NOW + ONE).isoformat(), "private": True}
    event = (await alice.post(base, json=conf)).json()
    url = base + "/" + event["code"]
    headers = {"X-Tournament-Invitation": event["invitation"]}
    assert (await test_client.get(url)).status_code == 404
    assert (await test_client.get(base)).json()["events"] == []
    assert (await test_client.get(url, headers=headers)).json()["invitation"] is None
    assert (await test_client.get("/resolve/" + event["code"], headers=headers)).json()["kind"] == "tournament"
    assert (await test_client.get("/resolve/AAAAZZ")).status_code == 404
    updated = (await alice.patch(url + "/" + event["id"], json={**conf, "name": "Family"})).json()
    assert updated["name"] == "Family" and updated["invitation"] == event["invitation"]
    body = {"action": "join", "tournament_id": event["id"]}
    assert (await alice.post(url + "/entry", json=body)).status_code == 409
    api.time += ONE
    await api.tick()
    for http in (alice, bob, bob):
        assert (await http.post(url + "/entry", json=body, headers=headers)).status_code == 200
    await api.tick()
    await api.tick()
    board = (await alice.get(url)).json()
    (pair,) = board["pairs"]
    assert board["me"]["status"] == "playing"
    assert pair["game_id"] and pair["game_id"] != pair["id"]
    path = "/game/" + pair["game_code"]
    other = (await test_client.get(url, headers=headers)).json()
    assert other["pairs"][0]["game_code"] is None and other["pairs"][0]["game_id"] is None
    assert (await bob.get("/resolve/" + pair["game_code"])).json()["kind"] == "game"
    assert (await alice.get(path + "/state")).json()["clock"]["opening_remaining"] == 60
    for http in (alice, bob):
        assert (await http.post(path + "/spectators", json={"mode": "public"})).status_code == 200
    assert event["code"] not in (await test_client.get("/game/public/live")).text
    assert (await test_client.get(url, headers=headers)).json()["pairs"][0]["game_code"] == pair["game_code"]
    assert (await bob.post(path + "/resign")).status_code == 200
    await api.tick()
    board = (await alice.get(url)).json()
    assert board["standings"][0]["username"] == "alice" and board["me"]["status"] == "countdown"
    api.time += 10 * ONE
    await api.tick()
    assert (await alice.get(url)).json()["me"]["status"] == "queued"
    api.time += 1800 * ONE
    await api.tick()
    assert (await bob.get(url)).json()["phase"] == "completed"
    assert (await bob.get(base + "?scope=mine")).json()["events"][0]["code"] == event["code"]
    assert (await bob.get(base + "?scope=history")).json()["events"] == []
    assert (await test_client.get(base + "/stats/alice")).json() == dict(participations=1, victories=1, podiums=1)
    assert (await test_client.get(url)).status_code == 404
    assert (await test_client.get(url, headers=headers)).status_code == 200
    assert await api.db.game_archives.count_documents({}) == 1


@integration
async def test_schedule_edits_limits_and_cancel(runtime):
    api = runtime
    host = await account(api)
    other = await account(api, "peter")
    with pytest.raises(HTTPException):
        await api.configure(settings(), None)
    api.settings.ARENA_CREATION_ENABLED = False
    with pytest.raises(HTTPException):
        await api.configure(settings(), host)
    api.settings.ARENA_CREATION_ENABLED = True
    start = NOW + ONE * 1800
    future = await api.configure(settings(start=start), host)
    with pytest.raises(HTTPException):
        await enter(api, future, other, "cancel")
    with pytest.raises(HTTPException):
        await api.configure(settings(start=start - ONE), host)
    for i in (1, 2):
        await api.configure(settings(start=start + ONE * 1800 * i), host)
    with pytest.raises(HTTPException):
        await api.configure(settings(start=start + ONE * 1800 * 3), host)
    live = await api.configure(settings(), host)
    assert live["phase"] == "live"
    with pytest.raises(HTTPException):
        await enter(api, live, host, "resume")
    with pytest.raises(HTTPException):
        await enter(api, live, host, "cancel")
    await enter(api, future, host, "cancel")
    assert not await api.db.play_codes.find_one({"_id": future["code"]})
    api.time += timedelta(days=2)
    await api.tick()
    assert await api.db.tournaments.count_documents({}) == await api.db.play_codes.count_documents({}) == 0


@integration
async def test_finishing_opening_misses_and_back_to_back(runtime):
    api = runtime
    host = await account(api)
    other = await account(api, "guest123")
    event = await api.configure(settings(), host)
    second = await api.configure(settings(start=NOW + 1800 * ONE), host)
    api.time += 1799 * ONE
    await asyncio.gather(*(enter(api, event, p) for p in (host, other, other)))
    await api.tick()
    game = await api.db.games.find_one({})
    assert game["time_control"]["base"] == 300
    api.time += ONE
    await api.tick()
    assert (await api.find(second["code"], host.id, ""))["phase"] == "live"
    assert (await api.find(event["code"], host.id, ""))["phase"] == "finishing"
    api.time += 58 * ONE
    ref = game["game_code"]
    with api.games.receipts.register(ref, api.time):
        api.time += 4 * ONE
        await api.games._sweep_timeouts(now=api.time)
        moved = await api.games.execute_move(game_id=ref, user_id=game["white"]["user_id"], uci="e2e4")
        assert moved["move_done"] and moved["clock"]["white_remaining"] == 251
    persisted = await api.db.games.find_one({})
    assert persisted["time_control"]["opening_deadline"] == api.time + 60 * ONE
    api.time += 60 * ONE
    with pytest.raises(GameValidationError):
        await api.games.resign_game(game_id=ref, user_id=game["black"]["user_id"])
    assert not await api.db.games.find_one({})
    assert not await api.db.play_codes.find_one({"_id": ref})
    missed = await api.db.opening_misses.find_one({})
    assert missed["result"] == {"winner": "white", "reason": "opening"}
    await api.tick()
    assert not await api.db.opening_misses.find_one({})
    assert not await api.db.play_codes.find_one({"_id": event["code"]})
    assert not await api.db.game_archives.find_one({})
    assert not (await api.profile(host.username))["participations"]


@integration
async def test_multiple_live_games_misses_and_reversals(runtime):
    api = runtime
    a, b = await account(api), await account(api, "another")
    first = await api.configure(settings(), a)
    second = await api.configure(settings(), b)
    for e in (first, second):
        for user in (a, b):
            await enter(api, e, user)
    await api.tick()
    assert await api.db.games.count_documents({"state": "active"}) == 2
    initial = await api.find(first["code"], a.id, "")
    pair = initial["pairs"][0]
    api.time += 60 * ONE
    with pytest.raises(GameNotFoundError):
        await api.games.get_game_state(game_id=pair["game_code"], user_id=a.id)
    await api.games._sweep_timeouts(now=api.time)
    await api.tick()
    assert not await api.db.games.find_one({})
    e = await api.find(first["code"], a.id, "")
    assert e["players"][pair["white"]]["misses"] == 1
    for user in (a, b):
        await enter(api, first, user, "resume")
    for _ in range(3):
        api.time += 20 * ONE
        for user in (a, b):
            await enter(api, first, user, "heartbeat")
        await api.tick()
    updated = await api.find(first["code"], a.id, "")
    assert len(updated["pairs"]) == 2 and updated["pairs"][1]["black"] == pair["white"]
    assert await api.db.games.count_documents({}) == 1
    await api.games.resign_game(game_id=updated["pairs"][1]["game_id"], user_id=b.id)
    api.time += 1800 * ONE
    await api.tick()
    assert len((await api.listing("history", None, 0))["events"]) == 1
    assert not await api.db.opening_misses.find_one({})


@integration
async def test_bots_capacity_access_and_start_snapshot(runtime):
    api = runtime
    host = await account(api, llm_bot_tier="tier6")
    bot = await account(api, "simpleheuristics", "bot")
    premium = await account(api, "llm_haiku", "bot")
    admin = await account(api, "organizer", "admin", llm_bot_tier="tier6")
    with pytest.raises(HTTPException):
        await api.configure(settings(participants="mixed", bot_ids=[host.id]), host)
    immediate = await api.configure(settings(participants="mixed", bot_ids=[bot.id, premium.id]), host)
    scheduled = await api.configure(settings(participants="mixed", bot_ids=[premium.id], start=NOW + ONE * 1800), host)
    official = await api.configure(
        settings(participants="bots", bot_ids=[bot.id, premium.id], official=True, start=NOW + ONE), admin
    )
    await api.tick()
    assert not await api.db.games.find_one({})
    await api.db.users.update_many({"role": {"$in": ["user", "admin"]}}, {"$set": {"llm_bot_tier": "tier1"}})
    api.time += ONE
    await api.tick()
    assert not await api.db.tournaments.find_one({"game_code": official["code"]})
    await enter(api, immediate, host)
    await api.tick()
    game = await api.db.games.find_one({})
    assert game["llm_bot_tier"] == "tier6"
    assert not game.get("llm_bot_turn_limit")
    await api.games.resign_game(game_id=game["game_code"], user_id=host.id)
    await api.tick()
    await enter(api, immediate, host, "pause")
    await api.db.users.update_one(
        {"username": "llm_haiku"},
        {"$set": {"bot_profile.model_availability": {"ready": True, "checked_at": api.time, "provider": "anthropic"}}},
    )
    await api.tick()
    assert not await api.db.games.find_one({})
    await enter(api, immediate, host, "resume")
    await api.tick()
    assert await api.db.games.count_documents({}) == 1
    api.time += 1800 * ONE
    await api.tick()
    assert not await api.db.tournaments.find_one({"game_code": scheduled["code"]})
    assert not eligible({"username": "hidden", "bot_profile": {"listed": False}}, "berkeley", "tier1")


@integration
async def test_bot_slot_order_and_bot_only(runtime):
    api = runtime
    admin = await account(api, "organizer", "admin")
    player = await account(api)
    bot = await account(api, "searchbot", "bot")
    other = await account(api, "simpleheuristics", "bot")
    assert await api.capacities([bot.id, other.id]) == {bot.id: 1, other.id: 10}
    kwargs = dict(
        user_id=player.id,
        username=player.username,
        request=CreateGameRequest(opponent_type="bot", bot_id=bot.id, play_as="white"),
    )
    game = await api.games.create_game(**kwargs)
    with pytest.raises(GameConflictError):
        await api.games.create_game(**kwargs)
    api.time += ONE
    event = await api.configure(settings(official=True, participants="bots", bot_ids=[bot.id, other.id]), admin)
    with pytest.raises(HTTPException):
        await enter(api, event, player)
    await api.tick()
    await api.games.resign_game(game_id=game.game_id, user_id=player.id)
    await api.tick()
    assert not await api.db.games.find_one({})
    second = await api.games.create_game(**kwargs)
    await api.games.resign_game(game_id=second.game_id, user_id=player.id)
    await api.tick()
    board = await api.db.games.find_one({})
    assert board["white"]["role"] == board["black"]["role"] == "bot"
    assert not board.get("llm_bot_turn_limits")
    await api.games.resign_game(game_id=board["game_code"], user_id=bot.id)
    await api.tick()
    assert (await api.find(event["code"], admin.id, ""))["completed"] == 1


@integration
async def test_registry_conflict_expiry_and_reuse(runtime):
    api = runtime
    db = api.db
    user = await account(api)
    await db.play_health.delete_one({"_id": "codes-v1"})
    await db.game_archives.insert_one({"game_code": "ABCDEF"})
    await db.games.insert_one({"game_code": "ABCDEF"})
    with pytest.raises(BulkWriteError):
        await backfill(db)
    await db.games.delete_many({})
    await backfill(db)
    await backfill(db)
    event = {"game_code": "ABCDEF"}
    await reserve(db, event, "game", lambda s: db.games.insert_one(event, session=s))
    assert event["game_code"] != "ABCDEF"
    with pytest.raises(DuplicateKeyError):
        await reserve(db, {"game_code": "XWYXWY"}, "game", lambda s: db.games.insert_one(event, session=s))
    offer = await api.games.create_game(user_id=user.id, username=user.username, request=CreateGameRequest())
    await reconcile_expiry(db, NOW + timedelta(hours=1))
    assert await db.play_codes.find_one({"_id": offer.game_code})
    await db.games.delete_one({"game_code": offer.game_code})
    await reconcile_expiry(db, NOW + timedelta(hours=1))
    assert not await db.play_codes.find_one({"_id": offer.game_code})
    offer = await api.games.create_game(user_id=user.id, username=user.username, request=CreateGameRequest())
    await api.games._expire_waiting_games(now=NOW + timedelta(days=1))
    assert not await db.play_codes.find_one({"_id": offer.game_code})


@integration
async def test_recovery_intervals(runtime):
    api = runtime
    alice, bob = await account(api), await account(api, "bobby")
    refs = []
    for _ in range(2):
        offer = await api.games.create_game(
            user_id=alice.id, username=alice.username, request=CreateGameRequest(play_as="white")
        )
        await api.games.join_game(user_id=bob.id, username=bob.username, game_code=offer.game_code)
        refs.append(offer)
    health = api.availability
    health.last = NOW
    await health.interrupt(refs[0].game_code, NOW)
    await health.heartbeat(NOW + 2 * ONE)
    for i, ref in enumerate(refs):
        game = await api.db.games.find_one({"game_code": ref.game_code})
        assert game["time_control"]["opening_deadline"] == NOW + (62 - i * 2) * ONE
    await api.games._evict_cached_game(ObjectId(refs[1].game_id))
    restarted = Availability(api.db, api.games)
    await restarted.heartbeat(NOW + 20 * ONE)
    await restarted.heartbeat(NOW + 20 * ONE)
    assert await api.db.play_outages.count_documents({}) == 3
    await restarted.recover(NOW + 20 * ONE, {refs[1].game_code: NOW + 2 * ONE})
    api.time = NOW + 90 * ONE
    await api.games._sweep_timeouts(now=api.time)
    assert not await api.db.games.find_one({})
    assert not await api.db.game_archives.find_one({})


@integration
async def test_scheduler_exceptions_and_route_errors(runtime, monkeypatch, test_app):
    api = runtime
    request = SimpleNamespace(app=SimpleNamespace(state=SimpleNamespace()))
    with pytest.raises(HTTPException):
        routes.service(request, SimpleNamespace(headers={}))

    async def unavailable(*args):
        raise HTTPException(503)

    monkeypatch.setattr(routes, "get_current_user", unavailable)
    with pytest.raises(HTTPException):
        await routes.viewer(request, None)

    async def failing():
        raise RuntimeError()

    monkeypatch.setattr(api, "tick", failing)
    calls = 0

    async def sleep(_seconds):
        nonlocal calls
        calls += 1
        if calls == 2:
            raise asyncio.CancelledError

    monkeypatch.setattr(asyncio, "sleep", sleep)
    with pytest.raises(asyncio.CancelledError):
        await api.run()


@integration
async def test_retry_recovery_partial_failures_and_scheduling_race(runtime, test_app, monkeypatch):
    api = runtime
    await api.shutdown()
    await api.db.games.insert_one({"game_code": "ABCDEF", "result": {"reason": "opening"}, "state": "completed"})
    await api.prepare()
    assert not await api.db.games.find_one({})
    assert await api.capacities(["invalid"]) == {}
    a, b, c = [await account(api, name) for name in ("alice", "bobby", "carl")]
    event = await api.configure(settings(), a)
    for user in (a, b, c):
        await enter(api, event, user)
    await api.tick()
    assert await api.db.games.count_documents({}) == 1
    persisted = await api.db.games.find_one({})
    ref = persisted["game_code"]
    for side, move in (("white", "e2e4"), ("black", "e7e5")):
        await api.games.execute_move(game_id=ref, user_id=persisted[side]["user_id"], uci=move)
    await api.availability.interrupt(ref, NOW)
    await api.availability.heartbeat(NOW + ONE)
    with api.games.receipts.register(ref, NOW) as first, api.games.receipts.register(ref.lower(), NOW + ONE) as second:
        assert first is second
        assert api.games.receipts.cutoff(persisted, NOW + 2 * ONE) == NOW
    assert await api.join_ordinary({"_id": ObjectId()}, {"$set": persisted}) is None
    current = await api.find(event["code"], a.id, "")
    current["roster"] = [{"id": a.id, "limit": 25}]
    api.time = current["end"]
    await api.seat(current, a.id, b.id)
    times = iter([NOW, current["end"]])
    api.now = lambda: next(times)
    with pytest.raises(GameConflictError):
        await api.seat(current, a.id, b.id)
    api.now = lambda: NOW
    assert await api.db.games.count_documents({}) == 1
    alice = await client(test_app, "aliceagain")

    async def fail(**kwargs):
        raise PyMongoError()

    monkeypatch.setattr(api.games, "execute_move", fail)
    with pytest.raises(PyMongoError):
        await alice.post("/game/" + ref + "/move", json={"uci": "e2e4"})
    assert ref in api.games.receipts.interrupted


@integration
async def test_missed_bots_resume_only_on_discovery_and_legacy_cleanup(runtime):
    from app.routers.game import get_my_active_games

    api = runtime
    admin = await account(api, "officer", "admin")
    bots = {bot.id: bot for bot in [await account(api, "botone", "bot"), await account(api, "bottwo", "bot")]}
    event = await api.configure(settings(participants="bots", official=True, bot_ids=list(bots)), admin)
    api.time += 30 * ONE
    await api.tick()
    assert await api.db.games.count_documents({}) == 0
    for bot in bots.values():
        await get_my_active_games(limit=25, user=bot, game_service=api.games)
    await api.tick()
    game = await api.db.games.find_one({})
    uid = game["white"]["user_id"]
    api.time += 60 * ONE
    await api.games._sweep_timeouts(now=api.time)
    await api.tick()
    assert (await api.find(event["code"], admin.id, ""))["players"][uid]["status"] == "paused"
    await get_my_active_games(limit=25, user=bots[uid], game_service=api.games)
    await api.tick()
    assert (await api.find(event["code"], admin.id, ""))["players"][uid]["status"] == "queued"
    old = await api.db.games.insert_one({"state": "active", "move_number": 1, "updated_at": NOW - timedelta(days=7)})
    await api.db.play_codes.insert_one({"owner": old.inserted_id, "_id": "ABC123"})
    await api.games._expire_pre_start_active_games(now=api.time)
    assert not await api.db.play_codes.find_one({"owner": old.inserted_id})


async def test_discard_without_a_scheduler():
    from app.services.game_service import GameService

    game = {"_id": ObjectId(), "state": "completed", "result": {"reason": "opening", "winner": "black"}}
    db = SimpleNamespace(docs=[game])
    await GameService(db)._finalize_completed_game(game)
    assert not db.docs


@integration
async def test_universal_destinations_and_stale_invitations(runtime, test_client, monkeypatch):
    api = runtime
    a, b = await account(api), await account(api, "martin")
    game = await api.games.create_game(user_id=a.id, username=a.username, request=CreateGameRequest())
    assert (await api.resolve(game.game_code, None, ""))["path"] == "/join/" + game.game_code
    await api.games.delete_waiting_game(game_id=game.game_id, user_id=a.id)
    assert not await api.db.play_codes.find_one({"owner": ObjectId(game.game_id)})
    game = await api.games.create_game(user_id=a.id, username=a.username, request=CreateGameRequest())
    await api.games.join_game(user_id=b.id, username=b.username, game_code=game.game_code)
    assert (await api.resolve(game.game_code, None, ""))["path"].endswith("/watch")
    assert (await api.resolve(game.game_code, b.id, ""))["path"] == "/game/" + game.game_code
    await api.games.resign_game(game_id=game.game_id, user_id=b.id)
    assert (await api.resolve(game.game_code, None, ""))["path"].endswith("/review")
    await api.db.play_codes.insert_one({"_id": "XABCZZ", "owner": ObjectId(), "kind": "game"})
    assert (await test_client.get("/resolve/XABCZZ")).status_code == 404
    event = await api.configure(settings(), a)
    with pytest.raises(HTTPException):
        await api.find(event["code"], a.id, "expired-invitation")
    await api.db.users.delete_one({"_id": ObjectId(b.id)})
    with pytest.raises(HTTPException):
        await api.configure(settings(), b)
    other = await account(api, "steve")
    await enter(api, event, a)
    await enter(api, event, other)
    document = await api.find(event["code"], a.id, "")
    times = iter([NOW, NOW, document["end"]])
    api.now = lambda: next(times)
    with pytest.raises(GameConflictError):
        await api.seat(document, a.id, other.id)
    assert not await api.db.games.find_one({})


@integration
async def test_frozen_model_limits_in_human_games(runtime, monkeypatch):
    from app.services import tournaments

    api = runtime
    monkeypatch.setattr(tournaments, "llm_bot_ply_limit_for_tier", lambda tier: 1)
    admin = await account(api, llm_bot_tier="tier6")
    bot = await account(
        api,
        "llm_haiku",
        "bot",
        bot_profile={
            "display_name": "Haiku",
            "model_availability": {"ready": True, "checked_at": NOW, "provider": "anthropic"},
        },
    )
    event = await api.configure(settings(participants="mixed", bot_ids=[bot.id]), admin)
    await enter(api, event, admin)
    document = await api.find(event["code"], admin.id, "")
    await api.seat(document, admin.id, bot.id)
    board = document["pairs"][0]
    snapshot = await api.games.get_game_state(game_id=board["game_id"], user_id=bot.id)
    assert snapshot.llm_bot_ply_limit == 1
    await api.games.execute_move(game_id=board["game_id"], user_id=admin.id, uci="e2e4")
    snapshot = await api.games.get_game_state(game_id=board["game_id"], user_id=bot.id)
    assert snapshot.state == "completed" and snapshot.result["winner"] == "white"


def test_shared_round_format_contract():
    """Example published assignments. Swiss pairing rules and bye scores are format decisions."""

    def fixtures(seats, rounds):
        draws = []
        for number in range(1, rounds + 1):
            for board, (a, b) in enumerate(zip(seats[: len(seats) // 2], reversed(seats)), 1):
                identity = f"{number}-{board}"
                if a is None or b is None:
                    draws.append(Bye(id=identity, entrant=a or b, round_number=number, points=0))
                else:
                    draws.append(Pairing(id=identity, white=a, black=b, stage="main", round_number=number, board_number=board))
            seats = [seats[0], seats[-1], *seats[1:-1]]
        return draws

    swiss = fixtures(list("abcdefgh"), 4)
    robin = fixtures(list("abcdefgh"), 7)
    assert len(swiss) == 16 and len(robin) == 28
    assert len({frozenset((f.white, f.black)) for f in robin}) == 28
    assert all(f.game_id is None and f.started is None for f in swiss + robin)
    odd = fixtures([*"abcde", None], 5)
    assert sorted(f.entrant for f in odd if isinstance(f, Bye)) == list("abcde")
    assert sum(isinstance(f, Pairing) for f in odd) == 10
    with pytest.raises(ValidationError):
        Bye(id="bye", entrant="a", round_number=1, points=0, game_id="invalid")


@integration
async def test_busy_join_retries_use_immutable_identity(runtime):
    api = runtime
    user = await account(api)
    bot = await account(api, "singlebot", "bot")
    offer = await api.games.create_game(user_id=bot.id, username=bot.username, role="bot", request=CreateGameRequest())
    occupied = await api.games.create_game(
        user_id=user.id, username=user.username, request=CreateGameRequest(opponent_type="bot", bot_id=bot.id)
    )
    with pytest.raises(GameConflictError) as busy:
        await api.games.join_game(user_id=user.id, username=user.username, game_code=offer.game_code)
    assert busy.value.details == {"game_id": offer.game_id}
    await api.games.resign_game(user_id=user.id, game_id=occupied.game_id)
    joined = await api.games.join_game(user_id=user.id, username=user.username, game_code=offer.game_id)
    assert joined.game_code == offer.game_code


@integration
async def test_all_rules_and_simultaneous_human_boards(runtime):
    from typing import get_args
    from app.models.game import RuleVariant

    api = runtime
    a, b = await account(api), await account(api, "opponent")
    offer = await api.games.create_game(user_id=a.id, username=a.username, request=CreateGameRequest())
    await api.games.join_game(user_id=b.id, username=b.username, game_code=offer.game_id)
    for index, variant in enumerate(get_args(RuleVariant)):
        host = await account(api, f"host{index}")
        event = await api.configure(settings(rule_variant=variant), host)
        await asyncio.gather(enter(api, event, a), enter(api, event, a), enter(api, event, b))
        await api.tick()
        data = await api.find(event["code"], a.id, "")
        assert len(data["pairs"]) == 1
        board = data["pairs"][0]["game_id"]
        assert (await api.games.get_game_state(game_id=board, user_id=b.id)).state == "active"
        assert (await api.db.games.find_one({"_id": ObjectId(board)}))["rule_variant"] == variant
    assert await api.db.games.count_documents({"state": "active"}) == 9
    await api.games.resign_game(game_id=board, user_id=b.id)
    await api.tick()
    assert await api.db.games.count_documents({"state": "active"}) == 8
    assert (await api.games.get_game_state(game_id=offer.game_id, user_id=a.id)).state == "active"


@integration
async def test_unattended_opening_expires_after_recovery_without_a_poll(runtime):
    api = runtime
    a = await account(api, "idleone", "bot")
    b = await account(api, "idletwo", "bot")
    host = await account(api, "host", "admin")
    e = await api.configure(settings(official=True, participants="bots", bot_ids=[a.id, b.id]), host)
    await api.tick()
    game = await api.db.games.find_one({})
    await api.games._evict_cached_game(game["_id"])
    await api.games._sweep_timeouts(now=NOW, restore_regular_games=True)
    api.time = NOW + 60 * ONE
    await api.games.schedule_due_clocks(api.time)
    await asyncio.gather(*api.games._timeout_tasks.values())
    assert not await api.db.games.find_one({})
    await api.tick()
    record = await api.find(e["code"], host.id, "")
    assert record["pairs"][0]["outcome"] == "canceled"
    assert record["players"][game["white"]["user_id"]]["misses"] == 1
