from __future__ import annotations

import asyncio
import os
from uuid import uuid4

import pytest
from httpx import ASGITransport, AsyncClient

from app.services import game_service, spectators
from app.services.state_projection import spectator_calls

pytestmark = [
    pytest.mark.integration,
    pytest.mark.skipif(os.getenv("RUN_MONGO_INTEGRATION") != "1", reason="Requires disposable MongoDB"),
]


async def player(app, name=None):
    client = AsyncClient(transport=ASGITransport(app=app), base_url="http://testserver")
    if name:
        response = await client.post(
            "/auth/register", json={"username": name, "password": "test1234", "email": f"{name}@example.org"}
        )
        assert response.status_code == 201, response.text
    return client


async def match(app, variant="wild16"):
    white, black = await player(app, "alice"), await player(app, "bob")
    code = (await white.post("/game/create", json={"play_as": "white", "rule_variant": variant})).json()["game_code"]
    assert (await black.post(f"/game/join/{code}")).status_code == 200
    return white, black, f"/game/{code}"


def viewer(**kwargs):
    return {"viewer": str(uuid4()), **kwargs}


async def test_consent_link_restrictions_and_public_projection(test_app, monkeypatch):
    white, black, url = await match(test_app)
    guest = await player(test_app)
    member = await player(test_app, "carol")
    controls, watch = url + "/spectators", url + "/watch"
    public = "/game/public/live"
    before = (await white.get(url + "/state")).json()
    assert (await white.get(controls)).json() == dict(
        white="off", black="off", effective="off", link=None, requests=[], registered=[], guests=0
    )
    assert (await member.get(controls)).status_code == 403
    assert (await member.post(controls, json={"mode": "public"})).status_code == 403
    assert (await guest.get(controls)).status_code == 401
    assert (await guest.post(watch, json=viewer())).json() == {"status": "off"}
    assert (await guest.get(public)).json() == []
    assert (await white.post(watch, json=viewer())).json() == {"status": "participant"}
    assert (await white.post(controls, json={"mode": "bad"})).status_code == 422
    first = (await white.post(controls, json={"mode": "public"})).json()
    assert first["effective"] == "off"
    link = first["link"]
    assert len(link) > 32
    assert (await black.post(controls, json={"mode": "link"})).json()["link"] == link
    assert (await guest.get(public)).json() == []
    assert (await guest.post(watch, json=viewer(link="ä"))).json() == {"status": "link"}
    ticket = viewer(link=link)
    response = await guest.post(watch, json=ticket)
    assert response.headers["cache-control"] == "private, no-store"
    start = response.json()
    assert start["status"] == "live" and start["turn"] == "white" and start["calls"] == []
    assert start["moves"] == [] and start["created_at"]
    assert "rnbqkbnr" in start["boards"]["full"] and "RNBQKBNR" in start["boards"]["full"]
    assert "rnbqkbnr" not in start["boards"]["white"] and "RNBQKBNR" not in start["boards"]["black"]
    assert (await guest.post(watch, json=ticket)).json()["cursor"] == "0"
    assert (await white.get(controls)).json()["guests"] == 1
    after = (await white.get(url + "/state")).json()
    assert after.pop("clock")["white_remaining"] <= before.pop("clock")["white_remaining"]
    assert after == before
    assert link not in str((await member.get(url)).json())
    for path in ("/state", "/moves", "/review"):
        assert (await member.get(url + path)).status_code in (400, 403, 409)
    assert (await member.post(url + "/move", json={"uci": "e2e4"})).status_code == 403
    assert (await black.post(controls, json={"mode": "public"})).json()["effective"] == "public"
    assert (await guest.get(public)).json() == [
        {"game_code": start["game_code"], "white": "alice", "black": "bob", "rule_variant": "wild16"}
    ]
    assert (await member.post(watch, json=viewer())).json()["status"] == "live"
    assert (await member.post(watch, json=viewer())).json()["status"] == "live"
    assert (await white.get(controls)).json()["registered"] == ["carol"]
    monkeypatch.setattr(game_service, "WAIT_SECONDS", 0.01)
    assert (await guest.post(watch, json={**ticket, "cursor": "0"})).json() == {"status": "unchanged"}
    monkeypatch.setattr(game_service, "WAIT_SECONDS", 5)
    pending = asyncio.create_task(guest.post(watch, json={**ticket, "cursor": "0"}))
    await asyncio.sleep(0.05)
    private = await white.post(url + "/move", json={"uci": "e2e5"})
    assert private.json()["announcement"] == "ILLEGAL_MOVE"
    assert (await asyncio.wait_for(pending, 1)).json() == {"status": "refresh"}
    watched = (await guest.post(watch, json=ticket)).json()
    assert watched["clock"]["white_remaining"] <= start["clock"]["white_remaining"]
    assert watched["boards"] == start["boards"] and watched["move_number"] == start["move_number"]
    assert watched["cursor"] == "1" and watched["turn"] == "white"
    assert watched["calls"] == [{"color": "white", "messages": ["Illegal move"]}]
    [rejected] = watched["moves"]
    assert rejected["ply"] == 1 and rejected["uci"] == "e2e5" and not rejected["move_done"]
    assert rejected["answer"]["main"] == "ILLEGAL_MOVE" and rejected["replay_fen"] == start["boards"]
    assert (await white.post(url + "/move", json={"uci": "e2e4"})).status_code == 200
    result = await guest.post(watch, json={**ticket, "cursor": watched["cursor"]})
    latest = result.json()
    assert latest["calls"][1] == {"color": "white", "messages": ["Move complete"]}
    assert latest["turn"] == "black" and latest["cursor"] == "2"
    first, move = latest["moves"]
    assert first == rejected
    assert (move["ply"], move["uci"], move["replay_fen"]) == (2, "e2e4", latest["boards"])
    assert "allowed_moves" not in result.text and "scoresheet" not in result.text and link not in result.text
    assert (await white.post(controls, json={"mode": "link"})).json()["registered"] == []
    assert (await guest.get(public)).json() == []
    assert (await member.post(watch, json=viewer())).json() == {"status": "link"}
    assert (await white.post(controls, json={"mode": "off"})).json()["guests"] == 0
    assert (await guest.post(watch, json=ticket)).json() == {"status": "off"}
    await test_app.state.game_service._evict_cached_game(next(iter(test_app.state.game_service._cache)))
    assert (await black.get(controls)).json()["link"] == link
    assert (await white.post(controls, json={"mode": "link"})).json()["link"] == link
    assert (await guest.post(watch, json=ticket)).json()["moves"] == latest["moves"]
    monkeypatch.setattr(spectators, "monotonic", lambda: 1e14)
    assert (await white.get(controls)).json()["guests"] == 0
    await white.post(controls, json={"mode": "public"})
    assert (await white.post(url + "/resign")).status_code == 200
    assert (await guest.get(public)).json() == []
    assert (await guest.post(watch, json=ticket)).json() == {"status": "ended"}
    assert "spectators" not in await test_app.state.db.game_archives.find_one({})
    assert (await white.get(controls)).status_code == 404
    assert (await white.post(controls, json={"mode": "public"})).status_code == 404
    assert (await member.post(watch + "/request")).status_code == 404


async def test_two_independent_approvals_and_revocation(test_app):
    white, black, url = await match(test_app)
    guest = await player(test_app)
    viewer_user = await player(test_app, "carol")
    controls, watch = url + "/spectators", url + "/watch"
    await white.post(controls, json={"mode": "public"})
    await black.post(controls, json={"mode": "approval"})
    link = (await white.get(controls)).json()["link"]
    ticket = viewer(link=link)
    assert (await guest.post(watch + "/request")).status_code == 401
    assert (await guest.post("/auth/guest")).status_code == 201
    assert (await guest.post(watch + "/request")).status_code == 403
    assert (await white.post(watch + "/request")).status_code == 403
    assert (await viewer_user.post(watch, json=ticket)).json() == {"status": "approval"}
    for _ in range(2):
        assert (await viewer_user.post(watch + "/request")).json() == {"status": "pending"}
    assert (await black.post(controls, json={"request_id": str(uuid4()), "approve": True})).status_code == 409
    [item] = (await black.get(controls)).json()["requests"]
    assert item["username"] == "carol"
    decision = dict(approve=True, request_id=item["request_id"])
    assert (await black.post(controls, json=decision)).json()["requests"][0]["black"]
    assert (await viewer_user.post(watch, json=ticket)).json() == {"status": "pending"}
    assert (await white.post(controls, json=decision)).json()["requests"][0]["white"]
    assert (await viewer_user.post(watch, json=ticket)).json()["status"] == "live"
    assert (await guest.post(watch, json=ticket)).json() == {"status": "approval"}
    listening = asyncio.create_task(viewer_user.post(watch, json={**ticket, "cursor": "0"}))
    await asyncio.sleep(0.05)
    assert not listening.done()
    assert (await black.post(controls, json={**decision, "approve": False})).json()["registered"] == []
    assert (await asyncio.wait_for(listening, 1)).json() == {"status": "refresh"}
    assert (await viewer_user.post(watch, json=ticket)).json() == {"status": "approval"}
    assert (await white.post(controls, json=decision)).status_code == 409
    await black.post(controls, json={"mode": "public"})
    assert (await guest.post(watch, json=ticket)).json()["status"] == "live"
    assert (await white.get(controls)).json()["guests"] == 1


@pytest.mark.parametrize("mode", ["link", "public"])
async def test_approved_viewer_keeps_access_until_off(test_app, mode):
    white, black, url = await match(test_app)
    approved, pending = await player(test_app, "carol"), await player(test_app, "dana")
    controls, watch = url + "/spectators", url + "/watch"
    await white.post(controls, json={"mode": "public"})
    await black.post(controls, json={"mode": "approval"})
    for member in (approved, pending):
        assert (await member.post(watch + "/request")).json() == {"status": "pending"}
    requests = (await white.get(controls)).json()["requests"]
    decisions = {item["username"]: dict(request_id=item["request_id"], approve=True) for item in requests}
    await white.post(controls, json=decisions["dana"])
    await white.post(controls, json=decisions["carol"])
    [grant, _] = (await black.post(controls, json=decisions["carol"])).json()["requests"]
    assert (await approved.post(watch, json=viewer())).json()["status"] == "live"

    wider = (await black.post(controls, json={"mode": mode})).json()
    assert wider["effective"] == mode
    assert wider["requests"] == [grant]
    assert wider["registered"] == ["carol"]
    assert (await approved.post(watch, json=viewer())).json()["status"] == "live"
    assert (await black.post(controls, json=decisions["dana"])).status_code == 409
    ticket = viewer(link=wider["link"])
    assert (await pending.post(watch, json=ticket)).json()["status"] == "live"

    # Approvals belong to the game, independently of a viewer's current connection.
    service = test_app.state.game_service
    await service._evict_cached_game(next(iter(service._cache)))
    restricted = (await black.post(controls, json={"mode": "approval"})).json()
    assert restricted["requests"] == [grant]
    assert (await approved.post(watch, json=viewer())).json()["status"] == "live"
    assert (await pending.post(watch, json=ticket)).json() == {"status": "approval"}

    off = (await white.post(controls, json={"mode": "off"})).json()
    assert off["requests"] == off["registered"] == []
    assert (await approved.post(watch, json=ticket)).json() == {"status": "off"}
    await white.post(controls, json={"mode": "approval"})
    assert (await approved.post(watch, json=ticket)).json() == {"status": "approval"}
    assert (await white.post(controls, json=decisions["carol"])).status_code == 409


async def test_bot_controls_and_waiting_games(test_app):
    white = await player(test_app, "alice")
    bot = await player(test_app)
    registered = await bot.post(
        "/auth/bots/register", json=dict(username="newbot", display_name="New Bot", owner_email="bot@test.org")
    )
    assert registered.status_code == 201, registered.text
    bot.headers["Authorization"] = "Bearer " + registered.json()["api_token"]
    game = (await bot.post("/game/create", json={"play_as": "black"})).json()
    url = "/game/" + game["game_code"]
    controls, watch = url + "/spectators", url + "/watch"
    assert (await white.get(controls)).status_code == 403
    assert (await white.post(controls, json={"mode": "link"})).status_code == 409
    assert (await bot.post(watch, json=viewer())).json() == {"status": "ended"}
    assert (await white.post("/game/join/" + game["game_code"])).status_code == 200
    assert (await white.post(controls, json={"mode": "public"})).json()["effective"] == "off"
    assert (await bot.post(controls, json={"mode": "link"})).json()["effective"] == "link"
    assert (await bot.post("/bots/profile", json={"follow_human_spectators": True})).status_code == 200
    assert (await white.post(controls, json={"mode": "approval"})).json()["black"] == "approval"
    member = await player(test_app, "dana")
    await member.post(watch + "/request")
    [item] = (await white.get(controls)).json()["requests"]
    response = await white.post(controls, json=dict(request_id=item["request_id"], approve=True))
    assert response.json()["requests"][0]["black"]
    assert (await member.post(watch, json=viewer())).json()["status"] == "live"
    assert (await white.post(controls, json={"mode": "link"})).json()["registered"] == ["dana"]
    assert (await white.post(controls, json=dict(request_id=item["request_id"], approve=False))).json()["requests"] == []
    assert (await member.post(watch, json=viewer())).json() == {"status": "link"}
    await white.post(controls, json={"mode": "approval"})
    assert (await member.post(watch, json=viewer())).json() == {"status": "approval"}
    assert (await bot.post("/bots/profile", json={"follow_human_spectators": False})).status_code == 200
    assert (await white.post(controls, json={"mode": "public"})).json()["black"] == "approval"


def test_public_calls_include_next_turn_not_coordinates():
    assert spectator_calls([
        {"color": "white", "next_turn_pawn_tries": 1},
        {"color": "black", "can_i_notice": "white"},
        {"color": "white", "uci": "e2e4"},
    ]) == [
        {"color": "black", "messages": ["1 pawn try"]},
        {"color": "white", "messages": ["White can capture with a pawn"]},
    ]


async def test_stale_lobby_query_cannot_relist_private_or_completed_games(test_app, monkeypatch):
    white, black, url = await match(test_app)
    service = test_app.state.game_service
    await white.post(url + "/spectators", json={"mode": "public"})
    await black.post(url + "/spectators", json={"mode": "public"})
    oid = next(iter(service._cache))

    async def stale_rows(*_args):
        yield {"_id": oid}

    monkeypatch.setattr(service._checkpoints, "find", stale_rows)
    await white.post(url + "/spectators", json={"mode": "off"})
    assert await service.public_games() == []
    await white.post(url + "/resign")
    assert await service.public_games() == []


def test_every_pair_of_player_settings_uses_the_more_restrictive_choice():
    modes = ["off", "approval", "link", "public"]
    for i, white in enumerate(modes):
        for j, black in enumerate(modes):
            assert spectators.effective({"white": white, "black": black}) == modes[min(i, j)]


async def test_live_review_includes_public_attempts_but_never_opens_player_transcripts(test_app):
    white, black, url = await match(test_app, "berkeley_any")
    guest = await player(test_app)
    for seat in [white, black]:
        assert (await seat.post(url + "/spectators", json={"mode": "public"})).is_success
    for seat, uci in [(white, "e2e4"), (black, "e7e5")]:
        assert (await seat.post(url + "/move", json={"uci": uci})).json()["move_done"]
    assert (await white.post(url + "/ask-any")).is_success
    attempt = (await white.post(url + "/move", json={"uci": "e4e5"})).json()
    assert attempt["announcement"] == "ILLEGAL_MOVE"
    snapshot = (await guest.post(url + "/watch", json=viewer())).json()
    assert snapshot["cursor"] == "4"
    first, second, question, rejected = snapshot["moves"]
    assert first["replay_fen"] != second["replay_fen"]
    assert question["question_type"] == "ASK_ANY" and question["uci"] is None
    assert rejected["uci"] == "e4e5" and not rejected["move_done"]
    assert rejected["answer"]["main"] == "ILLEGAL_MOVE"
    assert rejected["replay_fen"] == second["replay_fen"] == snapshot["boards"]
    assert (await white.post(url + "/move", json={"uci": "g1f3"})).is_success
    latest = (await guest.post(url + "/watch", json=viewer(cursor="4"))).json()
    assert latest["moves"][:-1] == snapshot["moves"]
    assert latest["moves"][-1]["replay_fen"] == latest["boards"] != snapshot["boards"]
    assert [item["ply"] for item in latest["moves"]] == [1, 2, 3, 4, 5]
    for seat, opponent_move in [(white, "e7e5"), (black, "e4e5")]:
        redacted = (await seat.get(url + "/moves")).json()["moves"]
        assert all(item["replay_fen"] is None and item["uci"] != opponent_move for item in redacted)
        assert (await seat.post(url + "/watch", json=viewer())).json() == {"status": "participant"}
    await black.post(url + "/spectators", json={"mode": "off"})
    assert (await guest.post(url + "/watch", json=viewer(cursor="5"))).json() == {"status": "off"}
    await white.post(url + "/resign")
    assert (await white.get(url + "/review")).json()["transcript"]["moves"] == latest["moves"]


async def test_wild16_watch_matches_review_without_exposing_retries_to_either_opponent(test_app, monkeypatch):
    white, black, url = await match(test_app)
    guest = await player(test_app)
    service = test_app.state.game_service
    now = service.utcnow()
    monkeypatch.setattr(service, "utcnow", lambda: now)
    for seat, uci in [(white, "e2e4"), (black, "d7d5")]:
        assert (await seat.post(url + "/move", json={"uci": uci})).json()["move_done"]
    assert (await white.post(url + "/move", json={"uci": "e4f5"})).json()["announcement"] == "ILLEGAL_MOVE"
    for seat in (white, black):
        assert (await seat.post(url + "/spectators", json={"mode": "public"})).is_success

    watch = url + "/watch"
    ticket = viewer()
    snapshot = (await guest.post(watch, json=ticket)).json()
    assert [move["uci"] for move in snapshot["moves"]] == ["e2e4", "d7d5", "e4f5"]
    assert snapshot["cursor"] == "3" and snapshot["turn"] == "white"
    assert snapshot["moves"][2]["replay_fen"] == snapshot["moves"][1]["replay_fen"] == snapshot["boards"]

    async def player_view(client):
        return [(await client.get(url + path)).json() for path in ("", "/state", "/moves")]

    for mover, opponent, rejected, legal in [(white, black, "e4e6", "e4d5"), (black, white, "a7a4", "g8f6")]:
        before = await player_view(opponent)
        user_id = (await opponent.get("/auth/session")).json()["user_id"]
        events = await service.subscribe_game_events(game_id=url.split("/")[-1], user_id=user_id)
        assert events.queue.get_nowait()["type"] == "connected"
        headers = {"Idempotency-Key": str(uuid4())}
        for _ in range(2):
            reply = await mover.post(url + "/move", json={"uci": rejected}, headers=headers)
            assert reply.json()["announcement"] == "ILLEGAL_MOVE"
        assert events.queue.empty()
        assert await player_view(opponent) == before
        assert (await opponent.post(watch, json=ticket)).json() == {"status": "participant"}
        retry = (await guest.post(watch, json={**ticket, "cursor": snapshot["cursor"]})).json()
        assert retry["moves"][:-1] == snapshot["moves"]
        assert retry["moves"][-1]["uci"] == rejected and not retry["moves"][-1]["move_done"]
        assert retry["boards"] == snapshot["boards"] == retry["moves"][-1]["replay_fen"]
        assert retry["turn"] == snapshot["turn"] and retry["move_number"] == snapshot["move_number"]
        assert retry["cursor"] == str(len(snapshot["moves"]) + 1)
        assert (await mover.post(url + "/move", json={"uci": legal})).json()["move_done"]
        assert events.queue.get_nowait()["type"] == "game_changed" and events.queue.empty()
        await service.unsubscribe_game_events(events)
        snapshot = (await guest.post(watch, json=viewer())).json()
        assert snapshot["moves"][:-1] == retry["moves"]
        assert snapshot["moves"][-1]["uci"] == legal
        assert rejected not in str(await player_view(opponent))
        assert all(row["move_done"] for row in (await opponent.get(url + "/moves")).json()["moves"])

    assert [move["ply"] for move in snapshot["moves"]] == list(range(1, 8))
    assert (await black.post(url + "/spectators", json={"mode": "off"})).is_success
    assert (await guest.post(watch, json=ticket)).json() == {"status": "off"}
    assert (await white.post(url + "/resign")).is_success
    assert (await white.get(url + "/review")).json()["transcript"]["moves"] == snapshot["moves"]
