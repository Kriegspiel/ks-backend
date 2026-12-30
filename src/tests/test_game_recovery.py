"""Normal participant API operations against independent instances of GameService."""
import asyncio
from copy import deepcopy
from datetime import UTC, datetime, timedelta
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest
from app.models.spectators import Watch
from app.services.engine_adapter import (
    _serialize_legacy_game_state, deserialize_game_state, deserialize_scoresheet, serialize_game_state,
)
from app.services.engine_state_migration import canonicalize_game_document
from app.services.game_service import GameConflictError, GameForbiddenError, GameNotFoundError, GameService, GameValidationError
from app.services.state_projection import reconstruct_scoresheets_from_moves
from tests.test_game_service import FakeGamesCollection, active_game_doc


NOW = datetime(2026, 11, 1, 12, 30, 0, 123000, tzinfo=UTC)
VARIANTS = ["berkeley", "berkeley_any", "cincinnati", "wild16", "rand", "english", "dutch", "crazykrieg"]


def runtime(games, archives=None):
    service = GameService(games, archives)
    service.utcnow = lambda: NOW
    return service


async def observe(service, gid, user):
    state = await service.get_game_state(game_id=gid, user_id=user)
    return (state.model_dump(mode="json"), (await service.get_game(game_id=gid)).model_dump(mode="json"),
            (await service.get_game_transcript(game_id=gid, user_id=user)).model_dump(mode="json"))


@pytest.mark.asyncio
@pytest.mark.parametrize("variant", VARIANTS)
async def test_lost_move_reply_replays_after_opponent_plays_and_multiple_restarts(variant):
    games = FakeGamesCollection()
    doc = active_game_doc(rule_variant=variant)
    games.docs.append(doc)
    gid = doc["game_code"]
    action = dict(game_id=gid, user_id="u1", uci="e2e4", action_id=str(uuid4()))
    server = runtime(games)
    # The write completes, then the process disappears before a reply is delivered.
    async def stop_before_delivery(*args, **kwargs):
        raise ConnectionError("lost reply")
    server._publish_game_event = stop_before_delivery
    with pytest.raises(ConnectionError):
        await server.execute_move(**action)
    revision = doc["play_checkpoint"]
    replay = runtime(games)
    expected = await replay.execute_move(**action)
    assert expected["move_done"] and expected["turn"] == "black"
    assert doc["play_checkpoint"] == revision and len(doc["moves"]) == 1
    # IDs are private to the authenticated player. The other seat can use the same UUID.
    await replay.execute_move(**{**action, "user_id": "u2", "uci": "e7e5"})
    stored = deepcopy(doc)
    resumed = runtime(games)
    resumed.utcnow = lambda: NOW + timedelta(seconds=5)
    event = await resumed.subscribe_game_events(game_id=gid, user_id="u1")
    event.queue.get_nowait()
    assert await resumed.execute_move(**action) == expected
    assert doc == stored and event.queue.empty()
    for user in ("u1", "u2"):
        assert await observe(replay, gid, user) == await observe(runtime(games), gid, user)
    with pytest.raises(GameConflictError, match="different request"):
        await resumed.execute_move(**{**action, "uci": "d2d4"})
    with pytest.raises(GameForbiddenError):
        await resumed.execute_move(**{**action, "user_id": "outsider"})


@pytest.mark.asyncio
@pytest.mark.parametrize("variant,pawn_move", [("wild16", "e7e6"), *((v, "e7e5") for v in VARIANTS)])
async def test_start_restores_regular_views_before_serving_requests(variant, pawn_move, monkeypatch):
    games = FakeGamesCollection()
    doc = active_game_doc(rule_variant=variant)
    other = active_game_doc(rule_variant=variant, white_role="bot", black_role="bot")
    other["game_code"] = "BKT234"
    games.docs.extend([doc, other])
    gid = doc["game_code"]
    old = runtime(games)
    for user, move in (("u1", "e2e4"), ("u2", pawn_move), ("u1", "g1f3")):
        assert (await old.execute_move(game_id=gid, user_id=user, uci=move))["move_done"]
    if variant == "wild16" and pawn_move == "e7e5":
        assert (await old.execute_move(game_id=gid, user_id="u2", uci="e5e4"))["announcement"] == "ILLEGAL_MOVE"
    expected = [await observe(old, gid, user) for user in ("u1", "u2")]
    saved = deepcopy(games.docs)

    service = runtime(games)
    await service.start()
    try:
        entry = service._cache[doc["_id"]]
        assert not entry.dirty and not entry.state_projection_cache
        assert other["_id"] not in service._cache
        find = AsyncMock(wraps=games.find_one)
        monkeypatch.setattr(games, "find_one", find)
        assert [await observe(service, gid, user) for user in ("u1", "u2")] == expected
        stream = await service.subscribe_game_events(game_id=gid, user_id="u1")
        assert stream.queue.get_nowait()["move_number"] == 4
        find.assert_not_awaited()
    finally:
        await service.shutdown()
    assert games.docs == saved


@pytest.mark.asyncio
async def test_wild16_both_histories_restore_private_sheet_suggestions_and_public_calls():
    white_views = []
    for black_move in ("e7e6", "e7e5"):
        games = FakeGamesCollection()
        doc = active_game_doc(rule_variant="wild16")
        games.docs.append(doc)
        service = runtime(games)
        gid = doc["game_code"]
        async def play(user, uci):
            return await service.execute_move(game_id=gid, user_id=user, uci=uci, action_id=str(uuid4()))
        for user, uci in [("u1", "a2a4"), ("u2", "a7a5"), ("u1", "e2e4"), ("u2", black_move), ("u1", "g1f3")]:
            assert (await play(user, uci))["move_done"]
        if black_move == "e7e5":
            assert not (await play("u2", "e5e4"))["move_done"]
        assert (await play("u2", "g8f6"))["move_done"]
        before_white, before_black = [await observe(service, gid, u) for u in ("u1", "u2")]
        assert "a4a5" in before_white[0]["allowed_moves"]
        opponent = await service.subscribe_game_events(game_id=gid, user_id="u2")
        connected = opponent.queue.get_nowait()
        checkpoint = doc["play_checkpoint"]
        key = dict(game_id=gid, user_id="u1", uci="a4a5", action_id=str(uuid4()))
        result = await service.execute_move(**key)
        assert not result["move_done"] and result["announcement"] == "ILLEGAL_MOVE"
        assert doc["play_checkpoint"] != checkpoint and opponent.queue.empty()
        cold = runtime(games)
        assert await cold.execute_move(**key) == result
        assert (await cold.subscribe_game_events(game_id=gid, user_id="u2")).queue.get_nowait() == connected
        assert before_black == await observe(cold, gid, "u2")
        warm = await observe(service, gid, "u1")
        assert warm == await observe(cold, gid, "u1")
        state = warm[0]
        assert state["move_number"] == 7 and state["turn"] == "white"
        assert "a4a5" not in state["allowed_moves"] and state["clock"] == before_white[0]["clock"]
        last_turn = state["scoresheet"]["turns"][-1]["white"]
        assert [row["move_uci"] for row in last_turn if row["kind"] == "illegal_move"] == ["a4a5"]
        white_views.append((state["scoresheet"], state["allowed_moves"], state["your_fen"], state["clock"]))
    assert white_views[0] == white_views[1]


@pytest.mark.asyncio
async def test_ask_resign_and_timeout_replay_their_original_outcomes_even_from_archive():
    games, archives = FakeGamesCollection(), FakeGamesCollection()
    doc = active_game_doc()
    games.docs.append(doc)
    action = dict(game_id=doc["game_code"], user_id="u1", action_id=str(uuid4()))
    ask = await runtime(games, archives).execute_ask_any(**action)
    rev = doc["play_checkpoint"]
    assert await runtime(games, archives).execute_ask_any(**action) == ask
    assert doc["play_checkpoint"] == rev
    with pytest.raises(GameConflictError):
        await runtime(games, archives).resign_game(**action)
    resign = {**action, "action_id": str(uuid4())}
    result = await runtime(games, archives).resign_game(**resign)
    assert not games.docs and archives.docs[0]["play_checkpoint"] != rev
    assert await runtime(games, archives).resign_game(**resign) == result
    assert await runtime(games, archives).execute_ask_any(**action) == ask
    timed = active_game_doc()
    timed["time_control"].update(white_remaining=0, last_updated_at=NOW)
    games.docs.append(timed)
    for _ in range(2):
        with pytest.raises(GameValidationError, match="Game timed out"):
            await runtime(games, archives).execute_move(game_id=str(timed["_id"]), user_id="u1", uci="e2e4", action_id="late")


@pytest.mark.asyncio
async def test_concurrent_workers_match_the_winning_receipt_and_keep_it_private():
    games = FakeGamesCollection()
    doc = active_game_doc()
    games.docs.append(doc)
    gid = str(doc["_id"])
    async def action(server, key):
        return await server.execute_move(game_id=gid, user_id="u1", uci="e2e4", action_id=key)
    servers = [runtime(games) for _ in range(3)]
    for server in servers:
        await server.get_game_state(game_id=gid, user_id="u1")
    key = str(uuid4())
    assert await action(servers[0], key) == await action(servers[1], key)
    with pytest.raises(GameConflictError, match="Game changed"):
        await action(servers[2], str(uuid4()))
    assert len(doc["moves"]) == 1
    assert key not in str(await observe(runtime(games), gid, "u2"))


@pytest.mark.asyncio
@pytest.mark.parametrize("pawn_move", ["e7e6", "e7e5"])
async def test_refresh_replays_lost_reply_without_waiting_for_private_save(pawn_move, monkeypatch):
    games = FakeGamesCollection()
    doc = active_game_doc(rule_variant="wild16")
    games.docs.append(doc)
    gid = doc["game_code"]
    server = runtime(games)
    assert (await server.execute_move(game_id=gid, user_id="u1", uci="e2e4"))["move_done"]
    assert (await server.execute_move(game_id=gid, user_id="u2", uci=pawn_move))["move_done"]
    action = dict(game_id=gid, user_id="u1", uci="g1f3", action_id=str(uuid4()))
    saved = await server.execute_move(**action)
    assert saved["move_done"]
    revision = doc["play_checkpoint"]
    events = await server.subscribe_game_events(game_id=gid, user_id="u1")
    events.queue.get_nowait()

    entered, release = asyncio.Event(), asyncio.Event()
    save = server._replace_game_if_current

    async def wait_for_disk(candidate, state, token):
        entered.set()
        await release.wait()
        return await save(candidate, state, token)

    monkeypatch.setattr(server, "_replace_game_if_current", wait_for_disk)
    find = AsyncMock(wraps=games.find_one)
    monkeypatch.setattr(games, "find_one", find)
    private = None
    if pawn_move == "e7e5":
        private = asyncio.create_task(server.execute_move(game_id=gid, user_id="u2", uci="e5e4"))

    try:
        if private is not None:
            await asyncio.wait_for(entered.wait(), 2)
        assert await asyncio.wait_for(server.execute_move(**action), 2) == saved
        state = await server.get_game_state(game_id=gid, user_id="u1")
        assert (state.move_number, state.turn) == (4, "black")
        assert doc["play_checkpoint"] == revision and events.queue.empty()
        find.assert_not_awaited()
    finally:
        release.set()
        if private is not None:
            rejected = await private
    if private is not None:
        assert rejected["announcement"] == "ILLEGAL_MOVE"
    assert (await server.execute_move(game_id=gid, user_id="u2", uci="g8f6"))["move_done"]
    assert events.queue.get_nowait()["move_number"] == 5
    assert events.queue.empty()


@pytest.mark.asyncio
@pytest.mark.parametrize("second_command", ["same_move", "new_move", "ask-any"])
async def test_waiting_action_checks_receipts_again_after_concurrent_commit(second_command, monkeypatch):
    games = FakeGamesCollection()
    doc = active_game_doc()
    games.docs.append(doc)
    server = runtime(games)
    action = dict(game_id=doc["game_code"], user_id="u1", uci="e2e4", action_id=str(uuid4()))
    if second_command == "same_move":
        next_action = server.execute_move(**action)
    elif second_command == "new_move":
        next_action = server.execute_move(**{**action, "action_id": str(uuid4())})
    else:
        next_action = server.execute_ask_any(game_id=action["game_id"], user_id="u1", action_id=str(uuid4()))
    entered, release = asyncio.Event(), asyncio.Event()
    save = server._replace_game_if_current

    async def wait_for_disk(candidate, state, token):
        entered.set()
        await release.wait()
        return await save(candidate, state, token)

    monkeypatch.setattr(server, "_replace_game_if_current", wait_for_disk)
    first = asyncio.create_task(server.execute_move(**action))
    try:
        await asyncio.wait_for(entered.wait(), 2)
        second = asyncio.create_task(next_action)
        await asyncio.sleep(0)
        assert not second.done()
    finally:
        release.set()
        original = await first
    if second_command == "same_move":
        assert await second == original
    else:
        with pytest.raises(GameValidationError) as exc:
            await second
        assert exc.value.code == "NOT_YOUR_TURN"
    assert len(doc["moves"]) == len(doc["action_receipts"]) == 1


@pytest.mark.asyncio
@pytest.mark.parametrize("command", ["move", "ask-any"])
async def test_nonparticipants_cannot_act_in_a_waiting_game(command):
    games = FakeGamesCollection()
    doc = active_game_doc()
    doc["state"] = "waiting"
    games.docs.append(doc)
    service = runtime(games)
    args = dict(game_id=doc["game_code"], user_id="outsider")
    request = service.execute_move(**args, uci="e2e4") if command == "move" else service.execute_ask_any(**args)
    with pytest.raises(GameForbiddenError, match="Only participants can mutate"):
        await request


@pytest.mark.asyncio
async def test_restored_wild16_state_counts_only_public_history_rows():
    games = FakeGamesCollection()
    doc = active_game_doc(rule_variant="wild16")
    games.docs.append(doc)
    gid = doc["game_code"]
    original = runtime(games)
    for user, move in (("u1", "e2e4"), ("u2", "e7e5"), ("u1", "g1f3")):
        assert (await original.execute_move(game_id=gid, user_id=user, uci=move))["move_done"]
    assert (await original.execute_move(game_id=gid, user_id="u2", uci="e5e4"))["announcement"] == "ILLEGAL_MOVE"
    white_before = await observe(original, gid, "u1")
    black_before = await observe(original, gid, "u2")

    # The old raw row is retained internally alongside the exact own scoresheet.
    doc["moves"].append({"ply": 4, "uci": "e5e4", "color": "black", "move_done": False, "announcement": "ILLEGAL_MOVE"})
    restored = runtime(games)
    assert await observe(restored, gid, "u1") == white_before
    assert await observe(restored, gid, "u2") == black_before

    assert (await restored.execute_move(game_id=gid, user_id="u2", uci="g8f6"))["move_done"]
    assert len(doc["moves"]) == 5
    for service in (restored, runtime(games)):
        state, _, transcript = await observe(service, gid, "u1")
        assert state["ply_count"] == len(transcript["moves"]) == 4


@pytest.mark.asyncio
async def test_old_wild16_scoresheets_reconstruct_private_attempt_for_its_owner_only():
    games = FakeGamesCollection()
    doc = active_game_doc(rule_variant="wild16")
    games.docs.append(doc)
    gid = doc["game_code"]
    original = runtime(games)
    for user, move in (("u1", "e2e4"), ("u2", "e7e5"), ("u1", "g1f3")):
        assert (await original.execute_move(game_id=gid, user_id=user, uci=move))["move_done"]
    assert (await original.execute_move(game_id=gid, user_id="u2", uci="e5e4"))["announcement"] == "ILLEGAL_MOVE"
    native = [await observe(original, gid, user) for user in ("u1", "u2")]

    doc["engine_state"] = _serialize_legacy_game_state(
        deserialize_game_state(doc["engine_state"]), include_scoresheets=False,
    )
    # Older records can omit the actor and occupy an extra raw ply.
    doc["moves"].append({"ply": 4, "uci": "e5e4", "move_done": False, "announcement": "ILLEGAL_MOVE"})
    assert [await observe(runtime(games), gid, user) for user in ("u1", "u2")] == native

    doc["engine_state"] = canonicalize_game_document(doc)
    converted = runtime(games)
    assert [await observe(converted, gid, user) for user in ("u1", "u2")] == native
    assert (await converted.execute_move(game_id=gid, user_id="u2", uci="g8f6"))["move_done"]
    views = [await observe(runtime(games), gid, user) for user in ("u1", "u2")]
    assert views[0][0]["ply_count"] == views[1][0]["ply_count"] == 4
    second_turn = next(turn for turn in views[1][0]["scoresheet"]["turns"] if turn["turn"] == 2)
    assert second_turn["black"][-2]["kind"] == "illegal_move"


@pytest.mark.asyncio
async def test_previously_converted_wild16_scoresheet_respects_private_attempts_and_turns():
    games = FakeGamesCollection()
    doc = active_game_doc(rule_variant="wild16")
    games.docs.append(doc)
    original = runtime(games)
    gid = doc["game_code"]
    for user, move in (("u1", "e2e4"), ("u2", "e7e5"), ("u1", "g1f3"), ("u2", "e5e4"), ("u2", "g8f6")):
        await original.execute_move(game_id=gid, user_id=user, uci=move)
    expected = [await observe(original, gid, user) for user in ("u1", "u2")]

    old_moves = doc["moves"]
    old_moves.insert(3, {"ply": 4, "uci": "e5e4", "color": "black", "move_done": False, "announcement": "ILLEGAL_MOVE"})
    old_moves[4]["ply"] = 5
    old_scores = reconstruct_scoresheets_from_moves(old_moves)
    engine = deserialize_game_state(doc["engine_state"])
    engine._whites_scoresheet = deserialize_scoresheet(old_scores["white"], fallback_color="white")
    engine._blacks_scoresheet = deserialize_scoresheet(old_scores["black"], fallback_color="black")
    doc["engine_state"] = serialize_game_state(engine)

    restored = runtime(games)
    assert [await observe(restored, gid, user) for user in ("u1", "u2")] == expected
    assert len(doc["moves"]) == 5


@pytest.mark.asyncio
@pytest.mark.parametrize("command", ["move", "ask-any"])
@pytest.mark.parametrize("opponent_move", ["e5e4", "g8f6"])
async def test_out_of_turn_reply_uses_the_committed_turn_during_a_save(command, opponent_move, monkeypatch):
    games = FakeGamesCollection()
    doc = active_game_doc(rule_variant="wild16")
    games.docs.append(doc)
    server = runtime(games)
    gid = doc["game_code"]
    for user, move in (("u1", "e2e4"), ("u2", "e7e5"), ("u1", "g1f3")):
        assert (await server.execute_move(game_id=gid, user_id=user, uci=move))["move_done"]
    entered, release = asyncio.Event(), asyncio.Event()
    save = server._replace_game_if_current

    async def wait_for_disk(candidate, state, token):
        entered.set()
        await release.wait()
        return await save(candidate, state, token)

    monkeypatch.setattr(server, "_replace_game_if_current", wait_for_disk)
    write = asyncio.create_task(server.execute_move(game_id=gid, user_id="u2", uci=opponent_move))
    try:
        await asyncio.wait_for(entered.wait(), 2)
        args = dict(game_id=gid, user_id="u1", action_id=str(uuid4()))
        retry = server.execute_move(**args, uci="b1c3") if command == "move" else server.execute_ask_any(**args)
        with pytest.raises(GameValidationError) as exc:
            await asyncio.wait_for(retry, 2)
        assert exc.value.code == "NOT_YOUR_TURN"
        assert doc["turn"] == "black"
        assert not doc.get("action_receipts")
    finally:
        release.set()
        outcome = await write
    assert outcome["move_done"] == (opponent_move == "g8f6")


@pytest.mark.asyncio
async def test_out_of_turn_request_still_commits_an_expired_clock():
    games = FakeGamesCollection()
    doc = active_game_doc()
    doc["time_control"].update(white_remaining=0, last_updated_at=NOW)
    games.docs.append(doc)
    service = runtime(games)
    with pytest.raises(GameValidationError, match="Game timed out"):
        await service.execute_move(game_id=doc["game_code"], user_id="u2", uci="e7e5")
    assert doc["state"] == "completed"
    assert doc["result"] == {"winner": "black", "reason": "timeout"}


@pytest.mark.asyncio
@pytest.mark.parametrize("failure", ["before_write", "lost_ack", "cancelled"])
async def test_private_save_failure_keeps_other_seats_committed_view(failure, monkeypatch):
    games = FakeGamesCollection()
    doc = active_game_doc(rule_variant="wild16")
    games.docs.append(doc)
    server = runtime(games)
    gid = doc["game_code"]
    for user, move in (("u1", "e2e4"), ("u2", "e7e5"), ("u1", "g1f3")):
        assert (await server.execute_move(game_id=gid, user_id=user, uci=move))["move_done"]
    white_before = await observe(server, gid, "u1")
    black_before = await server.get_game_state(game_id=gid, user_id="u2")
    entry = server._cache[doc["_id"]]
    white_projection = entry.state_projection_cache["white"]
    events = await server.subscribe_game_events(game_id=gid, user_id="u1")
    events.queue.get_nowait()
    action = dict(game_id=gid, user_id="u2", uci="e5e4", action_id=str(uuid4()))
    entered, release = asyncio.Event(), asyncio.Event()
    replace = server._replace_game_if_current

    async def lose_acknowledgement(candidate, state, token):
        if failure != "before_write":
            assert await replace(candidate, state, token)
        entered.set()
        await release.wait()
        raise OSError("private checkpoint confirmation failed")

    monkeypatch.setattr(server, "_replace_game_if_current", lose_acknowledgement)
    write = asyncio.create_task(server.execute_move(**action))
    try:
        await asyncio.wait_for(entered.wait(), 2)
    finally:
        if failure == "cancelled":
            write.cancel()
        release.set()
        with pytest.raises(asyncio.CancelledError if failure == "cancelled" else OSError):
            await write
    monkeypatch.setattr(server, "_replace_game_if_current", replace)
    assert server._cache[doc["_id"]] is entry and not entry.discarded
    assert entry.unconfirmed_private_save is not None

    find = AsyncMock(wraps=games.find_one)
    monkeypatch.setattr(games, "find_one", find)
    assert await observe(server, gid, "u1") == white_before
    assert events.queue.empty()
    find.assert_not_awaited()

    if failure != "lost_ack":
        black = await server.get_game_state(game_id=gid, user_id="u2")
        assert ("e5e4" in black.allowed_moves) == (failure == "before_write")
        if failure == "before_write":
            assert black == black_before

    stored = doc.get("action_receipts", {}).get(f"u2:{action['action_id']}")
    reply = await server.execute_move(**action)
    assert reply["announcement"] == "ILLEGAL_MOVE"
    if stored is not None:
        assert reply == stored["reply"]
    assert len(doc["action_receipts"]) == 1
    assert entry.unconfirmed_private_save is None
    assert entry.state_projection_cache["white"] is white_projection
    assert await observe(server, gid, "u1") == white_before
    assert events.queue.empty()

    assert (await server.execute_move(game_id=gid, user_id="u2", uci="g8f6"))["move_done"]
    assert events.queue.get_nowait()["move_number"] == 5


async def game_with_unconfirmed_private_save(monkeypatch):
    games = FakeGamesCollection()
    doc = active_game_doc(rule_variant="wild16")
    games.docs.append(doc)
    server = runtime(games)
    gid = doc["game_code"]
    for user, move in (("u1", "e2e4"), ("u2", "e7e5"), ("u1", "g1f3")):
        assert (await server.execute_move(game_id=gid, user_id=user, uci=move))["move_done"]
    action = dict(game_id=gid, user_id="u2", uci="e5e4", action_id=str(uuid4()))
    replace = server._replace_game_if_current

    async def write_without_acknowledgement(candidate, state, token):
        assert await replace(candidate, state, token)
        raise OSError("private acknowledgement lost")

    with monkeypatch.context() as pending:
        pending.setattr(server, "_replace_game_if_current", write_without_acknowledgement)
        with pytest.raises(OSError, match="acknowledgement lost"):
            await server.execute_move(**action)
    return games, doc, server, action


@pytest.mark.asyncio
async def test_recovered_wild16_attempt_refreshes_watch_without_notifying_opponent(monkeypatch):
    _, doc, service, action = await game_with_unconfirmed_private_save(monkeypatch)
    entry = service._cache[doc["_id"]]
    policy = {"white": "public", "black": "public", "requests": {}}
    entry.game["spectators"] = doc["spectators"] = policy
    gid = doc["game_code"]
    ticket = Watch(viewer=uuid4())
    original = await service.watch(gid, None, ticket)
    assert [move.uci for move in original.moves] == ["e2e4", "e7e5", "g1f3"]
    changed = entry.audience.changed
    opponent = await service.subscribe_game_events(game_id=gid, user_id="u1")
    opponent.queue.get_nowait()
    assert (await service.execute_move(**action))["announcement"] == "ILLEGAL_MOVE"
    assert changed.is_set() and opponent.queue.empty()
    restored = await service.watch(gid, None, ticket)
    assert restored.cursor != original.cursor and restored.moves[:-1] == original.moves
    assert restored.moves[-1].uci == "e5e4" and not restored.moves[-1].move_done


@pytest.mark.asyncio
async def test_private_save_uncertainty_survives_a_read_of_the_old_majority_revision(monkeypatch):
    games, doc, server, action = await game_with_unconfirmed_private_save(monkeypatch)
    entry = server._cache[doc["_id"]]
    old = entry.game
    find = AsyncMock(wraps=games.find_one)
    find.side_effect = [old]
    with monkeypatch.context() as behind:
        behind.setattr(games, "find_one", find)
        with pytest.raises(GameConflictError, match="Game changed"):
            await server.execute_move(game_id=action["game_id"], user_id="u2", uci="g8f6")
    assert server._cache[doc["_id"]] is entry and entry.unconfirmed_private_save is not None
    assert entry.game is old
    # Shutdown must never write this older snapshot back over the private save.
    entry.dirty = True
    assert not server._should_flush_entry(entry)
    revision = doc["play_checkpoint"]
    await server.flush_all()
    recovered = await server.execute_move(**action)
    assert recovered["announcement"] == "ILLEGAL_MOVE"
    assert doc["play_checkpoint"] == revision
    assert entry.unconfirmed_private_save is None and not entry.dirty


@pytest.mark.asyncio
@pytest.mark.parametrize("matching_deadline", [True, False])
async def test_timeout_sweep_resolves_uncertain_private_state_before_adjudicating(matching_deadline, monkeypatch):
    games, doc, server, action = await game_with_unconfirmed_private_save(monkeypatch)
    # The resident and durable public clocks both say Black's time expires now.
    deadline = NOW + timedelta(seconds=doc["time_control"]["black_remaining"])
    if not matching_deadline:
        earlier = runtime(games)
        earlier.utcnow = lambda: deadline - timedelta(seconds=1)
        assert (await earlier.execute_move(game_id=action["game_id"], user_id="u2", uci="g8f6"))["move_done"]
    await server._sweep_timeouts(now=deadline)
    assert doc["state"] == ("completed" if matching_deadline else "active")
    assert await server.execute_move(**action) == doc["action_receipts"][f"u2:{action['action_id']}"]["reply"]


@pytest.mark.asyncio
@pytest.mark.parametrize("operation", ["state", "action", "timeout"])
async def test_unconfirmed_private_cache_reloads_if_the_live_row_is_gone(operation, monkeypatch):
    games, doc, server, action = await game_with_unconfirmed_private_save(monkeypatch)
    games.docs.clear()
    if operation == "timeout":
        await server._sweep_timeouts(now=NOW + timedelta(hours=1))
    else:
        request = (
            server.get_game_state(game_id=action["game_id"], user_id="u2")
            if operation == "state" else server.execute_move(**action)
        )
        with pytest.raises(GameNotFoundError):
            await request
    assert doc["_id"] not in server._cache


@pytest.mark.asyncio
async def test_unconfirmed_private_cache_can_reload_a_completed_game(monkeypatch):
    games, doc, server, action = await game_with_unconfirmed_private_save(monkeypatch)
    other = runtime(games)
    await other.resign_game(game_id=action["game_id"], user_id="u1")
    state = await server.get_game_state(game_id=action["game_id"], user_id="u2")
    assert state.state == "completed"
    assert doc["_id"] not in server._cache
    assert await server.execute_move(**action) == doc["action_receipts"][f"u2:{action['action_id']}"]["reply"]


@pytest.mark.asyncio
@pytest.mark.parametrize("first_also_due", [False, True])
async def test_maintenance_keeps_serving_other_games_while_a_private_writer_is_busy(first_also_due, monkeypatch):
    games = FakeGamesCollection()
    first = active_game_doc(rule_variant="wild16")
    games.docs.append(first)
    server = runtime(games)
    gid = first["game_code"]
    for user, move in (("u1", "e2e4"), ("u2", "e7e5"), ("u1", "g1f3")):
        assert (await server.execute_move(game_id=gid, user_id=user, uci=move))["move_done"]
    until_first = first["time_control"]["black_remaining"]
    sweep = NOW + timedelta(seconds=until_first if first_also_due else 5)
    observers = []
    for index, code in enumerate(("BTX234", "CTX234")):
        other = active_game_doc()
        other["game_code"] = code
        other["time_control"].update(
            white_remaining=(sweep - NOW).total_seconds() + index,
            active_color="white", last_updated_at=NOW,
        )
        games.docs.append(other)
        subscriber = await server.subscribe_game_events(game_id=code, user_id="u1")
        subscriber.queue.get_nowait()
        observers.append(subscriber)

    entered, release = asyncio.Event(), asyncio.Event()
    replace = server._replace_game_if_current

    async def hold_first_save(candidate, state, revision):
        if candidate["_id"] == first["_id"]:
            entered.set()
            await release.wait()
        return await replace(candidate, state, revision)

    monkeypatch.setattr(server, "_replace_game_if_current", hold_first_save)
    write = asyncio.create_task(server.execute_move(game_id=gid, user_id="u2", uci="e5e4"))
    try:
        await asyncio.wait_for(entered.wait(), 2)
        await asyncio.wait_for(server._flush_due_entries(), 2)
        await asyncio.wait_for(server._expire_waiting_games(now=sweep), 2)
        await asyncio.wait_for(server._expire_pre_start_active_games(now=sweep), 2)
        await asyncio.wait_for(server._sweep_timeouts(now=sweep, wait_for_cached=False), 2)
        assert (first["_id"] in server._timeout_tasks) == first_also_due
        event = await asyncio.wait_for(observers[0].queue.get(), 2)
        assert event["state"] == "completed"
        assert observers[1].queue.empty()
        await asyncio.wait_for(server._sweep_timeouts(now=sweep + timedelta(seconds=1), wait_for_cached=False), 2)
        event = await asyncio.wait_for(observers[1].queue.get(), 2)
        assert event["state"] == "completed"
        assert not write.done()
    finally:
        release.set()
        await write
        await server._sweep_timeouts(now=sweep)


@pytest.mark.asyncio
@pytest.mark.parametrize("resignation_succeeds", [True, False])
async def test_queued_timeout_rechecks_after_an_earlier_writer(resignation_succeeds, monkeypatch):
    games = FakeGamesCollection()
    doc = active_game_doc()
    doc["time_control"].update(white_remaining=3, active_color="white", last_updated_at=NOW)
    games.docs.append(doc)
    server = runtime(games)
    gid = doc["game_code"]
    entry = await server._entry_for_action(gid)
    if not resignation_succeeds:
        monkeypatch.setattr(server, "_replace_game_if_current", AsyncMock(side_effect=OSError("save failed")))
    async with entry.lock:
        first = asyncio.create_task(server.resign_game(game_id=gid, user_id="u1"))
        await asyncio.sleep(0)
        await server._sweep_timeouts(now=NOW + timedelta(seconds=3), wait_for_cached=False)
        timeout = server._timeout_tasks[doc["_id"]]
    if resignation_succeeds:
        assert (await first)["result"]["reason"] == "resignation"
    else:
        with pytest.raises(OSError, match="save failed"):
            await first
    await timeout
    assert not server._timeout_tasks
    assert doc["state"] == ("completed" if resignation_succeeds else "active")


@pytest.mark.asyncio
async def test_sweep_can_recover_after_a_failed_cached_timeout(monkeypatch):
    games = FakeGamesCollection()
    doc = active_game_doc()
    doc["time_control"].update(white_remaining=3, active_color="white", last_updated_at=NOW)
    games.docs.append(doc)
    server = runtime(games)
    stream = await server.subscribe_game_events(game_id=doc["game_code"], user_id="u1")
    stream.queue.get_nowait()
    deadline = NOW + timedelta(seconds=3)
    with monkeypatch.context() as interrupted:
        interrupted.setattr(server, "_replace_game_if_current", AsyncMock(side_effect=OSError("first timeout failed")))
        await server._sweep_timeouts(now=deadline)
    assert doc["state"] == "completed" and not server._timeout_tasks
    assert stream.queue.get_nowait()["state"] == "completed"
    assert stream.queue.empty()


@pytest.mark.asyncio
@pytest.mark.parametrize("pre_start", [False, True])
async def test_game_expiration_rechecks_after_waiting_for_an_eligible_entry(pre_start):
    games = FakeGamesCollection()
    doc = active_game_doc()
    doc["state"] = "active" if pre_start else "waiting"
    doc["expires_at"] = NOW - timedelta(seconds=1)
    doc["updated_at"] = NOW - timedelta(days=1)
    doc["time_control"]["active_color"] = None
    games.docs.append(doc)
    server = runtime(games)
    entry = await server._prime_cache(doc, persisted=True)
    expire = server._expire_pre_start_active_games if pre_start else server._expire_waiting_games
    async with entry.lock:
        pending = asyncio.create_task(expire(now=NOW))
        await asyncio.sleep(0)
        doc["state"] = "completed"
        entry.game = {**entry.game, "state": "completed"}
    await pending
    assert doc in games.docs


@pytest.mark.asyncio
async def test_shutdown_cancels_a_timeout_waiting_for_a_writer():
    games = FakeGamesCollection()
    doc = active_game_doc()
    doc["time_control"].update(white_remaining=3, active_color="white", last_updated_at=NOW)
    games.docs.append(doc)
    server = runtime(games)
    entry = await server._entry_for_action(doc["game_code"])
    async with entry.lock:
        await server._sweep_timeouts(now=NOW + timedelta(seconds=3), wait_for_cached=False)
        timeout = server._timeout_tasks[doc["_id"]]
        stopped = asyncio.create_task(server.shutdown())
        await asyncio.sleep(0)
    await stopped
    assert timeout.cancelled() and not server._timeout_tasks
    assert doc["state"] == "active"


@pytest.mark.asyncio
@pytest.mark.parametrize("command", ["private", "resign", "timeout"])
async def test_readers_and_subscribers_cannot_see_a_staged_change(command, monkeypatch):
    games = FakeGamesCollection()
    doc = active_game_doc(rule_variant="wild16")
    games.docs.append(doc)
    gid = doc["game_code"]
    server = runtime(games)
    await server.execute_move(game_id=gid, user_id="u1", uci="e2e4")
    await server.execute_move(game_id=gid, user_id="u2", uci="e7e5")
    entry = server._cache[doc["_id"]]
    old_row = deepcopy(entry.game)
    observers = [await server.subscribe_game_events(game_id=gid, user_id=u) for u in ("u1", "u2")]
    frames = [o.queue.get_nowait() for o in observers]
    before = await observe(runtime(games), gid, "u1")
    entered, release = asyncio.Event(), asyncio.Event()
    replace = server._replace_game_if_current

    async def wait_for_disk(candidate, state, token):
        assert candidate["play_checkpoint"] != token
        entered.set()
        await release.wait()
        return await replace(candidate, state, token)

    monkeypatch.setattr(server, "_replace_game_if_current", wait_for_disk)
    if command == "private":
        work = server.execute_move(game_id=gid, user_id="u1", uci="e4e5", action_id=str(uuid4()))
    elif command == "resign":
        work = server.resign_game(game_id=gid, user_id="u1", action_id=str(uuid4()))
    else:
        server.utcnow = lambda: NOW + timedelta(hours=3)
        work = server.get_game_state(game_id=gid, user_id="u1")
    pending = asyncio.create_task(work)
    try:
        await asyncio.wait_for(entered.wait(), 2)
        assert not pending.done()
        assert entry.game == old_row and doc == old_row
        assert before == await observe(runtime(games), gid, "u1")
        assert (await server.subscribe_game_events(game_id=gid, user_id="u2")).queue.get_nowait() == frames[1]
        assert all(o.queue.empty() for o in observers)
    finally:
        release.set()
        await pending
    assert doc["play_checkpoint"] != old_row["play_checkpoint"]
    assert observers[0].queue.get_nowait()["type"] == "game_changed"
    assert observers[1].queue.empty() == (command == "private")


@pytest.mark.asyncio
async def test_wild16_private_save_does_not_change_the_opponents_cached_view(monkeypatch):
    games = FakeGamesCollection()
    doc = active_game_doc(rule_variant="wild16")
    games.docs.append(doc)
    server = runtime(games)
    gid = doc["game_code"]
    for user, move in (("u1", "e2e4"), ("u2", "e7e5"), ("u1", "g1f3")):
        assert (await server.execute_move(game_id=gid, user_id=user, uci=move))["move_done"]

    entry = server._cache[doc["_id"]]
    before = await observe(server, gid, "u1")
    white_cache = entry.state_projection_cache["white"]
    black = await server.get_game_state(game_id=gid, user_id="u2")
    assert "e5e4" in black.allowed_moves
    white_stream = await server.subscribe_game_events(game_id=gid, user_id="u1")
    black_stream = await server.subscribe_game_events(game_id=gid, user_id="u2")
    white_handshake = white_stream.queue.get_nowait()
    black_stream.queue.get_nowait()
    entered, release = asyncio.Event(), asyncio.Event()
    save = server._replace_game_if_current

    async def wait_for_disk(candidate, state, token):
        entered.set()
        await release.wait()
        return await save(candidate, state, token)

    monkeypatch.setattr(server, "_replace_game_if_current", wait_for_disk)
    pending = asyncio.create_task(server.execute_move(game_id=gid, user_id="u2", uci="e5e4", action_id=str(uuid4())))
    try:
        await asyncio.wait_for(entered.wait(), 2)
        assert await asyncio.wait_for(observe(server, gid, "u1"), 2) == before
        assert await asyncio.wait_for(server.get_game_state(game_id=gid, user_id="u2"), 2) == black
        stream = await server.subscribe_game_events(game_id=gid, user_id="u1")
        assert stream.queue.get_nowait() == white_handshake
        assert white_stream.queue.empty() and black_stream.queue.empty()
    finally:
        release.set()
        rejected = await pending
    assert rejected["announcement"] == "ILLEGAL_MOVE"
    assert white_stream.queue.empty()
    assert black_stream.queue.get_nowait()["type"] == "game_changed"
    assert await observe(server, gid, "u1") == before
    assert entry.state_projection_cache["white"] is white_cache
    after_black = (await server.get_game_state(game_id=gid, user_id="u2")).model_dump()
    assert "e5e4" not in after_black["allowed_moves"]
    assert after_black["scoresheet"]["turns"][-1]["black"][-1]["kind"] == "illegal_move"
    assert (await server.execute_move(game_id=gid, user_id="u2", uci="g8f6"))["move_done"]
    after = await observe(server, gid, "u1")
    assert (before[0]["move_number"], after[0]["move_number"]) == (4, 5)
    assert after == await observe(runtime(games), gid, "u1")


@pytest.mark.asyncio
@pytest.mark.parametrize("command", ["move", "ask"])
async def test_clock_expiring_on_stale_worker_replays_earlier_winning_action(command):
    games = FakeGamesCollection()
    doc = active_game_doc()
    doc["time_control"]["last_updated_at"] = NOW
    games.docs.append(doc)
    gid = doc["game_code"]
    winner, late = runtime(games), runtime(games)
    await late.get_game_state(game_id=gid, user_id="u1")
    key = dict(game_id=gid, user_id="u1", action_id=str(uuid4()))

    async def play(service):
        if command == "move":
            return await service.execute_move(**key, uci="e2e4")
        return await service.execute_ask_any(**key)

    expected = await play(winner)
    stored = deepcopy(doc)
    late.utcnow = lambda: NOW + timedelta(hours=2)
    assert await play(late) == expected
    assert doc == stored


@pytest.mark.asyncio
async def test_background_maintenance_does_not_discard_an_entry_that_advanced(monkeypatch):
    games = FakeGamesCollection()
    doc = active_game_doc(white_role="bot", black_role="bot")
    games.docs.append(doc)
    service = runtime(games)
    entry = await service._prime_cache(doc, persisted=False)
    assert await service._active_games_not_in_cache() == []
    entered, release = asyncio.Event(), asyncio.Event()

    async def stale_write(snapshot):
        entered.set()
        await release.wait()
        return False

    monkeypatch.setattr(service, "_persist_game_document", stale_write)
    service._schedule_flush(entry, reason="maintenance")
    first = entry.flush_task
    await entered.wait()
    service._schedule_flush(entry, reason="maintenance")
    assert entry.flush_task is first
    entry.version += 1
    release.set()
    await first
    assert not entry.discarded and entry.dirty
    games.docs.clear()
    with pytest.raises(GameValidationError):
        await service.resign_game(game_id=str(doc["_id"]), user_id="u1")


@pytest.mark.asyncio
async def test_restart_between_terminal_commit_and_archival_freezes_clock_and_does_not_reannounce():
    games, archives = FakeGamesCollection(), FakeGamesCollection()
    doc = active_game_doc()
    doc["time_control"]["last_updated_at"] = NOW - timedelta(seconds=10)
    games.docs.append(doc)
    service = runtime(games, archives)
    key = dict(game_id=doc["game_code"], user_id="u1", action_id=str(uuid4()))

    async def stop_before_archive(game):
        raise ConnectionError("process lost before archival")

    service._finalize_completed_game = stop_before_archive
    with pytest.raises(ConnectionError):
        await service.resign_game(**key)
    cold = runtime(games, archives)
    observed = await cold.subscribe_game_events(game_id=key["game_id"], user_id="u2")
    assert observed.queue.get_nowait()["state"] == "completed"
    reply = await cold.resign_game(**key)
    assert reply["result"] == {"winner": "black", "reason": "resignation"}
    state = await cold.get_game_state(game_id=key["game_id"], user_id="u1")
    assert state.clock.active_color is None and state.clock.white_remaining == 890
    assert not games.docs and len(archives.docs) == 1 and observed.queue.empty()


@pytest.mark.asyncio
async def test_dutch_public_enquiry_and_private_attempt_squares_survive_restart():
    games = FakeGamesCollection()
    doc = active_game_doc(rule_variant="dutch")
    games.docs.append(doc)
    gid = doc["game_code"]
    service = runtime(games)

    async def move(user, uci):
        return await service.execute_move(game_id=gid, user_id=user, uci=uci)

    async def ask(user):
        return await service.execute_ask_any(game_id=gid, user_id=user)

    with pytest.raises(GameValidationError, match="not available"):
        await ask("u1")
    opening = await service.get_game_state(game_id=gid, user_id="u1")
    assert "b2a3" not in opening.allowed_moves
    assert {"b2b3", "g1f3"} <= set(opening.allowed_moves)
    black_view = await observe(service, gid, "u2")
    assert (await move("u1", "b2a3"))["announcement"] == "NONSENSE"
    assert await observe(service, gid, "u2") == black_view
    await move("u1", "e2e4")
    assert (await move("u2", "d7d5"))["can_i_notice"] == "white"
    service = runtime(games)
    with pytest.raises(GameValidationError, match="not available"):
        await ask("u1")
    for user in ("u1", "u2"):
        state, _, transcript = await observe(service, gid, user)
        assert "White can capture with a pawn" in str(state["referee_turns"])
        assert transcript["moves"][-1]["answer"]["can_i_notice"] == "white"
        assert "ask_any" not in state["possible_actions"]
    await move("u1", "g1f3")
    assert {"d5c4", "d5e4", "d5d4", "g8f6"} <= set((await service.get_game_state(game_id=gid, user_id="u2")).allowed_moves)
    assert (await ask("u2"))["has_any"]
    assert (await move("u2", "d5c4"))["announcement"] == "ILLEGAL_MOVE"
    service = runtime(games)
    white, _, transcript = await observe(service, gid, "u1")
    assert "d5c4" not in str(white) and "d5c4" not in str(transcript)
    assert "Illegal move" in str(white["referee_turns"])
    assert "Opponent asked Can-I? — Yes" in str(white["referee_turns"])
    assert "ask_any" not in (await service.get_game_state(game_id=gid, user_id="u2")).possible_actions
    answer = await move("u2", "d5e4")
    assert answer["with_can_i"] and answer["capture_square"] == "e4"
    for user in ("u1", "u2"):
        state, _, transcript = await observe(runtime(games), gid, user)
        assert "Capture with Can-I at E4" in str(state["referee_turns"])
        assert transcript["moves"][-1]["answer"]["with_can_i"] is True
        assert transcript["moves"][-1]["answer"]["captured_piece_announcement"] is None
    assert "b2a3" in (await service.get_game_state(game_id=gid, user_id="u1")).allowed_moves
    assert not (await ask("u1"))["has_any"]
    service = runtime(games)
    after_no = await service.get_game_state(game_id=gid, user_id="u1")
    assert not {"b2a3", "b2c3"} & set(after_no.allowed_moves)
    assert {"b2b3", "f3g5", "d2d3"} <= set(after_no.allowed_moves)
    black_view = await observe(service, gid, "u2")
    assert (await move("u1", "b2a3"))["announcement"] == "NONSENSE"
    assert await observe(service, gid, "u2") == black_view
    assert (await move("u1", "d2d3"))["move_done"]
    assert "e4d3" in (await service.get_game_state(game_id=gid, user_id="u2")).allowed_moves

    rebuilt = reconstruct_scoresheets_from_moves(doc["moves"], rule_variant="dutch")
    black_turn = rebuilt["black"]["moves_own"][1]
    assert [entry["answer"]["main_announcement"] for entry in black_turn] == ["HAS_ANY", "ILLEGAL_MOVE", "CAPTURE_DONE"]
