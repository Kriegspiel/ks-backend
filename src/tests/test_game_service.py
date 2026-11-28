from __future__ import annotations

import asyncio
from copy import deepcopy
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import pytest
from bson import BSON, ObjectId
from bson.codec_options import CodecOptions
from kriegspiel.serialization import serialize_berkeley_game

from app.models.game import ClockState, CreateGameRequest
from app.models.user import default_user_stats_payload
from app.services import game_service as game_service_module
from app.services.engine_adapter import SUPPORTED_RULE_VARIANTS, ask_any, attempt_move, create_new_game, serialize_game_state
from app.services.game_service import (
    BOT_GAME_FLUSH_PLIES,
    BOT_GAME_IDLE_FLUSH,
    CachedGameEntry,
    GAME_METADATA_PROJECTION,
    GameConflictError,
    GameForbiddenError,
    GameNotFoundError,
    GameService,
    GameValidationError,
    PRE_START_ACTIVE_GAME_TTL,
)
from app.services.game_usage_stats import LlmUsageReport
from app.services.user_service import UserService


class FakeCursor:
    def __init__(self, docs: list[dict]):
        self._docs = docs

    def sort(self, field: str, direction: int):
        self._docs.sort(key=lambda x: x[field], reverse=direction < 0)
        return self

    def limit(self, count: int):
        self._docs = self._docs[:count]
        return self

    def __aiter__(self):
        self._idx = 0
        return self

    async def __anext__(self):
        if self._idx >= len(self._docs):
            raise StopAsyncIteration
        value = self._docs[self._idx]
        self._idx += 1
        return value


class FakeInsertResult:
    def __init__(self, inserted_id: ObjectId):
        self.inserted_id = inserted_id


class FakeDeleteResult:
    def __init__(self, deleted_count: int):
        self.deleted_count = deleted_count


class FakeGamesCollection:
    def __init__(self):
        self.docs: list[dict] = []
        self.find_calls: list[tuple[dict, dict | None]] = []

    async def find_one(self, query: dict, projection: dict | None = None):
        for doc in self.docs:
            if self._matches(doc, query):
                return doc
        return None

    async def insert_one(self, document: dict):
        doc = dict(document)
        doc["_id"] = ObjectId()
        self.docs.append(doc)
        return FakeInsertResult(doc["_id"])

    async def count_documents(self, query: dict):
        return sum(1 for doc in self.docs if self._matches(doc, query))

    def find(self, query: dict, projection: dict | None = None):
        self.find_calls.append((query, projection))
        docs = [d for d in self.docs if self._matches(d, query)]
        if projection:
            docs = [self._project(doc, projection) for doc in docs]
        return FakeCursor(docs)

    async def find_one_and_update(self, query: dict, update: dict, return_document=None):  # noqa: ANN001
        for doc in self.docs:
            if self._matches(doc, query):
                for key, value in update.get("$set", {}).items():
                    doc[key] = value
                for key in update.get("$unset", {}):
                    doc.pop(key, None)
                return doc
        return None

    async def delete_one(self, query: dict):
        for idx, doc in enumerate(self.docs):
            if self._matches(doc, query):
                self.docs.pop(idx)
                return FakeDeleteResult(1)
        return FakeDeleteResult(0)

    def _matches(self, doc: dict, query: dict) -> bool:
        for key, expected in query.items():
            if key == "$or":
                if any(self._matches(doc, branch) for branch in expected):
                    continue
                return False
            value = self._resolve(doc, key)
            if isinstance(expected, dict):
                if "$gte" in expected and not (value is not None and value >= expected["$gte"]):
                    return False
                if "$gt" in expected and not (value is not None and value > expected["$gt"]):
                    return False
                if "$lte" in expected and not (value is not None and value <= expected["$lte"]):
                    return False
                if "$lt" in expected and not (value is not None and value < expected["$lt"]):
                    return False
                if "$ne" in expected and value == expected["$ne"]:
                    return False
                continue
            if value != expected:
                return False
        return True

    @staticmethod
    def _resolve(doc: dict, key: str):
        current = doc
        for part in key.split("."):
            if not isinstance(current, dict):
                return None
            current = current.get(part)
        return current

    @staticmethod
    def _set_nested(doc: dict, key: str, value):  # noqa: ANN001
        parts = key.split(".")
        current = doc
        for part in parts[:-1]:
            current = current.setdefault(part, {})
        current[parts[-1]] = value

    @classmethod
    def _project(cls, doc: dict, projection: dict):
        result = {}
        for key, include in projection.items():
            if not include:
                continue
            value = cls._resolve(doc, key)
            if value is not None:
                cls._set_nested(result, key, value)
        return result


class FakeUsersCollection:
    def __init__(self, docs: list[dict] | None = None):
        self.docs = docs or []
        self.find_one_calls: list[dict] = []

    async def find_one(self, query: dict, projection: dict | None = None):
        self.find_one_calls.append(query)
        for doc in self.docs:
            matches = True
            for key, expected in query.items():
                current = doc
                for part in key.split("."):
                    if not isinstance(current, dict):
                        matches = False
                        break
                    current = current.get(part)
                if not matches or current != expected:
                    matches = False
                    break
            if matches:
                return doc
        return None

    async def find_one_and_update(self, query: dict, update: dict, return_document=None):  # noqa: ANN001
        for doc in self.docs:
            matches = True
            for key, expected in query.items():
                current = doc
                for part in key.split("."):
                    if not isinstance(current, dict):
                        matches = False
                        break
                    current = current.get(part)
                if not matches or current != expected:
                    matches = False
                    break
            if not matches:
                continue
            for key, value in update.get("$set", {}).items():
                current = doc
                parts = key.split(".")
                for part in parts[:-1]:
                    current = current.setdefault(part, {})
                current[parts[-1]] = value
            return doc
        return None


def active_game_doc(
    *,
    white_role: str = "user",
    black_role: str = "user",
    turn: str = "white",
    rule_variant: str = "berkeley_any",
) -> dict:
    now = datetime.now(UTC)
    engine = create_new_game(rule_variant=rule_variant)
    return {
        "_id": ObjectId(),
        "game_code": "ACT234",
        "rule_variant": rule_variant,
        "white": {"user_id": "u1", "username": "w", "connected": True, "role": white_role},
        "black": {"user_id": "u2", "username": "b", "connected": True, "role": black_role},
        "state": "active",
        "turn": turn,
        "move_number": 1,
        "moves": [],
        "engine_state": serialize_game_state(engine),
        "time_control": {
            "base": 900.0,
            "increment": 10.0,
            "white_remaining": 900.0,
            "black_remaining": 900.0,
            "active_color": turn,
            "last_updated_at": now,
        },
        "created_at": now,
        "updated_at": now,
    }


@pytest.mark.asyncio
async def test_create_game_assigns_black_when_requested() -> None:
    games = FakeGamesCollection()
    service = GameService(games, site_origin="https://kriegspiel.org")

    response = await service.create_game(
        user_id="u1",
        username="creator",
        request=CreateGameRequest(rule_variant="berkeley_any", play_as="black", time_control="rapid"),
    )

    assert response.play_as == "black"
    saved = games.docs[0]
    assert saved["state"] == "waiting"
    assert saved["creator_color"] == "black"
    assert saved["white"] is None
    assert saved["black"] == {"user_id": "u1", "username": "creator", "connected": True, "role": "user"}
    assert saved["expires_at"] - saved["created_at"] == timedelta(minutes=10)


@pytest.mark.asyncio
async def test_create_game_stores_attribution_snapshot() -> None:
    games = FakeGamesCollection()
    service = GameService(games, site_origin="https://kriegspiel.org")
    attribution = {
        "attribution_id": "507f1f77bcf86cd799439099",
        "utm": {"source": "reddit", "campaign": "ruleset-default"},
        "landing_path": "/lobby",
        "referrer_host": "reddit.com",
    }

    await service.create_game(
        user_id="u1",
        username="creator",
        request=CreateGameRequest(rule_variant="berkeley_any", play_as="white", time_control="rapid"),
        attribution=attribution,
    )

    assert games.docs[0]["attribution"] == attribution


@pytest.mark.asyncio
async def test_create_game_random_uses_injected_rng_choice() -> None:
    games = FakeGamesCollection()
    rng = type("Rng", (), {"choice": lambda self, values: "white"})()
    service = GameService(games, rng=rng)

    response = await service.create_game(
        user_id="u1",
        username="creator",
        request=CreateGameRequest(rule_variant="berkeley_any", play_as="random", time_control="rapid"),
    )

    assert response.play_as == "white"


@pytest.mark.asyncio
async def test_join_game_transitions_waiting_to_active_and_assigns_opposite_color() -> None:
    games = FakeGamesCollection()
    now = datetime.now(UTC)
    games.docs.append(
        {
            "_id": ObjectId(),
            "game_code": "A7K2M9",
            "rule_variant": "berkeley_any",
            "creator_color": "black",
            "white": None,
            "black": {"user_id": "u1", "username": "creator", "connected": True},
            "state": "waiting",
            "turn": None,
            "move_number": 1,
            "created_at": now,
            "updated_at": now,
        }
    )
    service = GameService(games)

    response = await service.join_game(user_id="u2", username="joiner", game_code="a7k2m9")

    assert response.state == "active"
    assert response.play_as == "white"
    saved = games.docs[0]
    assert saved["state"] == "active"
    assert saved["white"]["user_id"] == "u2"
    assert saved["black"]["user_id"] == "u1"
    assert saved["time_control"]["active_color"] is None
    assert "white_scoresheet" not in saved


@pytest.mark.asyncio
async def test_bot_game_clock_waits_for_white_first_move() -> None:
    bot_id = ObjectId()
    games = FakeGamesCollection()
    users = FakeUsersCollection()
    users.docs.append({"_id": bot_id, "username": "randobot", "role": "bot", "status": "active"})
    service = GameService(games, users_collection=users)

    response = await service.create_game(
        user_id="u1",
        username="creator",
        request=CreateGameRequest(opponent_type="bot", bot_id=str(bot_id), play_as="white", time_control="rapid"),
    )

    assert response.state == "active"
    assert games.docs[0]["time_control"]["active_color"] is None


@pytest.mark.asyncio
@pytest.mark.parametrize("rule_variant", ["cincinnati", "wild16"])
async def test_join_game_bootstraps_matching_ruleset_engine(rule_variant: str) -> None:
    games = FakeGamesCollection()
    now = datetime.now(UTC)
    games.docs.append(
        {
            "_id": ObjectId(),
            "game_code": "A7K2M9",
            "rule_variant": rule_variant,
            "creator_color": "white",
            "white": {"user_id": "u1", "username": "creator", "connected": True},
            "black": None,
            "state": "waiting",
            "turn": None,
            "move_number": 1,
            "created_at": now,
            "updated_at": now,
        }
    )
    service = GameService(games)

    await service.join_game(user_id="u2", username="joiner", game_code="A7K2M9")

    assert games.docs[0]["engine_state"]["game_state"]["ruleset_id"] == rule_variant


@pytest.mark.asyncio
async def test_execute_move_hides_wild16_private_illegal_attempts_from_shared_history() -> None:
    games = FakeGamesCollection()
    games.docs.append(active_game_doc(rule_variant="wild16"))
    service = GameService(games)

    response = await service.execute_move(game_id=str(games.docs[0]["_id"]), user_id="u1", uci="e2e5")
    await service.flush_all()

    assert response["announcement"] == "ILLEGAL_MOVE"
    assert response["move_done"] is False
    assert games.docs[0]["moves"] == []
    own_scoresheet = games.docs[0]["engine_state"]["game_state"]["white_scoresheet"]["moves_own"]
    assert own_scoresheet[0][0][1]["main_announcement"] == "ILLEGAL_MOVE"
    assert games.docs[0]["engine_state"]["game_state"]["black_scoresheet"]["moves_opponent"] == []


@pytest.mark.parametrize(
    ("variant", "mover"),
    [(variant, "black") for variant in ("berkeley", "berkeley_any", "cincinnati", "wild16", "rand", "english", "crazykrieg")]
    + [("wild16", "white")],
)
@pytest.mark.asyncio
async def test_blocked_pawn_updates_follow_ruleset(variant: str, mover: str, monkeypatch: pytest.MonkeyPatch) -> None:
    games = FakeGamesCollection()
    service = GameService(games)
    now = datetime.now(UTC)
    monkeypatch.setattr(service, "utcnow", lambda: now)
    created = await service.create_game(
        user_id="w", username="white", request=CreateGameRequest(rule_variant=variant, play_as="white")
    )
    await service.join_game(user_id="b", username="black", game_code=created.game_code)
    gid = created.game_id
    opening = [("w", "e2e4"), ("b", "e7e5")]
    if mover == "black":
        opening.append(("w", "g1f3"))
    for player, uci in opening:
        now += timedelta(seconds=1)
        assert (await service.execute_move(game_id=gid, user_id=player, uci=uci))["move_done"]
    await service.flush_all()

    actor, observer, blocked, next_move = ("b", "w", "e5e4", "g8f6") if mover == "black" else ("w", "b", "e4e5", "g1f3")
    own = await service.subscribe_game_events(game_id=gid, user_id=actor)
    other = await service.subscribe_game_events(game_id=gid, user_id=observer)
    connected = other.queue.get_nowait()
    assert own.queue.get_nowait() == connected
    original_clock = deepcopy(games.docs[0]["time_control"])
    metadata = await service.get_game(game_id=gid)
    now += timedelta(microseconds=149231)
    state = await service.get_game_state(game_id=gid, user_id=observer)
    transcript = await service.get_game_transcript(game_id=gid, user_id=observer)

    reply = await service.execute_move(game_id=gid, user_id=actor, uci=blocked)
    assert reply["announcement"] == "ILLEGAL_MOVE" and not reply["move_done"]
    assert own.queue.get_nowait()["type"] == "game_changed"
    await service.flush_all()
    resumed = GameService(games)
    monkeypatch.setattr(resumed, "utcnow", lambda: now)
    metadata_after = await resumed.get_game(game_id=gid)
    assert (await resumed.get_my_active_games(user_id=observer)) == [metadata_after]
    reconnected = await resumed.subscribe_game_events(game_id=gid, user_id=observer)
    if variant == "wild16":
        with patch.object(service, "_build_game_state_projection_response") as build:
            assert await service.get_game_state(game_id=gid, user_id=observer) == state
            build.assert_not_called()
        assert reconnected.queue.get_nowait() == connected
        assert metadata_after == metadata
        assert games.docs[0]["time_control"] == original_clock
        assert await resumed.get_game_state(game_id=gid, user_id=observer) == state
        assert await resumed.get_game_transcript(game_id=gid, user_id=observer) == transcript
    else:
        assert other.queue.get_nowait()["updated_at"] == now.isoformat()
        assert metadata_after.updated_at == now
        assert reconnected.queue.get_nowait()["updated_at"] == now.isoformat()

    now += timedelta(seconds=1)
    assert (await service.execute_move(game_id=gid, user_id=actor, uci=next_move))["move_done"]
    public_move = other.queue.get_nowait()
    assert public_move == own.queue.get_nowait()
    assert public_move["updated_at"] == now.isoformat()
    assert other.queue.empty()
    await service.flush_all()


@pytest.mark.asyncio
async def test_wild16_legacy_timestamp_stays_private_until_public_play(monkeypatch: pytest.MonkeyPatch) -> None:
    games = FakeGamesCollection()
    game = active_game_doc(rule_variant="wild16")
    game["game_code"] = "A7K2M9"
    games.docs.append(game)
    created = game["created_at"]
    game["updated_at"] = created + timedelta(seconds=3)
    game["time_control"]["active_color"] = None
    service = GameService(games)
    now = created + timedelta(seconds=5)
    monkeypatch.setattr(service, "utcnow", lambda: now)
    gid = str(game["_id"])
    side = await service.subscribe_game_events(game_id=gid, user_id="u2")
    assert side.queue.get_nowait()["updated_at"] == created.isoformat()
    assert (await service.get_game(game_id=gid)).updated_at == created
    assert (await service.get_my_active_games(user_id="u2"))[0].updated_at == created
    tabs = [await service.subscribe_game_events(game_id=gid, user_id="u1") for _ in range(2)]
    for tab in tabs:
        assert tab.queue.get_nowait()["type"] == "connected"
    for _ in range(2):
        await service.execute_move(game_id=gid, user_id="u1", uci="e2e5")
        for tab in tabs:
            assert tab.queue.get_nowait()["type"] == "game_changed"
    await service.flush_all()
    assert games.docs[0]["updated_at"] == created + timedelta(seconds=3)
    assert games.docs[0]["time_control"]["active_color"] is None
    assert (await service.get_game(game_id=gid)).updated_at == created
    now += timedelta(seconds=1)
    await service.execute_move(game_id=gid, user_id="u1", uci="e2e4")
    await service.flush_all()
    assert side.queue.get_nowait()["updated_at"] == now.isoformat()
    assert side.queue.empty()
    assert (await service.get_game(game_id=gid)).updated_at == now


@pytest.mark.asyncio
async def test_join_game_rejects_creator_missing_non_waiting_and_race() -> None:
    games = FakeGamesCollection()
    now = datetime.now(UTC)
    gid = ObjectId()
    games.docs.append(
        {
            "_id": gid,
            "game_code": "B3H7Q2",
            "rule_variant": "berkeley_any",
            "white": {"user_id": "u1", "username": "creator", "connected": True},
            "black": None,
            "state": "waiting",
            "turn": None,
            "move_number": 1,
            "created_at": now,
            "updated_at": now,
            "expires_at": now + timedelta(minutes=10),
        }
    )
    service = GameService(games)

    with pytest.raises(GameConflictError) as own:
        await service.join_game(user_id="u1", username="creator", game_code="B3H7Q2")
    assert own.value.code == "CANNOT_JOIN_OWN_GAME"

    with pytest.raises(GameNotFoundError):
        await service.join_game(user_id="u2", username="joiner", game_code="XXXXXX")

    games.docs[0]["state"] = "active"
    with pytest.raises(GameConflictError):
        await service.join_game(user_id="u2", username="joiner", game_code="B3H7Q2")

    games.docs[0]["state"] = "waiting"

    async def none_update(*args, **kwargs):  # noqa: ANN002, ANN003
        return None

    games.find_one_and_update = none_update  # type: ignore[method-assign]
    with pytest.raises(GameConflictError):
        await service.join_game(user_id="u2", username="joiner", game_code="B3H7Q2")


@pytest.mark.asyncio
async def test_join_game_rejects_and_deletes_expired_waiting_game() -> None:
    now = datetime.now(UTC)

    class FrozenGameService(GameService):
        @staticmethod
        def utcnow() -> datetime:
            return now

    games = FakeGamesCollection()
    games.docs.append(
        {
            "_id": ObjectId(),
            "game_code": "Z7K2M9",
            "rule_variant": "berkeley_any",
            "creator_color": "white",
            "white": {"user_id": "u1", "username": "creator", "connected": True},
            "black": None,
            "state": "waiting",
            "turn": None,
            "move_number": 1,
            "created_at": now - timedelta(minutes=11),
            "updated_at": now - timedelta(minutes=11),
            "expires_at": now - timedelta(seconds=1),
        }
    )
    service = FrozenGameService(games)

    with pytest.raises(GameNotFoundError):
        await service.join_game(user_id="u2", username="joiner", game_code="Z7K2M9")

    assert games.docs == []


@pytest.mark.asyncio
async def test_get_open_games_returns_waiting_newest_first_and_bounded() -> None:
    games = FakeGamesCollection()
    now = datetime.now(UTC)
    for i in range(3):
        games.docs.append(
            {
                "_id": ObjectId(),
                "game_code": ["A7K2M9", "B7K2M8", "C7K2M7"][i],
                "rule_variant": "berkeley_any",
                "creator_color": "white",
                "white": {"user_id": f"u{i}", "username": f"user{i}", "connected": True},
                "black": None,
                "state": "waiting",
                "turn": None,
                "move_number": 1,
                "created_at": now + timedelta(minutes=i),
                "updated_at": now,
                "expires_at": now + timedelta(minutes=10 + i),
            }
        )

    games.docs.append(
        {
            "_id": ObjectId(),
            "game_code": "ZZZZZZ",
            "rule_variant": "berkeley_any",
            "white": {"user_id": "u9", "username": "ignored", "connected": True},
            "black": {"user_id": "u8", "username": "full", "connected": True},
            "state": "active",
            "turn": "white",
            "move_number": 5,
            "created_at": now + timedelta(minutes=10),
            "updated_at": now,
        }
    )

    service = GameService(games)
    response = await service.get_open_games(limit=2)

    assert len(response.games) == 2
    assert [item.game_code for item in response.games] == ["C7K2M7", "B7K2M8"]


@pytest.mark.asyncio
async def test_expire_waiting_games_removes_expired_entries() -> None:
    now = datetime.now(UTC)
    games = FakeGamesCollection()
    expired_id = ObjectId()
    fresh_id = ObjectId()
    games.docs.extend(
        [
            {
                "_id": expired_id,
                "game_code": "E7K2M9",
                "rule_variant": "berkeley_any",
                "creator_color": "white",
                "white": {"user_id": "u1", "username": "creator", "connected": True},
                "black": None,
                "state": "waiting",
                "created_at": now - timedelta(minutes=11),
                "updated_at": now - timedelta(minutes=11),
                "expires_at": now - timedelta(seconds=1),
            },
            {
                "_id": fresh_id,
                "game_code": "F7K2M9",
                "rule_variant": "berkeley_any",
                "creator_color": "white",
                "white": {"user_id": "u2", "username": "fresh", "connected": True},
                "black": None,
                "state": "waiting",
                "created_at": now,
                "updated_at": now,
                "expires_at": now + timedelta(minutes=10),
            },
        ]
    )
    service = GameService(games)

    await service._expire_waiting_games(now=now)

    remaining_ids = {doc["_id"] for doc in games.docs}
    assert expired_id not in remaining_ids
    assert fresh_id in remaining_ids


@pytest.mark.asyncio
async def test_get_game_and_my_games_include_only_participant_games() -> None:
    games = FakeGamesCollection()
    now = datetime.now(UTC)
    gid = ObjectId()
    games.docs.extend(
        [
            {
                "_id": gid,
                "game_code": "F4N7P2",
                "rule_variant": "berkeley_any",
                "white": {"user_id": "u1", "username": "w", "connected": True},
                "black": {"user_id": "u2", "username": "b", "connected": True},
                "state": "active",
                "turn": "white",
                "move_number": 1,
                "created_at": now,
                "updated_at": now,
            },
            {
                "_id": ObjectId(),
                "game_code": "G4N7P2",
                "rule_variant": "berkeley_any",
                "white": {"user_id": "u3", "username": "x", "connected": True},
                "black": None,
                "state": "waiting",
                "turn": None,
                "move_number": 1,
                "created_at": now + timedelta(minutes=1),
                "updated_at": now,
            },
        ]
    )
    service = GameService(games)

    game = await service.get_game(game_id=str(gid))
    mine = await service.get_my_games(user_id="u2", limit=10)

    assert game.game_code == "F4N7P2"
    assert [item.game_code for item in mine] == ["F4N7P2"]

    with pytest.raises(GameNotFoundError):
        await service.get_game(game_id="invalid")


@pytest.mark.asyncio
async def test_get_my_games_uses_metadata_projection_and_merges_player_branches() -> None:
    games = FakeGamesCollection()
    now = datetime.now(UTC)
    games.docs.extend(
        [
            {
                "_id": ObjectId(),
                "game_code": "AA2222",
                "rule_variant": "berkeley_any",
                "white": {"user_id": "u1", "username": "both", "connected": True, "role": "user"},
                "black": {"user_id": "u1", "username": "both-again", "connected": True, "role": "user"},
                "state": "active",
                "turn": "white",
                "move_number": 4,
                "created_at": now + timedelta(minutes=3),
                "updated_at": now + timedelta(minutes=3),
                "moves": [{"ply": index} for index in range(2000)],
                "engine_state": {"large": "ignored"},
            },
            {
                "_id": ObjectId(),
                "game_code": "BB3333",
                "rule_variant": "berkeley_any",
                "white": {"user_id": "u2", "username": "white", "connected": True, "role": "user"},
                "black": {"user_id": "u1", "username": "black", "connected": True, "role": "user"},
                "state": "active",
                "turn": "black",
                "move_number": 3,
                "created_at": now + timedelta(minutes=2),
                "updated_at": now + timedelta(minutes=2),
                "moves": [{"ply": index} for index in range(1000)],
            },
            {
                "_id": ObjectId(),
                "game_code": "CC4444",
                "rule_variant": "berkeley_any",
                "white": {"user_id": "u1", "username": "white", "connected": True, "role": "user"},
                "black": {"user_id": "u3", "username": "black", "connected": True, "role": "user"},
                "state": "completed",
                "turn": None,
                "move_number": 2,
                "created_at": now + timedelta(minutes=1),
                "updated_at": now + timedelta(minutes=1),
                "result": {"winner": "white", "reason": "resignation"},
                "moves": [{"ply": index} for index in range(500)],
            },
        ]
    )
    service = GameService(games)

    mine = await service.get_my_games(user_id="u1", limit=2)

    assert [item.game_code for item in mine] == ["AA2222", "BB3333"]
    assert mine[0].model_dump().keys() == mine[1].model_dump().keys()
    assert games.find_calls == [
        ({"white.user_id": "u1"}, GAME_METADATA_PROJECTION),
        ({"black.user_id": "u1"}, GAME_METADATA_PROJECTION),
    ]


@pytest.mark.asyncio
async def test_get_my_games_includes_archived_completed_games_with_metadata_projection() -> None:
    games = FakeGamesCollection()
    archives = FakeGamesCollection()
    now = datetime.now(UTC)
    games.docs.append(
        {
            "_id": ObjectId(),
            "game_code": "K7K2M9",
            "rule_variant": "berkeley_any",
            "white": {"user_id": "u1", "username": "white", "connected": True, "role": "user"},
            "black": {"user_id": "u2", "username": "black", "connected": True, "role": "user"},
            "state": "active",
            "turn": "white",
            "move_number": 3,
            "created_at": now,
            "updated_at": now,
            "moves": [{"ply": index} for index in range(1000)],
        }
    )
    archives.docs.append(
        {
            "_id": ObjectId(),
            "game_code": "ARCH23",
            "rule_variant": "berkeley_any",
            "white": {"user_id": "u3", "username": "white", "connected": True, "role": "user"},
            "black": {"user_id": "u1", "username": "black", "connected": True, "role": "user"},
            "state": "completed",
            "turn": None,
            "move_number": 9,
            "created_at": now + timedelta(minutes=1),
            "updated_at": now + timedelta(minutes=1),
            "result": {"winner": "black", "reason": "resignation"},
            "moves": [{"ply": index} for index in range(2000)],
            "engine_state": {"large": "ignored"},
        }
    )
    service = GameService(games, archives_collection=archives)

    mine = await service.get_my_games(user_id="u1", limit=10)

    assert [item.game_code for item in mine] == ["ARCH23", "K7K2M9"]
    assert games.find_calls == [
        ({"white.user_id": "u1"}, GAME_METADATA_PROJECTION),
        ({"black.user_id": "u1"}, GAME_METADATA_PROJECTION),
    ]
    assert archives.find_calls == [
        ({"white.user_id": "u1"}, GAME_METADATA_PROJECTION),
        ({"black.user_id": "u1"}, GAME_METADATA_PROJECTION),
    ]


@pytest.mark.asyncio
async def test_get_my_active_games_reads_only_live_collection_and_excludes_completed() -> None:
    games = FakeGamesCollection()
    archives = FakeGamesCollection()
    now = datetime.now(UTC)
    games.docs.extend(
        [
            {
                "_id": ObjectId(),
                "game_code": "A7K2M9",
                "rule_variant": "berkeley_any",
                "white": {"user_id": "u1", "username": "white", "connected": True, "role": "user"},
                "black": {"user_id": "u2", "username": "black", "connected": True, "role": "user"},
                "state": "active",
                "turn": "white",
                "move_number": 4,
                "created_at": now,
                "updated_at": now,
            },
            {
                "_id": ObjectId(),
                "game_code": "D7N2M9",
                "rule_variant": "berkeley_any",
                "white": {"user_id": "u1", "username": "white", "connected": True, "role": "user"},
                "black": {"user_id": "u2", "username": "black", "connected": True, "role": "user"},
                "state": "completed",
                "turn": None,
                "move_number": 8,
                "created_at": now + timedelta(minutes=1),
                "updated_at": now + timedelta(minutes=1),
                "result": {"winner": "white", "reason": "resignation"},
            },
        ]
    )
    archives.docs.append(
        {
            "_id": ObjectId(),
            "game_code": "ARCH23",
            "rule_variant": "berkeley_any",
            "white": {"user_id": "u1", "username": "white", "connected": True, "role": "user"},
            "black": {"user_id": "u2", "username": "black", "connected": True, "role": "user"},
            "state": "completed",
            "turn": None,
            "move_number": 9,
            "created_at": now + timedelta(minutes=2),
            "updated_at": now + timedelta(minutes=2),
            "result": {"winner": "white", "reason": "resignation"},
        }
    )
    service = GameService(games, archives_collection=archives)

    mine = await service.get_my_active_games(user_id="u1", limit=10)

    assert [item.game_code for item in mine] == ["A7K2M9"]
    assert "opponent_id" not in mine[0].model_dump()
    assert games.find_calls == [
        ({"state": {"$ne": "completed"}, "white.user_id": "u1"}, GAME_METADATA_PROJECTION),
        ({"state": {"$ne": "completed"}, "black.user_id": "u1"}, GAME_METADATA_PROJECTION),
    ]
    assert archives.find_calls == []


@pytest.mark.asyncio
@pytest.mark.parametrize("variant", sorted(SUPPORTED_RULE_VARIANTS))
async def test_compact_saves_and_existing_dense_games_resume_identically(variant, monkeypatch):
    games = FakeGamesCollection()
    game = active_game_doc(rule_variant=variant)
    gid = game["game_code"]
    monkeypatch.setattr(GameService, "utcnow", staticmethod(lambda: game["created_at"]))
    games.docs.append(game)
    service = GameService(games)
    replies = []
    engine = create_new_game(rule_variant=variant)
    if variant in {"berkeley_any", "english", "crazykrieg"}:
        ask_any(engine)
        replies.append(await service.execute_ask_any(game_id=gid, user_id="u1"))
    for user, uci in (("u1", "e2e4"), ("u2", "d7d5"), ("u1", "e4d5")):
        attempt_move(engine, uci)
        replies.append(await service.execute_move(game_id=gid, user_id=user, uci=uci))

    # Recreate the old BSON layout from public action results and the library's
    # original encoder, including the intermediate referee answers.
    sparse = games.docs[0]
    dense = deepcopy(sparse)
    optional = (
        "special_announcement", "capture_square", "captured_piece_announcement", "dropped_piece_announcement",
        "en_passant_announced", "promotion_announced", "next_turn_pawn_tries", "next_turn_has_pawn_capture",
        "next_turn_pawn_try_squares",
    )
    for record, old, reply in zip(sparse["moves"], dense["moves"], replies, strict=True):
        for key in optional:
            old[key] = reply[key]
            if reply[key] is None:
                assert key not in record
            else:
                assert record[key] == reply[key]
        assert set(record["replay_fen"]) == {"full", "white", "black"}
        assert record["checks"] == reply["checks"]

    old_engine = serialize_berkeley_game(engine)
    dense["engine_state"] = old_engine
    for side in ("white_scoresheet", "black_scoresheet"):
        for history in ("moves_own", "moves_opponent"):
            compact_turns = sparse["engine_state"]["game_state"][side][history]
            old_turns = old_engine["game_state"][side][history]
            for turn, old_turn in zip(compact_turns, old_turns, strict=True):
                for (question, answer), (old_question, old_answer) in zip(turn, old_turn, strict=True):
                    assert question == old_question
                    assert answer == {key: value for key, value in old_answer.items() if value is not None}
    assert len(BSON.encode(sparse)) < len(BSON.encode(dense))

    # Reload both wire encodings as MongoDB would return them.
    resumed = []
    for saved in (sparse, dense):
        collection = FakeGamesCollection()
        collection.docs.append(BSON.encode(saved).decode(codec_options=CodecOptions(tz_aware=True)))
        resumed.append(GameService(collection))
    current, previous = resumed
    for user in ("u1", "u2"):
        expected_state = await previous.get_game_state(game_id=gid, user_id=user)
        expected_history = await previous.get_game_transcript(game_id=gid, user_id=user)
        assert await current.get_game_state(game_id=gid, user_id=user) == expected_state
        assert await current.get_game_transcript(game_id=gid, user_id=user) == expected_history
    for reopened in resumed:
        await reopened.execute_move(game_id=gid, user_id="u2", uci="g8f6")
    assert current._games.docs[0]["moves"] == previous._games.docs[0]["moves"]
    assert current._games.docs[0]["engine_state"] == previous._games.docs[0]["engine_state"]

    for saved in (sparse, dense):
        saved.update(state="completed", turn=None, result={"winner": "white", "reason": "resignation"})
    archive = FakeGamesCollection()
    archive.docs.append(sparse)
    old_archive = FakeGamesCollection()
    old_archive.docs.append(dense)
    reviews = GameService(FakeGamesCollection(), archive)
    old_reviews = GameService(FakeGamesCollection(), old_archive)
    for user in ("u1", "u2"):
        expected_review = await old_reviews.get_game_review(game_id=gid, user_id=user)
        assert await reviews.get_game_review(game_id=gid, user_id=user) == expected_review


def test_loading_dense_records_compacts_only_the_cache_copy():
    service = GameService(FakeGamesCollection())
    game = active_game_doc()
    game["moves"] = ["legacy entry", {"capture_square": None, "uci": None, "checks": [], "unknown": None}]
    engine = create_new_game(any_rule=True)
    ask_any(engine)
    game["engine_state"] = serialize_berkeley_game(engine)
    entry = service._cache_entry_locked(game, persisted=True)
    assert entry.game["moves"] == ["legacy entry", {"uci": None, "checks": [], "unknown": None}]
    assert not entry.dirty and "capture_square" in game["moves"][1]
    for row, expected in ((entry.game, False), (game, True)):
        question, answer = row["engine_state"]["game_state"]["white_scoresheet"]["moves_own"][0][0]
        assert question["chess_move"] is None
        assert ("capture_at_square" in answer) == expected


@pytest.mark.asyncio
async def test_background_flush_passes_one_detached_snapshot_to_the_database(monkeypatch):
    game = active_game_doc(white_role="bot", black_role="bot")
    entry = CachedGameEntry(game=game, dirty=True)
    collection = FakeGamesCollection()
    service = GameService(collection)

    async def replace(query, snapshot, *, upsert):
        assert not entry.lock.locked()
        assert snapshot is not game and snapshot["moves"] is not game["moves"]
        game["moves"].append({"ply": 1})
        entry.version += 1
        assert snapshot["moves"] == []

    monkeypatch.setattr(collection, "replace_one", replace, raising=False)
    with patch.object(game_service_module, "deepcopy", wraps=deepcopy) as copy_game:
        await service._flush_entry(entry, reason="test")
    copy_game.assert_called_once_with(game)
    assert entry.dirty and entry.game is game


@pytest.mark.asyncio
@pytest.mark.parametrize("variant", ["berkeley", "berkeley_any", "cincinnati", "wild16", "rand", "english", "crazykrieg"])
async def test_public_move_visibility_waits_for_its_checkpoint(variant: str, monkeypatch: pytest.MonkeyPatch) -> None:
    game = active_game_doc(rule_variant=variant)
    gid = game["game_code"]
    games = FakeGamesCollection()
    games.docs.append(deepcopy(game))
    service = GameService(games)
    before = await service.get_game(game_id=gid)
    sub = await service.subscribe_game_events(game_id=gid, user_id="u2")
    assert sub.queue.get_nowait()["move_number"] == 1

    started, release = asyncio.Event(), asyncio.Event()
    replace = service._replace_game_if_current

    async def delayed_save(document, state, checkpoint):
        started.set()
        await release.wait()
        return await replace(document, state, checkpoint)

    monkeypatch.setattr(service, "_replace_game_if_current", delayed_save)
    move = asyncio.create_task(service.execute_move(game_id=gid, user_id="u1", uci="e2e4"))
    try:
        await asyncio.wait_for(started.wait(), 2)
        assert not move.done() and sub.queue.empty()
        assert games.docs[0]["move_number"] == 1
        for viewer, opponent in (("u1", "u2"), ("u2", "u1")):
            assert await service.get_my_active_games(user_id=viewer) == [before]
            assert await service.get_my_games(user_id=viewer) == [before]
            agent = await service.get_my_active_games(user_id=viewer, include_opponent_id=True)
            assert agent[0].model_dump() == {**before.model_dump(), "opponent_id": opponent}
        assert await service.get_my_active_games(user_id="other") == []
        reconnect = await service.subscribe_game_events(game_id=gid, user_id="u2")
        assert reconnect.queue.get_nowait()["move_number"] == 1

        reads = asyncio.gather(
            service.get_game(game_id=gid),
            service.get_game_state(game_id=gid, user_id="u2"),
            service.get_game_transcript(game_id=gid, user_id="u2"),
        )
        await asyncio.sleep(0)
        assert not reads.done()
    finally:
        release.set()
        assert (await asyncio.wait_for(move, 2))["move_done"]

    meta, state, transcript = await reads
    assert meta.move_number == state.move_number == games.docs[0]["move_number"] == 2
    assert len(transcript.moves) == 1
    assert sub.queue.get_nowait()["move_number"] == reconnect.queue.get_nowait()["move_number"] == 2
    resumed = GameService(games)
    assert await resumed.get_game(game_id=gid) == meta
    assert await resumed.get_game_transcript(game_id=gid, user_id="u2") == transcript
    assert (await resumed.get_my_active_games(user_id="u2")) == [meta]


@pytest.mark.asyncio
@pytest.mark.parametrize("ends_game", [False, True])
async def test_delayed_private_save_cannot_roll_back_or_resurrect_a_game(ends_game, monkeypatch):
    games, archives = FakeGamesCollection(), FakeGamesCollection()
    game = active_game_doc(rule_variant="wild16", black_role="bot")
    games.docs.append(game)
    service = GameService(games, archives)
    gid = game["game_code"]
    if ends_game:
        for user, move in [("u1", "f2f3"), ("u2", "e7e5"), ("u1", "g2g4")]:
            assert (await service.execute_move(game_id=gid, user_id=user, uci=move))["move_done"]
    mover, opponent = ("u2", "u1") if ends_game else ("u1", "u2")
    sub = await service.subscribe_game_events(game_id=gid, user_id=opponent)
    previous = sub.queue.get_nowait()
    started, release = asyncio.Event(), asyncio.Event()
    original = service._persist_game_document
    writes = []

    async def delayed_private(snapshot):
        started.set()
        await release.wait()
        matched = await original(snapshot)
        writes.append(matched)
        return matched

    monkeypatch.setattr(service, "_persist_game_document", delayed_private)
    private = await service.execute_move(game_id=gid, user_id=mover, uci="a7a4" if ends_game else "e2e5")
    assert private["announcement"] == "ILLEGAL_MOVE" and not private["move_done"]
    pending = service._cache[game["_id"]].flush_task
    try:
        await asyncio.wait_for(started.wait(), 2)
        assert sub.queue.empty()
        reply = await service.execute_move(game_id=gid, user_id=mover, uci="d8h4" if ends_game else "e2e4")
        assert reply["move_done"] and reply["game_over"] == ends_game
        assert sub.queue.get_nowait()["move_number"] == previous["move_number"] + 1
        stored = deepcopy((archives if ends_game else games).docs[0])
        # A fresh service uses the saved board before the old writer finishes.
        reopened = GameService(games, archives)
        assert (await reopened.get_game(game_id=gid)).move_number == stored["move_number"]
        sheet = stored["engine_state"]["game_state"][("black" if ends_game else "white") + "_scoresheet"]
        assert any(record["main_announcement"] == "ILLEGAL_MOVE" for tries in sheet["moves_own"] for _, record in tries)
    finally:
        release.set()
        await pending

    assert writes == [False]
    await service.shutdown()
    assert (archives if ends_game else games).docs == [stored]
    assert (games if ends_game else archives).docs == []


@pytest.mark.asyncio
@pytest.mark.parametrize("failure", ["before_write", "lost_ack", "cancelled"])
async def test_checkpoint_failure_reloads_the_database_for_queued_reads_and_retries(failure, monkeypatch):
    games = FakeGamesCollection()
    game = active_game_doc()
    games.docs.append(game)
    service = GameService(games)
    gid = game["game_code"]
    sub = await service.subscribe_game_events(game_id=gid, user_id="u2")
    assert sub.queue.get_nowait()["move_number"] == 1
    original = service._replace_game_if_current
    started, release = asyncio.Event(), asyncio.Event()

    async def fail_first(document, state, checkpoint):
        if started.is_set():
            return await original(document, state, checkpoint)
        if failure != "before_write":
            assert await original(document, state, checkpoint)
        started.set()
        await release.wait()
        raise OSError("checkpoint acknowledgement failed")

    monkeypatch.setattr(service, "_replace_game_if_current", fail_first)

    async def submit():
        return await service.execute_move(game_id=gid, user_id="u1", uci="e2e4")

    first = asyncio.create_task(submit())
    await asyncio.wait_for(started.wait(), 2)
    retired = service._cache[game["_id"]]
    state = asyncio.create_task(service.get_game_state(game_id=gid, user_id="u2"))
    metadata = asyncio.create_task(service.get_game(game_id=gid))
    retry = asyncio.create_task(submit())
    await asyncio.sleep(0)
    assert sub.queue.empty() and not retry.done()
    if failure == "cancelled":
        first.cancel()
    release.set()
    with pytest.raises(asyncio.CancelledError if failure == "cancelled" else OSError):
        await first
    expected = 1 if failure == "before_write" else 2
    assert (await state).move_number == (await metadata).move_number == expected
    if failure == "before_write":
        assert (await retry)["move_done"]
        assert sub.queue.get_nowait()["move_number"] == 2
    else:
        with pytest.raises(GameValidationError) as exc:
            await retry
        assert exc.value.code == "NOT_YOUR_TURN"
    assert sub.queue.empty()
    assert retired.discarded and not retired.dirty
    assert len(games.docs[0]["moves"]) == 1
    assert (await GameService(games).get_game(game_id=gid)).move_number == 2


@pytest.mark.asyncio
async def test_conflicting_public_writers_and_stale_private_cache_reload_the_winning_move():
    games = FakeGamesCollection()
    game = active_game_doc()
    games.docs.append(game)
    a, b, c = (GameService(games) for _ in range(3))
    gid = game["game_code"]
    await b.get_game(game_id=gid)
    await c.get_game(game_id=gid)
    stale = c._cache[game["_id"]]
    stale.dirty = True
    assert (await a.execute_move(game_id=gid, user_id="u1", uci="e2e4"))["move_done"]
    with pytest.raises(GameConflictError) as conflict:
        await b.execute_move(game_id=gid, user_id="u1", uci="d2d4")
    assert conflict.value.code == "GAME_CHANGED"
    await c._flush_entry(stale, reason="background")
    assert stale.discarded and (await c.get_game(game_id=gid)).turn == "black"
    winner = c._cache[game["_id"]]
    await c._evict_cached_game(game["_id"], expected=stale)
    assert winner is c._cache[game["_id"]]
    assert [move["uci"] for move in games.docs[0]["moves"]] == ["e2e4"]


@pytest.mark.asyncio
@pytest.mark.parametrize("transition", ["loaded", "evicted"])
async def test_player_game_list_samples_live_state_across_discovery(transition: str, monkeypatch: pytest.MonkeyPatch) -> None:
    games = FakeGamesCollection()
    game = active_game_doc()
    game["game_code"] = "A7K2M9"
    games.docs.append(game)
    service = GameService(games)
    current = {**game, "move_number": 2, "turn": "black"}
    if transition == "evicted":
        current.update(state="completed", turn=None, result={"winner": "white", "reason": "resignation"})
        await service._prime_cache(current, persisted=False)
    read_next = FakeCursor.__anext__

    async def transition_during_read(cursor):
        stored_row = await read_next(cursor)
        if transition == "loaded":
            await service._prime_cache(current, persisted=False)
        else:
            games.docs[0] = current
            await service._evict_cached_game(game["_id"])
        return stored_row

    monkeypatch.setattr(FakeCursor, "__anext__", transition_during_read)
    rows = await service.get_my_active_games(user_id="u1")
    if transition == "loaded":
        assert rows == [await service.get_game(game_id=str(game["_id"]))]
        assert rows[0].move_number == 2
    else:
        assert rows == []


@pytest.mark.asyncio
async def test_active_list_fills_page_after_cached_game_ends() -> None:
    games = FakeGamesCollection()
    older = active_game_doc()
    newer = active_game_doc()
    older.update(game_code="AB2222", created_at=newer["created_at"] - timedelta(minutes=1))
    newer["game_code"] = "BC3333"
    games.docs.extend([older, newer])
    service = GameService(games)
    await service._prime_cache(
        {**newer, "state": "completed", "turn": None, "result": {"winner": "white", "reason": "resignation"}},
        persisted=False,
    )

    assert [row.game_code for row in await service.get_my_active_games(user_id="u1", limit=1)] == ["AB2222"]
    assert await service.get_my_games(user_id="u2", limit=1) == [await service.get_game(game_id=str(newer["_id"]))]
    await service._evict_cached_game(newer["_id"])
    await service._prime_cache({**newer, "white": {"user_id": "someone-else"}}, persisted=False)
    assert [row.game_code for row in await service.get_my_games(user_id="u1", limit=1)] == ["AB2222"]


@pytest.mark.asyncio
async def test_get_my_active_games_stable_opponent_id_for_both_colors() -> None:
    games = FakeGamesCollection()
    now = datetime.now(UTC)
    game = {
        "_id": ObjectId(),
        "game_code": "A7K2M9",
        "rule_variant": "berkeley_any",
        "white": {"user_id": "u1", "username": "white", "connected": True, "role": "user"},
        "black": {"user_id": "u2", "username": "black", "connected": True, "role": "user"},
        "state": "active",
        "turn": "white",
        "move_number": 1,
        "created_at": now,
        "updated_at": now,
    }
    games.docs.append(game)
    service = GameService(games)

    for user_id, opponent_id in (("u1", "u2"), ("u2", "u1")):
        active = await service.get_my_active_games(user_id=user_id, include_opponent_id=True)
        assert active[0].model_dump()["opponent_id"] == opponent_id

    game["black"]["username"] = "renamed"
    active = await service.get_my_active_games(user_id="u1", include_opponent_id=True)
    assert active[0].model_dump()["opponent_id"] == "u2"

    game["state"] = "waiting"
    game["black"] = None
    waiting = await service.get_my_active_games(user_id="u1", include_opponent_id=True)
    assert "opponent_id" not in waiting[0].model_dump()


@pytest.mark.asyncio
async def test_get_my_archived_games_reads_only_archive_collection() -> None:
    games = FakeGamesCollection()
    archives = FakeGamesCollection()
    now = datetime.now(UTC)
    games.docs.append(
        {
            "_id": ObjectId(),
            "game_code": "A7K2M9",
            "rule_variant": "berkeley_any",
            "white": {"user_id": "u1", "username": "white", "connected": True, "role": "user"},
            "black": {"user_id": "u2", "username": "black", "connected": True, "role": "user"},
            "state": "active",
            "turn": "white",
            "move_number": 4,
            "created_at": now,
            "updated_at": now,
        }
    )
    archives.docs.append(
        {
            "_id": ObjectId(),
            "game_code": "ARCH23",
            "rule_variant": "berkeley_any",
            "white": {"user_id": "u3", "username": "white", "connected": True, "role": "user"},
            "black": {"user_id": "u1", "username": "black", "connected": True, "role": "user"},
            "state": "completed",
            "turn": None,
            "move_number": 9,
            "created_at": now + timedelta(minutes=1),
            "updated_at": now + timedelta(minutes=1),
            "result": {"winner": "black", "reason": "resignation"},
            "moves": [{"ply": index} for index in range(2000)],
            "engine_state": {"large": "ignored"},
        }
    )
    service = GameService(games, archives_collection=archives)

    mine = await service.get_my_archived_games(user_id="u1", limit=10)

    assert [item.game_code for item in mine] == ["ARCH23"]
    assert games.find_calls == []
    assert archives.find_calls == [
        ({"white.user_id": "u1"}, GAME_METADATA_PROJECTION),
        ({"black.user_id": "u1"}, GAME_METADATA_PROJECTION),
    ]


@pytest.mark.asyncio
async def test_record_llm_usage_preserves_cached_game_stats_on_flush() -> None:
    games = FakeGamesCollection()
    archives = FakeGamesCollection()
    game_id = ObjectId()
    now = datetime(2026, 7, 6, 12, tzinfo=UTC)
    game = {
        "_id": game_id,
        "game_code": "A7K2M9",
        "rule_variant": "berkeley_any",
        "white": {"user_id": "bot1", "username": "llm_gptnano", "connected": True, "role": "bot"},
        "black": {"user_id": "u2", "username": "opponent", "connected": True, "role": "user"},
        "state": "active",
        "turn": "white",
        "move_number": 4,
        "created_at": now,
        "updated_at": now,
        "moves": [],
    }
    games.docs.append(deepcopy(game))
    service = GameService(games, archives_collection=archives)
    entry = await service._prime_cache(deepcopy(game), persisted=True)
    report = LlmUsageReport(
        game_id=str(game_id),
        game_code="A7K2M9",
        bot_user_id="bot1",
        bot_username="llm_gptnano",
        provider="openai",
        model="gpt-5.4-nano",
        response_id="resp1",
        input_tokens=100,
        cached_input_tokens=20,
        output_tokens=30,
        cache_read_input_tokens=0,
        cache_creation_input_tokens=0,
        total_tokens=130,
        cost_usd=0.002,
    )

    assert await service.record_llm_usage(report, now=now) is True
    assert entry.dirty is True

    await service._flush_entry(entry, reason="usage-test")

    stored = games.docs[0]["stats"]["llm_usage"]["white"]
    assert entry.dirty is False
    assert stored["username"] == "llm_gptnano"
    assert stored["calls"] == 1
    assert stored["input_tokens"] == 100
    assert stored["cached_input_tokens"] == 20
    assert stored["output_tokens"] == 30
    assert stored["total_tokens"] == 130
    assert stored["cost_usd"] == pytest.approx(0.002)
    assert stored["response_ids"] == ["resp1"]


@pytest.mark.asyncio
async def test_record_llm_usage_handles_naive_cached_usage_timestamps() -> None:
    games = FakeGamesCollection()
    archives = FakeGamesCollection()
    game_id = ObjectId()
    prior_recorded_at = datetime(2026, 7, 6, 11)
    now = datetime(2026, 7, 6, 12, tzinfo=UTC)
    game = {
        "_id": game_id,
        "game_code": "A7K2M9",
        "rule_variant": "berkeley_any",
        "white": {"user_id": "bot1", "username": "llm_gptnano", "connected": True, "role": "bot"},
        "black": {"user_id": "u2", "username": "opponent", "connected": True, "role": "user"},
        "state": "active",
        "turn": "white",
        "move_number": 4,
        "created_at": now,
        "updated_at": now,
        "moves": [],
        "stats": {
            "llm_usage": {
                "started_at": prior_recorded_at,
                "updated_at": prior_recorded_at,
                "white": {
                    "user_id": "bot1",
                    "username": "llm_gptnano",
                    "calls": 1,
                    "input_tokens": 50,
                    "cached_input_tokens": 10,
                    "output_tokens": 15,
                    "total_tokens": 65,
                    "cost_usd": 0.001,
                    "providers": ["openai"],
                    "models": ["gpt-5.4-nano"],
                    "response_ids": ["resp0"],
                    "first_recorded_at": prior_recorded_at,
                    "last_recorded_at": prior_recorded_at,
                },
            }
        },
    }
    games.docs.append(deepcopy(game))
    service = GameService(games, archives_collection=archives)
    entry = await service._prime_cache(deepcopy(game), persisted=True)
    report = LlmUsageReport(
        game_id=str(game_id),
        game_code="A7K2M9",
        bot_user_id="bot1",
        bot_username="llm_gptnano",
        provider="openai",
        model="gpt-5.4-nano",
        response_id="resp1",
        input_tokens=100,
        cached_input_tokens=20,
        output_tokens=30,
        cache_read_input_tokens=0,
        cache_creation_input_tokens=0,
        total_tokens=130,
        cost_usd=0.002,
    )

    assert await service.record_llm_usage(report, now=now) is True

    await service._flush_entry(entry, reason="usage-test")

    usage = games.docs[0]["stats"]["llm_usage"]
    stored = usage["white"]
    assert usage["started_at"] == prior_recorded_at
    assert usage["updated_at"] == now
    assert stored["calls"] == 2
    assert stored["input_tokens"] == 150
    assert stored["cached_input_tokens"] == 30
    assert stored["output_tokens"] == 45
    assert stored["total_tokens"] == 195
    assert stored["cost_usd"] == pytest.approx(0.003)
    assert stored["response_ids"] == ["resp0", "resp1"]
    assert stored["first_recorded_at"] == prior_recorded_at
    assert stored["last_recorded_at"] == now


@pytest.mark.asyncio
async def test_get_my_games_caches_player_user_lookups_within_response() -> None:
    games = FakeGamesCollection()
    archives = FakeGamesCollection()
    users = FakeUsersCollection(
        docs=[
            {"_id": "u1", "username": "repeat", "stats": default_user_stats_payload()},
            {"_id": "u2", "username": "opponent", "stats": default_user_stats_payload()},
        ]
    )
    now = datetime.now(UTC)
    for offset, collection in enumerate((games, archives)):
        collection.docs.append(
            {
                "_id": ObjectId(),
                "game_code": f"A7K2M{9 - offset}",
                "rule_variant": "berkeley_any",
                "white": {"user_id": "u1", "username": "repeat", "connected": True, "role": "user"},
                "black": {"user_id": "u2", "username": "opponent", "connected": True, "role": "user"},
                "state": "completed" if collection is archives else "active",
                "turn": None,
                "move_number": 3,
                "created_at": now + timedelta(minutes=offset),
                "updated_at": now + timedelta(minutes=offset),
                "result": {"winner": "white", "reason": "resignation"},
            }
        )
    service = GameService(games, users_collection=users, archives_collection=archives)

    mine = await service.get_my_games(user_id="u1", limit=10)

    assert len(mine) == 2
    lookup_ids = [call.get("_id") for call in users.find_one_calls]
    assert lookup_ids.count("u1") == 1
    assert lookup_ids.count("u2") == 1


@pytest.mark.asyncio
async def test_get_game_uses_live_user_elo_over_stale_embedded_elo() -> None:
    games = FakeGamesCollection()
    users = FakeUsersCollection(
        docs=[
            {"_id": "u1", "username": "w", "stats": {"elo": 1333}},
            {"_id": "u2", "username": "b", "stats": {"elo": 1444}},
        ]
    )
    now = datetime.now(UTC)
    gid = ObjectId()
    games.docs.append(
        {
            "_id": gid,
            "game_code": "R4N7P2",
            "rule_variant": "berkeley_any",
            "white": {"user_id": "u1", "username": "w", "connected": True, "elo": 1200},
            "black": {"user_id": "u2", "username": "b", "connected": True, "elo": 1200},
            "state": "active",
            "turn": "white",
            "move_number": 12,
            "created_at": now,
            "updated_at": now,
        }
    )
    service = GameService(games, users_collection=users)

    game = await service.get_game(game_id=str(gid))

    assert game.white.elo == 1333
    assert game.black.elo == 1444


@pytest.mark.asyncio
async def test_get_game_uses_archive_and_derives_missing_insufficient_reason() -> None:
    games = FakeGamesCollection()
    archives = FakeGamesCollection()
    now = datetime.now(UTC)
    gid = ObjectId()
    archives.docs.append(
        {
            "_id": gid,
            "game_code": "H4N7P2",
            "rule_variant": "berkeley_any",
            "white": {"user_id": "u1", "username": "w", "connected": True, "role": "user"},
            "black": {"user_id": "u2", "username": "b", "connected": True, "role": "bot"},
            "state": "completed",
            "turn": None,
            "move_number": 9,
            "moves": [
                {
                    "ply": 8,
                    "color": "black",
                    "question_type": "COMMON",
                    "uci": "a1a2",
                    "announcement": "REGULAR_MOVE",
                    "special_announcement": "DRAW_INSUFFICIENT",
                    "move_done": True,
                    "timestamp": now,
                }
            ],
            "result": {"winner": None, "reason": None},
            "created_at": now,
            "updated_at": now,
        }
    )
    service = GameService(games, archives_collection=archives)

    game = await service.get_game(game_id=str(gid))

    assert game.game_code == "H4N7P2"
    assert game.result == {"winner": None, "reason": "insufficient"}


@pytest.mark.asyncio
async def test_get_lobby_stats_counts_active_and_completed_windows() -> None:
    games = FakeGamesCollection()
    archives = FakeGamesCollection()
    now = datetime(2026, 4, 3, 22, 0, tzinfo=UTC)
    games.docs.extend(
        [
            {"_id": ObjectId(), "state": "active", "updated_at": now},
            {"_id": ObjectId(), "state": "active", "updated_at": now},
            {"_id": ObjectId(), "state": "waiting", "updated_at": now},
        ]
    )
    archives.docs.extend(
        [
            {"_id": ObjectId(), "state": "completed", "updated_at": now - timedelta(minutes=15)},
            {"_id": ObjectId(), "state": "completed", "updated_at": now - timedelta(hours=3)},
            {"_id": ObjectId(), "state": "completed", "updated_at": now - timedelta(days=2)},
        ]
    )
    service = GameService(games, archives_collection=archives)
    service.utcnow = lambda: now  # type: ignore[method-assign]

    stats = await service.get_lobby_stats()

    assert stats.active_games_now == 2
    assert stats.completed_last_hour == 1
    assert stats.completed_last_24_hours == 2
    assert stats.completed_total == 3


@pytest.mark.asyncio
async def test_get_lobby_stats_uses_archive_estimate_for_completed_total() -> None:
    games = FakeGamesCollection()
    archives = FakeGamesCollection()
    now = datetime(2026, 6, 20, 22, 0, tzinfo=UTC)
    games.docs.append({"_id": ObjectId(), "state": "active", "updated_at": now})
    archives.docs.extend(
        [
            {"_id": ObjectId(), "state": "completed", "updated_at": now - timedelta(minutes=30)},
            {"_id": ObjectId(), "state": "completed", "updated_at": now - timedelta(days=2)},
            {"_id": ObjectId(), "state": "archiving", "updated_at": now},
        ]
    )
    estimate_calls = 0

    async def estimated_document_count() -> int:
        nonlocal estimate_calls
        estimate_calls += 1
        return 99

    archives.estimated_document_count = estimated_document_count  # type: ignore[attr-defined]
    service = GameService(games, archives_collection=archives)
    service.utcnow = lambda: now  # type: ignore[method-assign]

    stats = await service.get_lobby_stats()

    assert estimate_calls == 1
    assert stats.active_games_now == 1
    assert stats.completed_last_hour == 1
    assert stats.completed_last_24_hours == 1
    assert stats.completed_total == 99


@pytest.mark.asyncio
async def test_get_lobby_stats_counts_completed_total_exactly_without_archive_collection() -> None:
    games = FakeGamesCollection()
    now = datetime(2026, 6, 20, 22, 0, tzinfo=UTC)
    games.docs.extend(
        [
            {"_id": ObjectId(), "state": "active", "updated_at": now},
            {"_id": ObjectId(), "state": "completed", "updated_at": now - timedelta(minutes=30)},
            {"_id": ObjectId(), "state": "waiting", "updated_at": now},
        ]
    )
    service = GameService(games)
    service.utcnow = lambda: now  # type: ignore[method-assign]

    stats = await service.get_lobby_stats()

    assert stats.active_games_now == 1
    assert stats.completed_last_hour == 1
    assert stats.completed_last_24_hours == 1
    assert stats.completed_total == 1


@pytest.mark.asyncio
async def test_stored_scoresheets_prefers_engine_state_only() -> None:
    game = {
        "engine_state": serialize_game_state(create_new_game(any_rule=True)),
        "moves": [],
    }

    scoresheets = GameService._stored_scoresheets(game)

    assert scoresheets["white"]["color"] == "white"
    assert scoresheets["black"]["color"] == "black"


@pytest.mark.asyncio
async def test_get_game_and_resign_and_delete_not_found_paths() -> None:
    games = FakeGamesCollection()
    service = GameService(games)

    with pytest.raises(GameNotFoundError):
        await service.get_game(game_id=str(ObjectId()))
    with pytest.raises(GameNotFoundError):
        await service.resign_game(game_id=str(ObjectId()), user_id="u1")
    with pytest.raises(GameNotFoundError):
        await service.delete_waiting_game(game_id=str(ObjectId()), user_id="u1")


@pytest.mark.asyncio
async def test_resign_requires_active_participant_and_completes_game_and_race() -> None:
    games = FakeGamesCollection()
    game = active_game_doc()
    game["_id"] = ObjectId()
    game["game_code"] = "C4N7P2"
    game["move_number"] = 7
    games.docs.append(game)
    service = GameService(games)

    result = await service.resign_game(game_id=str(game["_id"]), user_id="u1")
    assert result["result"] == {"winner": "black", "reason": "resignation"}
    assert games.docs[0]["state"] == "active"
    await service.flush_all()
    assert games.docs[0]["state"] == "completed"

    with pytest.raises(GameValidationError):
        await service.resign_game(game_id=str(game["_id"]), user_id="u2")

    games.docs[0]["state"] = "active"
    games.docs[0]["result"] = None
    games.docs[0]["turn"] = "white"
    games.docs[0]["time_control"]["active_color"] = "white"
    service = GameService(games)
    await service.resign_game(game_id=str(game["_id"]), user_id="u2")
    await service.shutdown()
    assert games.docs[0]["result"] == {"winner": "white", "reason": "resignation"}


@pytest.mark.asyncio
async def test_resign_rejects_non_participant() -> None:
    games = FakeGamesCollection()
    game = active_game_doc()
    game["_id"] = ObjectId()
    game["game_code"] = "D4N7P2"
    games.docs.append(game)
    service = GameService(games)

    with pytest.raises(GameForbiddenError):
        await service.resign_game(game_id=str(game["_id"]), user_id="u3")


@pytest.mark.asyncio
async def test_get_game_state_auto_completes_llm_bot_at_turn_limit(monkeypatch: pytest.MonkeyPatch) -> None:
    games = FakeGamesCollection()
    game = active_game_doc(white_role="bot", black_role="bot", turn="black")
    game["_id"] = ObjectId()
    game["game_code"] = "L4M7T2"
    game["engine_state"] = None
    game["move_number"] = 257
    game["moves"] = [
        {"ply": index + 1, "question_type": "COMMON", "move_done": True}
        for index in range(256)
    ]
    game["llm_bot_turn_limits"] = {"white": 200, "black": 128}
    games.docs.append(game)
    service = GameService(games)

    state = await service.get_game_state(game_id=str(game["_id"]), user_id="u2")

    assert state.state == "completed"
    assert state.result == {"winner": "white", "reason": "resignation"}
    assert state.ply_count == 256
    assert state.llm_bot_ply_limit is None
    assert state.llm_bot_turn_limit == 128
    await service.flush_all()
    assert games.docs[0]["state"] == "completed"
    assert games.docs[0]["result"] == {"winner": "white", "reason": "resignation"}

    human_games = FakeGamesCollection()
    human_game = active_game_doc(white_role="user", black_role="bot", turn="black")
    human_game["_id"] = ObjectId()
    human_game["game_code"] = "H4M7T2"
    human_game["engine_state"] = None
    human_game["move_number"] = 257
    human_game["moves"] = [
        {"ply": index + 1, "question_type": "COMMON", "move_done": True}
        for index in range(256)
    ]
    human_game["llm_bot_turn_limits"] = {"black": 128}
    human_games.docs.append(human_game)
    human_service = GameService(human_games)
    human_involved_checks = iter([False, True])

    def toggled_human_involved(game: dict) -> bool:  # noqa: ARG001
        return next(human_involved_checks, True)

    monkeypatch.setattr(human_service, "_is_human_involved_game", toggled_human_involved)

    human_state = await human_service.get_game_state(game_id=str(human_game["_id"]), user_id="u1")

    assert human_state.state == "completed"
    assert human_games.docs[0]["state"] == "completed"
    assert human_games.docs[0]["result"] == {"winner": "white", "reason": "resignation"}


@pytest.mark.asyncio
async def test_get_game_state_does_not_count_illegal_attempts_toward_llm_bot_turn_limit() -> None:
    games = FakeGamesCollection()
    game = active_game_doc(white_role="bot", black_role="bot", turn="black")
    game["_id"] = ObjectId()
    game["game_code"] = "N4M7T2"
    game["engine_state"] = None
    game["move_number"] = 255
    game["moves"] = [
        {"ply": index + 1, "question_type": "COMMON", "move_done": True}
        for index in range(254)
    ] + [
        {"ply": 255, "question_type": "COMMON", "move_done": False, "announcement": "ILLEGAL_MOVE"},
        {"ply": 256, "question_type": "ASK_ANY", "move_done": False, "announcement": "HAS_ANY"},
        {"ply": 257, "question_type": "COMMON", "move_done": False, "announcement": "ILLEGAL_MOVE"},
    ]
    game["llm_bot_turn_limits"] = {"black": 128}
    games.docs.append(game)
    service = GameService(games)

    state = await service.get_game_state(game_id=str(game["_id"]), user_id="u2")

    assert state.state == "active"
    assert state.result is None
    assert state.ply_count == 257
    assert state.llm_bot_ply_limit is None
    assert state.llm_bot_turn_limit == 128


def test_bot_vs_bot_llm_turn_limit_sampling_resolves_collisions() -> None:
    class Rng:
        def randint(self, lower: int, upper: int) -> int:
            assert (lower, upper) == (128, 256)
            return 150

    service = GameService(FakeGamesCollection(), rng=Rng())

    assert service._sample_distinct_bot_vs_bot_llm_turn_limits(2) == [150, 151]


def test_llm_usage_and_limit_helpers_cover_fallbacks() -> None:
    service = GameService(FakeGamesCollection())

    assert GameService._successful_board_ply_count({"engine_state": {"game_state": {"move_stack": [1, 2, 3]}}}) == 3
    assert GameService._successful_board_ply_count(
        {"engine_state": {"game_state": {"move_stack": "bad"}}, "moves": [{"question_type": "COMMON", "move_done": True}]}
    ) == 1
    assert GameService._successful_board_ply_count({"moves": "legacy-bad"}) == 0
    assert GameService._stored_llm_bot_ply_limit({"llm_bot_ply_limit": None}) is None
    assert GameService._stored_llm_bot_ply_limit({"llm_bot_ply_limit": "bad"}) is None
    assert GameService._stored_llm_bot_ply_limit({"llm_bot_ply_limit": 0}) is None
    assert GameService._stored_llm_bot_ply_limit_for_color(
        {"llm_bot_ply_limits": {"white": "bad"}, "llm_bot_ply_limit": 64},
        "white",
    ) is None
    assert GameService._stored_llm_bot_ply_limit_for_color({"llm_bot_ply_limits": {"white": "32"}}, "white") == 32
    assert GameService._stored_llm_bot_ply_limit_for_color({"llm_bot_ply_limits": {"white": 0}}, "white") is None
    assert GameService._stored_llm_bot_ply_limit_for_color(
        {"llm_bot_ply_limits": {}, "llm_bot_ply_limit": 64},
        "white",
    ) == 64
    assert GameService._stored_llm_bot_ply_limit_for_color({"llm_bot_ply_limit": 64}, "white") == 64
    assert GameService._stored_llm_bot_turn_limit({"llm_bot_turn_limit": None}) is None
    assert GameService._stored_llm_bot_turn_limit({"llm_bot_turn_limit": "bad"}) is None
    assert GameService._stored_llm_bot_turn_limit({"llm_bot_turn_limit": 0}) is None
    assert GameService._stored_llm_bot_turn_limit_for_color(
        {"llm_bot_turn_limits": {"black": "bad"}, "llm_bot_turn_limit": 128},
        "black",
    ) is None
    assert GameService._stored_llm_bot_turn_limit_for_color({"llm_bot_turn_limits": {"black": "64"}}, "black") == 64
    assert GameService._stored_llm_bot_turn_limit_for_color({"llm_bot_turn_limits": {"black": 0}}, "black") is None
    assert GameService._stored_llm_bot_turn_limit_for_color(
        {"llm_bot_turn_limits": {}, "llm_bot_turn_limit": 128},
        "black",
    ) == 128
    assert GameService._stored_llm_bot_turn_limit_for_color({"llm_bot_turn_limit": 128}, "black") == 128

    bot_game = {
        "white": {"role": "bot"},
        "black": {"role": "bot"},
        "llm_bot_ply_limit": 64,
        "llm_bot_turn_limit": 128,
    }
    assert service._visible_llm_bot_ply_limit(game=bot_game, viewer_color="white") == 64
    assert service._visible_llm_bot_turn_limit(game=bot_game, viewer_color="white") == 128
    assert service._visible_llm_bot_ply_limit(
        game={**bot_game, "llm_bot_turn_limits": {"white": 150}},
        viewer_color="white",
    ) is None
    assert service._visible_llm_bot_ply_limit(
        game={"white": {"role": "user"}, "black": {"role": "bot"}, "llm_bot_ply_limit": 64},
        viewer_color="black",
    ) is None
    assert service._visible_llm_bot_ply_limit(
        game={"white": {"role": "bot"}, "black": {"role": "bot"}, "llm_bot_ply_limit": 64},
        viewer_color="green",
    ) is None
    assert service._visible_llm_bot_turn_limit(game={"white": {"role": "user"}}, viewer_color="white") is None
    assert service._visible_llm_bot_turn_limit(game={"white": {"role": "bot"}}, viewer_color="black") is None
    assert 128 <= service._sample_bot_vs_bot_llm_turn_limit() <= 256
    sampled = service._sample_distinct_bot_vs_bot_llm_turn_limits(1)
    assert len(sampled) == 1
    assert 128 <= sampled[0] <= 256

    class CollisionRng:
        def randint(self, lower: int, upper: int) -> int:  # noqa: ARG002
            return 150

    assert GameService(FakeGamesCollection(), rng=CollisionRng())._sample_distinct_bot_vs_bot_llm_turn_limits(3) == [
        150,
        151,
        152,
    ]

    clock = ClockState(white_remaining=1.0, black_remaining=2.0, active_color=None)
    service._clock = SimpleNamespace(response_clock=lambda **kwargs: clock)  # type: ignore[method-assign]
    response = SimpleNamespace(model_copy=lambda *, update: update["clock"])
    assert service._game_state_response_with_current_clock(
        response,
        time_control=None,
        now=datetime(2026, 7, 6, tzinfo=UTC),
    ) is clock


def test_apply_llm_bot_turn_limit_rejects_ineligible_games_and_completes_eligible_bot() -> None:
    service = GameService(FakeGamesCollection())
    now = datetime(2026, 7, 6, tzinfo=UTC)

    base = active_game_doc(white_role="bot", black_role="bot", turn="white")
    base["engine_state"] = None
    base["moves"] = [
        {"question_type": "COMMON", "move_done": True},
        {"question_type": "COMMON", "move_done": True},
    ]
    base["llm_bot_turn_limits"] = {"white": 1}

    for mutation in (
        lambda game: game.update({"state": "completed"}),
        lambda game: game.update({"white": {"role": "user"}}),
        lambda game: game.update({"turn": "green"}),
        lambda game: game.pop("llm_bot_turn_limits"),
        lambda game: game.update({"white": None}),
        lambda game: (game.pop("llm_bot_turn_limits"), game.update({"llm_bot_turn_limit": 1, "llm_bot_user_id": "other"})),
    ):
        game = deepcopy(base)
        mutation(game)
        assert service._apply_llm_bot_turn_limit_locked(game=game, now=now) is False

    eligible = deepcopy(base)
    assert service._apply_llm_bot_turn_limit_locked(game=eligible, now=now) is True
    assert eligible["state"] == "completed"
    assert eligible["turn"] is None
    assert eligible["result"] == {"winner": "black", "reason": "resignation"}


@pytest.mark.asyncio
async def test_bot_doc_and_bot_vs_bot_limit_payload_cover_non_llm_fallbacks() -> None:
    service = GameService(FakeGamesCollection(), users_collection=FakeUsersCollection())

    assert await service._bot_doc_for_player({"user_id": "missing", "username": "randobot"}) == {
        "_id": "missing",
        "username": "randobot",
        "role": "bot",
        "bot_profile": {},
    }
    assert await service._bot_vs_bot_llm_limit_payload(
        white={"user_id": "missing-white", "username": "randobot", "role": "bot"},
        black={"user_id": "human", "username": "player", "role": "user"},
    ) == {}


@pytest.mark.asyncio
async def test_record_llm_usage_resolves_non_object_game_refs_and_updates_cache(monkeypatch: pytest.MonkeyPatch) -> None:
    games = FakeGamesCollection()
    now = datetime(2026, 7, 6, 12, tzinfo=UTC)
    game = {
        "_id": ObjectId(),
        "game_code": "CODE12",
        "rule_variant": "berkeley_any",
        "white": {"user_id": "bot1", "username": "llm_gptnano", "connected": True, "role": "bot"},
        "black": {"user_id": "u2", "username": "opponent", "connected": True, "role": "user"},
        "state": "active",
        "turn": "white",
        "move_number": 4,
        "created_at": now,
        "updated_at": now,
        "moves": [],
    }
    games.docs.append(deepcopy(game))
    service = GameService(games)
    entry = await service._prime_cache(deepcopy(game), persisted=True)
    report = LlmUsageReport(
        game_id="missing",
        game_code="CODE12",
        bot_user_id="bot1",
        bot_username="llm_gptnano",
        provider="openai",
        model="gpt-5.4-nano",
        response_id="resp-code",
        input_tokens=100,
        cached_input_tokens=20,
        output_tokens=30,
        cache_read_input_tokens=0,
        cache_creation_input_tokens=0,
        total_tokens=130,
        cost_usd=0.002,
    )

    assert await service.record_llm_usage(report, now=now) is True
    assert entry.dirty is True
    assert entry.game["stats"]["llm_usage"]["white"]["response_ids"] == ["resp-code"]

    assert await service.record_llm_usage(report, now=now) is True

    uncached_report = LlmUsageReport(
        game_id=str(game["_id"]),
        game_code=None,
        bot_user_id="bot1",
        bot_username="llm_gptnano",
        provider="openai",
        model="gpt-5.4-nano",
        response_id="resp-uncached",
        input_tokens=10,
        cached_input_tokens=0,
        output_tokens=3,
        cache_read_input_tokens=0,
        cache_creation_input_tokens=0,
        total_tokens=13,
        cost_usd=0.001,
    )
    service._cache.clear()
    assert await service.record_llm_usage(uncached_report, now=now) is True

    empty_ref_report = LlmUsageReport(
        game_id="",
        game_code="",
        bot_user_id="bot1",
        bot_username="llm_gptnano",
        provider="openai",
        model="gpt-5.4-nano",
        response_id="resp-empty",
        input_tokens=1,
        cached_input_tokens=0,
        output_tokens=1,
        cache_read_input_tokens=0,
        cache_creation_input_tokens=0,
        total_tokens=2,
        cost_usd=0.0,
    )
    assert await service.record_llm_usage(empty_ref_report, now=now) is False

    async def no_store(*args, **kwargs):  # noqa: ANN002, ANN003, ARG001
        return False

    monkeypatch.setattr(game_service_module, "apply_llm_usage_to_game_stats", lambda *args, **kwargs: False)
    monkeypatch.setattr(game_service_module, "store_llm_usage_in_game_stats", no_store)
    cached_entry = await service._prime_cache(deepcopy(game), persisted=True)
    assert await service.record_llm_usage(uncached_report, now=now) is False
    assert cached_entry.dirty is False


@pytest.mark.asyncio
async def test_delete_waiting_game_requires_creator_waiting_and_handles_race() -> None:
    games = FakeGamesCollection()
    gid = ObjectId()
    now = datetime.now(UTC)
    games.docs.append(
        {
            "_id": gid,
            "game_code": "E4N7P2",
            "rule_variant": "berkeley_any",
            "white": {"user_id": "u1", "username": "creator", "connected": True},
            "black": None,
            "state": "waiting",
            "turn": None,
            "move_number": 1,
            "created_at": now,
            "updated_at": now,
        }
    )
    service = GameService(games)

    with pytest.raises(GameForbiddenError):
        await service.delete_waiting_game(game_id=str(gid), user_id="u2")

    await service.delete_waiting_game(game_id=str(gid), user_id="u1")
    assert games.docs == []

    games.docs.append(
        {
            "_id": gid,
            "game_code": "E4N7P2",
            "rule_variant": "berkeley_any",
            "white": {"user_id": "u1", "username": "creator", "connected": True},
            "black": None,
            "state": "active",
            "turn": None,
            "move_number": 1,
            "created_at": now,
            "updated_at": now,
        }
    )
    with pytest.raises(GameConflictError):
        await service.delete_waiting_game(game_id=str(gid), user_id="u1")

    games.docs[0]["state"] = "waiting"

    async def zero_delete(*args, **kwargs):  # noqa: ANN002, ANN003
        return FakeDeleteResult(0)

    games.delete_one = zero_delete  # type: ignore[method-assign]
    with pytest.raises(GameConflictError):
        await service.delete_waiting_game(game_id=str(gid), user_id="u1")


@pytest.mark.asyncio
async def test_hydrate_document_and_waiting_black_player_mapping() -> None:
    games = FakeGamesCollection()
    gid = ObjectId()
    now = datetime.now(UTC)
    games.docs.append(
        {
            "_id": gid,
            "game_code": "K7K2M9",
            "rule_variant": "berkeley_any",
            "creator_color": "black",
            "white": None,
            "black": {"user_id": "u1", "username": "creator", "connected": True},
            "state": "waiting",
            "turn": None,
            "move_number": 1,
            "created_at": now,
            "updated_at": now,
        }
    )
    service = GameService(games)

    hydrated = await service.hydrate_document(game_id=str(gid))
    mine = await service.get_my_games(user_id="u1")

    assert hydrated.game_code == "K7K2M9"
    assert hydrated.white is None
    assert hydrated.black and hydrated.black.username == "creator"
    assert mine[0].white is None
    assert mine[0].black and mine[0].black.username == "creator"


@pytest.mark.asyncio
async def test_public_pawn_answer_is_saved_before_reply() -> None:
    games = FakeGamesCollection()
    game = active_game_doc()
    games.docs.append(game)
    service = GameService(games)

    response = await service.execute_ask_any(game_id=str(game["_id"]), user_id="u1")

    assert response["announcement"] in {"HAS_ANY", "NO_ANY"}
    assert len(games.docs[0]["moves"]) == 1
    assert games.docs[0]["moves"][0]["question_type"] == "ASK_ANY"


@pytest.mark.asyncio
async def test_game_event_subscribers_receive_initial_and_mutation_events() -> None:
    games = FakeGamesCollection()
    game = active_game_doc()
    games.docs.append(game)
    service = GameService(games)

    subscription = await service.subscribe_game_events(game_id=str(game["_id"]), user_id="u1")
    try:
        connected = await asyncio.wait_for(subscription.queue.get(), timeout=0.1)
        assert connected["type"] == "connected"
        assert connected["game_id"] == str(game["_id"])
        assert connected["state"] == "active"

        await service.execute_move(game_id=str(game["_id"]), user_id="u1", uci="e2e4")

        changed = await asyncio.wait_for(subscription.queue.get(), timeout=0.1)
        assert changed["type"] == "game_changed"
        assert changed["turn"] == "black"
        assert changed["move_number"] == 2
    finally:
        await service.unsubscribe_game_events(subscription)

    assert service._event_subscribers == {}


@pytest.mark.asyncio
async def test_game_event_subscribers_receive_join_events() -> None:
    games = FakeGamesCollection()
    now = datetime.now(UTC)
    game = {
        "_id": ObjectId(),
        "game_code": "A7K2M9",
        "rule_variant": "berkeley_any",
        "creator_color": "black",
        "white": None,
        "black": {"user_id": "u1", "username": "creator", "connected": True},
        "state": "waiting",
        "turn": None,
        "move_number": 1,
        "created_at": now,
        "updated_at": now,
    }
    games.docs.append(game)
    service = GameService(games)

    subscription = await service.subscribe_game_events(game_id=str(game["_id"]), user_id="u1")
    try:
        await asyncio.wait_for(subscription.queue.get(), timeout=0.1)

        await service.join_game(user_id="u2", username="joiner", game_code="a7k2m9")

        changed = await asyncio.wait_for(subscription.queue.get(), timeout=0.1)
        assert changed["type"] == "game_changed"
        assert changed["state"] == "active"
        assert changed["turn"] == "white"
    finally:
        await service.unsubscribe_game_events(subscription)


@pytest.mark.asyncio
async def test_game_event_subscription_rejects_non_participants() -> None:
    games = FakeGamesCollection()
    game = active_game_doc()
    games.docs.append(game)
    service = GameService(games)

    with pytest.raises(GameForbiddenError):
        await service.subscribe_game_events(game_id=str(game["_id"]), user_id="u3")


@pytest.mark.asyncio
async def test_shutdown_flushes_dirty_cached_games() -> None:
    games = FakeGamesCollection()
    game = active_game_doc(white_role="bot", black_role="bot")
    game["moves"] = [{"ply": index + 1, "question_type": "COMMON"} for index in range(19)]
    games.docs.append(game)
    service = GameService(games)

    await service.execute_ask_any(game_id=str(game["_id"]), user_id="u1")

    assert len(games.docs[0]["moves"]) == 19
    await service.shutdown()
    assert len(games.docs[0]["moves"]) == 20


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("play_reply", "fail_pending", "expected_writes"),
    [(False, False, [2]), (True, False, [2, 3]), (False, True, [2, 2]), (True, True, [2, 3])],
)
async def test_shutdown_waits_for_pending_save_and_restores_latest_position(
    monkeypatch, play_reply, fail_pending, expected_writes
) -> None:
    games = FakeGamesCollection()
    game = active_game_doc(rule_variant="wild16", white_role="bot", black_role="bot")
    games.docs.append(game)
    service = GameService(games)
    gid = game["game_code"]
    started = asyncio.Event()
    release = asyncio.Event()
    writes = []
    persist = service._persist_game_document

    async def write(snapshot):
        writes.append(snapshot["move_number"])
        if len(writes) == 1:
            started.set()
            await release.wait()
            if fail_pending:
                raise OSError("background save failed")
        return await persist(snapshot)

    monkeypatch.setattr(service, "_persist_game_document", write)
    await service.execute_move(game_id=gid, user_id="u1", uci="e2e4")
    service._schedule_flush(service._cache[game["_id"]], reason="background")
    await started.wait()
    if play_reply:
        await service.execute_move(game_id=gid, user_id="u2", uci="e7e5")
    entry = service._cache[game["_id"]]
    latest = service._persistable_game(entry.game)

    stopping = asyncio.create_task(service.shutdown())
    try:
        await asyncio.sleep(0)  # Let shutdown reach the pending save.
        assert writes == [2]
        assert not stopping.done()
    finally:
        release.set()
        await stopping

    assert writes == expected_writes
    assert games.docs[0] == latest
    assert entry.flush_task is None
    assert not entry.dirty
    reopened = await GameService(games).get_game(game_id=gid)
    assert (reopened.move_number, reopened.turn) == (latest["move_number"], latest["turn"])


@pytest.mark.asyncio
async def test_shutdown_surfaces_final_save_failure_and_leaves_position_retryable(monkeypatch) -> None:
    games = FakeGamesCollection()
    game = active_game_doc()
    games.docs.append(game)
    service = GameService(games)
    entry = CachedGameEntry(game={**game, "move_number": 2}, dirty=True, version=1)
    service._cache[game["_id"]] = entry

    with monkeypatch.context() as patcher:
        patcher.setattr(service, "_persist_game_document", AsyncMock(side_effect=OSError("final save failed")))
        with pytest.raises(OSError, match="final save failed"):
            await service.shutdown()
    assert entry.dirty
    await service.shutdown()
    assert games.docs[0]["move_number"] == 2
    assert not entry.dirty


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("winner", "white_bucket", "black_bucket"),
    [
        ("white", "games_won", "games_lost"),
        ("black", "games_lost", "games_won"),
        (None, "games_drawn", "games_drawn"),
    ],
)
async def test_finalize_completed_game_updates_stats_and_archive_for_all_outcomes(
    winner: str | None,
    white_bucket: str,
    black_bucket: str,
) -> None:
    games = FakeGamesCollection()
    archives = FakeGamesCollection()
    users = FakeUsersCollection(
        docs=[
            {
                "_id": "white-user",
                "username": "white",
                "role": "user",
                "stats": default_user_stats_payload(),
                "bot_profile": None,
            },
            {
                "_id": "black-bot",
                "username": "blackbot",
                "role": "bot",
                "stats": default_user_stats_payload(),
                "bot_profile": {"display_name": "Black Bot"},
            },
        ]
    )
    now = datetime(2026, 4, 7, tzinfo=UTC)
    game = {
        "_id": ObjectId(),
        "game_code": "DONE42",
        "rule_variant": "berkeley_any",
        "white": {"user_id": "white-user", "username": "white", "role": "user"},
        "black": {"user_id": "black-bot", "username": "blackbot", "role": "bot"},
        "state": "completed",
        "result": {"winner": winner, "reason": "stalemate" if winner is None else "checkmate"},
        "moves": [],
        "created_at": now,
        "updated_at": now,
    }
    games.docs.append(game)
    service = GameService(games, archives_collection=archives, users_collection=users)

    finalized = await service._finalize_completed_game(game)

    assert finalized["stats_recorded_at"] is not None
    assert finalized["rating_snapshot"]["white_track"] == "vs_bots"
    assert finalized["rating_snapshot"]["black_track"] == "vs_humans"
    assert archives.docs[0] == {**finalized, "move_count": 0, "turn_count": 0}
    assert games.docs == []

    white_stats = users.docs[0]["stats"]
    black_stats = users.docs[1]["stats"]
    assert white_stats["games_played"] == 1
    assert black_stats["games_played"] == 1
    assert white_stats[white_bucket] == 1
    assert black_stats[black_bucket] == 1
    assert white_stats["results"]["overall"][white_bucket] == 1
    assert black_stats["results"]["overall"][black_bucket] == 1
    assert white_stats["results"]["vs_bots"][white_bucket] == 1
    assert black_stats["results"]["vs_humans"][black_bucket] == 1


@pytest.mark.asyncio
async def test_archive_completed_game_evicts_profile_metric_caches_for_players() -> None:
    UserService.clear_profile_metrics_cache()
    try:
        UserService._cache_profile_metrics("white-user", 1, {"completed_games": 1})
        UserService._cache_profile_metrics("black-bot", 1, {"completed_games": 1})
        UserService._cache_profile_metrics("spectator", 1, {"completed_games": 1})
        games = FakeGamesCollection()
        archives = FakeGamesCollection()
        now = datetime(2026, 4, 7, tzinfo=UTC)
        game = {
            "_id": ObjectId(),
            "game_code": "DONE44",
            "rule_variant": "berkeley_any",
            "white": {"user_id": "white-user", "username": "white", "role": "user"},
            "black": {"user_id": "black-bot", "username": "blackbot", "role": "bot"},
            "state": "completed",
            "result": {"winner": "white", "reason": "checkmate"},
            "moves": [],
            "created_at": now,
            "updated_at": now,
        }
        games.docs.append(game)
        service = GameService(games, archives_collection=archives)

        await service._archive_completed_game_and_delete_live(game)

        assert "white-user" not in UserService._profile_metrics_cache
        assert "black-bot" not in UserService._profile_metrics_cache
        assert "spectator" in UserService._profile_metrics_cache
    finally:
        UserService.clear_profile_metrics_cache()


@pytest.mark.asyncio
async def test_finalize_completed_game_does_not_record_stats_for_stale_completed_copy() -> None:
    games = FakeGamesCollection()
    archives = FakeGamesCollection()
    users = FakeUsersCollection(
        docs=[
            {
                "_id": "white-user",
                "username": "white",
                "role": "user",
                "stats": default_user_stats_payload(),
            },
            {
                "_id": "black-bot",
                "username": "blackbot",
                "role": "bot",
                "stats": default_user_stats_payload(),
            },
        ]
    )
    now = datetime(2026, 4, 7, tzinfo=UTC)
    game = {
        "_id": ObjectId(),
        "game_code": "DONE43",
        "rule_variant": "wild16",
        "white": {"user_id": "white-user", "username": "white", "role": "user"},
        "black": {"user_id": "black-bot", "username": "blackbot", "role": "bot"},
        "state": "completed",
        "result": {"winner": "white", "reason": "checkmate"},
        "moves": [],
        "created_at": now,
        "updated_at": now,
    }
    stale_completed_copy = deepcopy(game)
    games.docs.append(game)
    service = GameService(games, archives_collection=archives, users_collection=users)

    finalized = await service._finalize_completed_game(game)
    repeated = await service._finalize_completed_game(stale_completed_copy)

    assert repeated == {**finalized, "move_count": 0, "turn_count": 0}
    assert len(archives.docs) == 1
    assert games.docs == []
    assert users.docs[0]["stats"]["games_played"] == 1
    assert users.docs[1]["stats"]["games_played"] == 1
    assert users.docs[1]["stats"]["games_lost"] == 1
    assert archives.docs[0]["rating_snapshot"]["black_before"] == 1200


@pytest.mark.asyncio
async def test_finalize_completed_game_short_circuits_when_not_completed_or_already_recorded() -> None:
    games = FakeGamesCollection()
    archives = FakeGamesCollection()
    service = GameService(games, archives_collection=archives)
    waiting_game = {"_id": ObjectId(), "state": "waiting"}
    recorded_game = {
        "_id": ObjectId(),
        "state": "completed",
        "stats_recorded_at": datetime(2026, 4, 8, tzinfo=UTC),
        "white": {"user_id": "u1", "username": "white"},
        "black": {"user_id": "u2", "username": "black"},
        "result": {"winner": "white", "reason": "checkmate"},
    }

    assert await service._finalize_completed_game(waiting_game) is waiting_game
    games.docs.append(recorded_game)
    await service._finalize_completed_game(recorded_game)

    assert archives.docs[0] == {**recorded_game, "move_count": 0, "turn_count": 0}
    assert games.docs == []


@pytest.mark.asyncio
async def test_finalize_completed_game_keeps_live_doc_when_archive_verify_fails() -> None:
    class CorruptingArchiveCollection(FakeGamesCollection):
        async def find_one(self, query: dict, projection: dict | None = None):
            doc = await super().find_one(query, projection)
            if doc is None:
                return None
            corrupted = deepcopy(doc)
            corrupted["updated_at"] = datetime(2030, 1, 1, tzinfo=UTC)
            return corrupted

    games = FakeGamesCollection()
    archives = CorruptingArchiveCollection()
    game = {
        "_id": ObjectId(),
        "game_code": "MISMT1",
        "state": "completed",
        "stats_recorded_at": datetime(2026, 4, 8, tzinfo=UTC),
        "white": {"user_id": "u1", "username": "white"},
        "black": {"user_id": "u2", "username": "black"},
        "result": {"winner": "white", "reason": "checkmate"},
        "updated_at": datetime(2026, 4, 8, tzinfo=UTC),
    }
    games.docs.append(deepcopy(game))
    service = GameService(games, archives_collection=archives)

    with pytest.raises(GameConflictError) as exc:
        await service._finalize_completed_game(game)

    assert exc.value.code == "ARCHIVE_WRITE_MISMATCH"
    assert games.docs[0]["_id"] == game["_id"]


@pytest.mark.asyncio
async def test_finalize_completed_game_accepts_mongo_datetime_round_trip_when_verifying_archive() -> None:
    def stored_shape(value):  # noqa: ANN001
        if isinstance(value, datetime):
            return value.astimezone(UTC).replace(tzinfo=None, microsecond=(value.microsecond // 1000) * 1000)
        if isinstance(value, dict):
            return {key: stored_shape(item) for key, item in value.items()}
        if isinstance(value, tuple):
            return [stored_shape(item) for item in value]
        if isinstance(value, list):
            return [stored_shape(item) for item in value]
        return value

    class MongoRoundTripArchiveCollection(FakeGamesCollection):
        async def find_one(self, query: dict, projection: dict | None = None):
            doc = await super().find_one(query, projection)
            if doc is None:
                return None
            return stored_shape(deepcopy(doc))

    games = FakeGamesCollection()
    archives = MongoRoundTripArchiveCollection()
    game = {
        "_id": ObjectId(),
        "game_code": "BSON42",
        "state": "completed",
        "stats_recorded_at": datetime(2026, 4, 8, 10, 20, 30, 456789, tzinfo=UTC),
        "white": {"user_id": "u1", "username": "white"},
        "black": {"user_id": "u2", "username": "black"},
        "result": {"winner": "white", "reason": "checkmate"},
        "moves": [{"next_turn_pawn_try_squares": (8, 9)}],
        "updated_at": datetime(2026, 4, 8, 11, 22, 33, 987654, tzinfo=UTC),
    }
    games.docs.append(deepcopy(game))
    service = GameService(games, archives_collection=archives)

    await service._finalize_completed_game(game)

    assert archives.docs[0] == {**game, "move_count": 1, "turn_count": 0}
    assert games.docs == []


@pytest.mark.asyncio
async def test_game_service_user_lookup_update_and_join_cooldown_support_object_id_strings() -> None:
    oid = ObjectId()
    users = FakeUsersCollection(
        docs=[
            {
                "_id": oid,
                "username": "joinerbot",
                "role": "bot",
                "stats": default_user_stats_payload(),
                "bot_profile": {"display_name": "Joiner Bot"},
            }
        ]
    )
    service = GameService(FakeGamesCollection(), users_collection=users)

    assert (await service._find_user_doc(str(oid)))["username"] == "joinerbot"
    assert await service._find_user_doc("not-an-object-id") is None

    updated_stats = default_user_stats_payload()
    updated_stats["elo"] = 1300
    updated_stats["ratings"]["overall"]["elo"] = 1300
    await service._update_user_stats(user_id=str(oid), stats=updated_stats)
    now = datetime(2026, 4, 8, 12, tzinfo=UTC)
    await service._set_bot_join_cooldown(user_id=str(oid), now=now)

    assert users.docs[0]["stats"]["elo"] == 1300
    assert users.docs[0]["bot_profile"]["last_bot_game_joined_at"] == now


@pytest.mark.asyncio
async def test_count_documents_and_game_id_resolution_cover_fallback_paths() -> None:
    class ListOnlyCollection:
        def __init__(self, docs: list[dict]):
            self.docs = docs

    class CursorOnlyCollection:
        def __init__(self, docs: list[dict]):
            self._docs = docs

        def find(self, query: dict):
            matched = []
            for doc in self._docs:
                if doc.get("state") == query.get("state"):
                    matched.append(doc)
            return FakeCursor(matched)

    now = datetime(2026, 4, 9, tzinfo=UTC)
    service = GameService(FakeGamesCollection())
    list_only = ListOnlyCollection(
        [
            {"_id": 1, "state": "completed", "updated_at": now},
            {"_id": 2, "state": "completed", "updated_at": now - timedelta(days=2)},
            {"_id": 3, "state": "active", "updated_at": now},
        ]
    )
    cursor_only = CursorOnlyCollection(
        [
            {"_id": 4, "state": "completed"},
            {"_id": 5, "state": "completed"},
            {"_id": 6, "state": "waiting"},
        ]
    )

    assert await service._count_documents(None, {"state": "completed"}) == 0
    assert (
        await service._count_documents(
            list_only,
            {"state": "completed", "updated_at": {"$gte": now - timedelta(hours=1)}},
        )
        == 1
    )
    assert await service._count_documents(cursor_only, {"state": "completed"}) == 2

    games = FakeGamesCollection()
    archives = FakeGamesCollection()
    local_id = ObjectId()
    archive_id = ObjectId()
    games.docs.append({"_id": local_id, "game_code": "LOCAL1"})
    archives.docs.append({"_id": archive_id, "game_code": "ARCH1"})
    resolving_service = GameService(games, archives_collection=archives)

    assert await resolving_service._resolve_live_game_object_id("local1") == local_id
    with pytest.raises(GameNotFoundError):
        await resolving_service._resolve_live_game_object_id("arch1")
    assert await resolving_service._resolve_archived_game_object_id("arch1") == archive_id
    with pytest.raises(GameNotFoundError):
        await resolving_service._resolve_live_game_object_id("   ")


def test_result_scoresheet_and_bot_variant_helpers_cover_uncommon_branches() -> None:
    assert GameService._final_result_from_special("CHECKMATE_BLACK_WINS") == {"winner": "black", "reason": "checkmate"}
    assert GameService._final_result_from_special("DRAW_STALEMATE") == {"winner": None, "reason": "stalemate"}
    assert GameService._final_result_from_special("STALEMATE_WHITE_WINS") == {"winner": "white", "reason": "stalemate"}
    assert GameService._final_result_from_special("STALEMATE_BLACK_WINS") == {"winner": "black", "reason": "stalemate"}
    assert GameService._final_result_from_special("DRAW_TOOMANYREVERSIBLEMOVES") == {
        "winner": None,
        "reason": "too_many_reversible_moves",
    }
    assert GameService._final_result_from_special("UNKNOWN") is None
    assert GameService._normalized_result(
        result={"winner": "white", "reason": "timeout"},
        moves=[{"special_announcement": "DRAW_STALEMATE"}],
    ) == {"winner": "white", "reason": "timeout"}
    assert GameService._normalized_result(
        result={"winner": "black"},
        moves=[
            {"special_announcement": None},
            {"special_announcement": "UNKNOWN"},
            {"special_announcement": "DRAW_STALEMATE"},
        ],
    ) == {"winner": "black", "reason": "stalemate"}
    assert GameService._normalized_result(
        result=None,
        moves=[{"special_announcement": "STALEMATE_WHITE_WINS"}],
    ) == {"winner": "white", "reason": "stalemate"}

    engine = create_new_game(any_rule=True)
    engine_scoresheets = GameService._stored_scoresheets({"moves": []}, engine)
    empty_scoresheets = GameService._stored_scoresheets({"moves": []})
    assert engine_scoresheets["white"]["color"] == "white"
    assert set(empty_scoresheets) == {"white", "black"}

    bootstrap = GameService(FakeGamesCollection())._load_or_bootstrap_engine(
        {"state": "waiting", "rule_variant": "berkeley_any"}
    )
    assert bootstrap is not None

    class PawnStub:
        must_use_pawns = True

    GameService._repair_forced_pawn_capture_state(game={"state": "active", "moves": []}, engine=PawnStub())
    GameService._repair_forced_pawn_capture_state(
        game={"state": "active", "moves": [{"question_type": "COMMON", "announcement": "REGULAR_MOVE", "move_done": True}]},
        engine=PawnStub(),
    )
    GameService._repair_forced_pawn_capture_state(
        game={"state": "active", "moves": [{"question_type": "ASK_ANY", "announcement": "HAS_ANY", "move_done": False}]},
        engine=PawnStub(),
    )

    assert GameService._bot_supported_rule_variants({"username": "randobotany", "bot_profile": {}}) == ["berkeley_any"]
    assert GameService._bot_supported_rule_variants({"username": "randobot", "bot_profile": {}}) == [
        "berkeley",
        "berkeley_any",
        "cincinnati",
        "wild16",
        "rand",
        "english",
        "crazykrieg",
    ]
    assert GameService._bot_supported_rule_variants({"username": "llm_gptnano", "bot_profile": {}}) == [
        "berkeley",
        "berkeley_any",
    ]
    assert GameService._bot_supported_rule_variants({"username": "simpleheuristics", "bot_profile": {}}) == [
        "berkeley",
        "berkeley_any",
    ]
    assert GameService._bot_supported_rule_variants(
        {
            "username": "simpleheuristics",
            "bot_profile": {"supported_rule_variants": ["berkeley", "berkeley_any", "wild16"]},
        }
    ) == [
        "berkeley",
        "berkeley_any",
        "wild16",
    ]
    assert GameService._bot_supported_rule_variants(
        {"username": "custombot", "bot_profile": {"supported_rule_variants": ["wild16"]}}
    ) == ["wild16"]


@pytest.mark.asyncio
async def test_waiting_game_and_bot_join_helpers_cover_list_and_missing_user_branches() -> None:
    class ListOnlyGames:
        def __init__(self, docs: list[dict]):
            self.docs = docs

        async def find_one(self, query: dict):
            for doc in self.docs:
                if doc.get("state") == query.get("state") and doc.get("white", {}).get("user_id") == query.get("white.user_id"):
                    return doc
            return None

    now = datetime(2026, 4, 9, 15, tzinfo=UTC)
    gid = ObjectId()
    games = ListOnlyGames(
        [
            {
                "_id": gid,
                "state": "waiting",
                "expires_at": now - timedelta(seconds=1),
                "white": {"user_id": "creator", "username": "creatorbot", "role": "bot"},
            }
        ]
    )
    service = GameService(games, users_collection=FakeUsersCollection())
    service.utcnow = lambda: now  # type: ignore[method-assign]

    assert await service._find_waiting_game_for_creator(user_id="creator") is None
    assert games.docs == []

    with pytest.raises(GameForbiddenError) as exc:
        await service._enforce_bot_join_rules(
            user_id="missing-bot",
            game={"white": {"user_id": "creator", "role": "bot"}},
            now=now,
        )
    assert exc.value.code == "BOT_INACTIVE"


@pytest.mark.asyncio
async def test_load_bot_validation_errors_cover_unavailable_invalid_and_missing_paths() -> None:
    with pytest.raises(GameValidationError) as unavailable_exc:
        await GameService(FakeGamesCollection(), users_collection=None)._load_bot(str(ObjectId()))
    assert unavailable_exc.value.code == "BOT_UNAVAILABLE"

    service = GameService(FakeGamesCollection(), users_collection=FakeUsersCollection())
    with pytest.raises(GameValidationError) as invalid_exc:
        await service._load_bot("bad-id")
    assert invalid_exc.value.code == "BOT_NOT_FOUND"

    with pytest.raises(GameValidationError) as missing_exc:
        await service._load_bot(str(ObjectId()))
    assert missing_exc.value.code == "BOT_NOT_FOUND"


@pytest.mark.asyncio
async def test_create_game_with_bot_as_black_places_bot_on_white_side() -> None:
    games = FakeGamesCollection()
    users = FakeUsersCollection(
        docs=[
            {
                "_id": ObjectId("507f1f77bcf86cd799439011"),
                "username": "randobot",
                "username_display": "Random Bot",
                "role": "bot",
                "status": "active",
                "bot_profile": {"display_name": "Random Bot", "supported_rule_variants": ["berkeley", "berkeley_any"]},
                "stats": {"elo": 1315},
            }
        ]
    )
    service = GameService(games, users_collection=users)

    response = await service.create_game(
        user_id="u1",
        username="creator",
        request=CreateGameRequest(
            opponent_type="bot",
            bot_id="507f1f77bcf86cd799439011",
            play_as="black",
            time_control="rapid",
        ),
    )

    assert response.play_as == "black"
    assert games.docs[0]["white"]["username"] == "randobot"
    assert games.docs[0]["black"]["username"] == "creator"


def finish_next_game_read_after(monkeypatch, games, oid, callback):
    """Let another operation finish before returning a snapshot from the fake store."""
    read = games.find_one

    async def overlapping_read(query, projection=None):
        snapshot = deepcopy(await read(query, projection))
        if query == {"_id": oid}:
            monkeypatch.setattr(games, "find_one", read)
            await callback()
        return snapshot

    monkeypatch.setattr(games, "find_one", overlapping_read)


@pytest.mark.parametrize("delayed", ["metadata", "state"])
@pytest.mark.parametrize("variant", sorted(SUPPORTED_RULE_VARIANTS))
@pytest.mark.asyncio
async def test_concurrent_resume_reads_share_the_played_move(delayed, variant, monkeypatch) -> None:
    games = FakeGamesCollection()
    game = active_game_doc(rule_variant=variant)
    games.docs.append(game)
    service = GameService(games)
    monkeypatch.setattr(service, "_schedule_flush", lambda entry, *, reason: None)
    code = game["game_code"]

    async def metadata():
        return await service.get_game(game_id=code)

    async def state():
        return await service.get_game_state(game_id=code, user_id="u2")

    late, early = (metadata, state) if delayed == "metadata" else (state, metadata)

    async def resume_and_play():
        before = await early()
        assert (before.turn, before.move_number) == ("white", 1)
        if variant == "wild16":
            assert not (await service.execute_move(game_id=code, user_id="u1", uci="e2e5"))["move_done"]
            after_retry = await metadata()
            assert (after_retry.turn, after_retry.move_number) == (before.turn, before.move_number)
        assert (await service.execute_move(game_id=code, user_id="u1", uci="e2e4"))["move_done"]

    finish_next_game_read_after(monkeypatch, games, game["_id"], resume_and_play)
    response = await late()
    assert (response.turn, response.move_number) == ("black", 2)
    assert games.docs[0]["move_number"] == 2
    current = await early()
    assert (current.turn, current.move_number) == (response.turn, response.move_number)
    await service.flush_all()
    assert games.docs[0]["move_number"] == 2


@pytest.mark.parametrize("stored_state", [None, "waiting"])
@pytest.mark.asyncio
async def test_cold_read_sees_game_activated_during_lookup(stored_state, monkeypatch) -> None:
    games = FakeGamesCollection()
    game = active_game_doc()
    if stored_state:
        games.docs.append({**game, "state": stored_state, "turn": None})
    service = GameService(games)
    gid = str(game["_id"])

    async def activate():
        games.docs[:] = [game]
        assert (await service.get_game_state(game_id=gid, user_id="u1")).state == "active"

    finish_next_game_read_after(monkeypatch, games, game["_id"], activate)
    assert (await service.get_game(game_id=gid)).state == "active"


@pytest.mark.asyncio
async def test_expired_waiting_snapshot_cannot_evict_a_successful_join(monkeypatch) -> None:
    games = FakeGamesCollection()
    game = active_game_doc()
    games.docs.append({**game, "state": "waiting", "expires_at": game["created_at"] - timedelta(seconds=1)})
    service = GameService(games)
    gid = str(game["_id"])

    async def join_before_delete(query):
        assert query == {"_id": game["_id"], "state": "waiting"}
        games.docs[:] = [game]
        await service.get_game_state(game_id=gid, user_id="u1")
        return FakeDeleteResult(0)

    monkeypatch.setattr(games, "delete_one", join_before_delete)
    assert (await service.get_game(game_id=gid)).state == "active"
    assert await service._get_cached_entry(game["_id"]) is not None


@pytest.mark.asyncio
async def test_pending_read_follows_a_game_to_its_archive(monkeypatch) -> None:
    games, archives = FakeGamesCollection(), FakeGamesCollection()
    game = active_game_doc()
    games.docs.append(game)
    service = GameService(games, archives_collection=archives)
    monkeypatch.setattr(service, "_schedule_flush", lambda entry, *, reason: None)

    async def finish_game():
        await service.resign_game(game_id=game["game_code"], user_id="u1")
        await service.flush_all()

    finish_next_game_read_after(monkeypatch, games, game["_id"], finish_game)
    metadata = await service.get_game(game_id=game["game_code"])
    assert metadata.state == "completed"
    assert metadata.result == {"winner": "black", "reason": "resignation"}
    assert await service._get_cached_entry(game["_id"]) is None


@pytest.mark.asyncio
async def test_pending_read_retries_after_uncached_pre_start_expiry(monkeypatch) -> None:
    games = FakeGamesCollection()
    game = active_game_doc()
    now = game["updated_at"] + PRE_START_ACTIVE_GAME_TTL + timedelta(seconds=1)
    game["time_control"]["active_color"] = None
    games.docs.append(game)
    collection = SimpleNamespace(docs=games.docs, find_one=games.find_one)
    service = GameService(collection)

    async def expire():
        await service._expire_pre_start_active_games(now=now)

    finish_next_game_read_after(monkeypatch, collection, game["_id"], expire)
    with pytest.raises(GameNotFoundError):
        await service.get_game(game_id=str(game["_id"]))
    assert await service._get_cached_entry(game["_id"]) is None


@pytest.mark.asyncio
@pytest.mark.parametrize(("role", "stored_move"), [("user", 2), ("bot", 1)])
async def test_pre_start_expiry_uses_the_current_live_position(monkeypatch, role, stored_move) -> None:
    games = FakeGamesCollection()
    game = active_game_doc(white_role=role, black_role=role)
    game["time_control"]["active_color"] = None
    games.docs.append(game)
    service = GameService(SimpleNamespace(docs=games.docs, find_one=games.find_one))
    now = game["updated_at"] + PRE_START_ACTIVE_GAME_TTL + timedelta(seconds=1)
    monkeypatch.setattr(service, "_schedule_flush", lambda entry, *, reason: None)
    gid = str(game["_id"])
    await service.get_game(game_id=gid)
    await service._evict_cached_game(game["_id"], pre_start_expiry=now)
    assert await service._get_cached_entry(game["_id"]) is None

    assert (await service.execute_move(game_id=gid, user_id="u1", uci="e2e4"))["move_done"]
    await service._expire_pre_start_active_games(now=now)
    await service._evict_cached_game(game["_id"], pre_start_expiry=now)
    assert len(games.docs) == 1 and games.docs[0]["move_number"] == stored_move
    assert (await service.get_game(game_id=gid)).move_number == 2


@pytest.mark.asyncio
async def test_get_live_game_document_removes_expired_waiting_games_from_cache_and_db() -> None:
    now = datetime(2026, 4, 10, tzinfo=UTC)

    class FrozenGameService(GameService):
        @staticmethod
        def utcnow() -> datetime:
            return now

    games = FakeGamesCollection()
    cached_id = ObjectId()
    uncached_id = ObjectId()
    games.docs.extend(
        [
            {
                "_id": cached_id,
                "game_code": "CACHE1",
                "state": "waiting",
                "white": {"user_id": "u1", "username": "creator"},
                "expires_at": now - timedelta(seconds=1),
            },
            {
                "_id": uncached_id,
                "game_code": "DBONLY1",
                "state": "waiting",
                "white": {"user_id": "u1", "username": "creator"},
                "expires_at": now - timedelta(seconds=1),
            },
        ]
    )
    service = FrozenGameService(games)
    await service._prime_cache(games.docs[0], persisted=True)

    assert await service._get_live_game_document(game_id=str(cached_id)) is None
    assert await service._get_live_game_document(game_id=str(uncached_id)) is None
    assert games.docs == []


@pytest.mark.asyncio
async def test_get_recent_completed_games_skips_missing_black_and_handles_absent_archive() -> None:
    no_archive_service = GameService(FakeGamesCollection(), archives_collection=None)
    assert (await no_archive_service.get_recent_completed_games(limit=5)).games == []

    archives = FakeGamesCollection()
    now = datetime(2026, 4, 10, tzinfo=UTC)
    archives.docs.extend(
        [
            {
                "_id": ObjectId(),
                "game_code": "MSSBK2",
                "state": "completed",
                "white": {"username": "white", "connected": True},
                "black": None,
                "updated_at": now,
            },
            {
                "_id": ObjectId(),
                "game_code": "R4DY22",
                "rule_variant": "berkeley_any",
                "state": "completed",
                "white": {"username": "white", "connected": True, "role": "user"},
                "black": {"username": "black", "connected": True, "role": "bot"},
                "result": {"winner": "black", "reason": "checkmate"},
                "updated_at": now - timedelta(minutes=1),
                "created_at": now - timedelta(minutes=2),
            },
        ]
    )
    service = GameService(FakeGamesCollection(), archives_collection=archives)

    recent = await service.get_recent_completed_games(limit=5)

    assert [item.game_code for item in recent.games] == ["R4DY22"]


@pytest.mark.asyncio
async def test_background_flush_helpers_and_sweep_guards_cover_due_entry_paths(monkeypatch: pytest.MonkeyPatch) -> None:
    now = datetime(2026, 4, 11, tzinfo=UTC)
    service = GameService(FakeGamesCollection())
    service.utcnow = lambda: now  # type: ignore[method-assign]
    entry = CachedGameEntry(
        game={
            "_id": ObjectId(),
            "state": "active",
            "moves": [],
            "white": {"role": "bot"},
            "black": {"role": "bot"},
        },
        dirty=False,
        last_activity_at=now,
        last_persisted_ply=0,
    )

    assert await service._should_flush_entry(entry) is False
    entry.dirty = True
    entry.game["state"] = "completed"
    assert await service._should_flush_entry(entry) is True
    entry.game["state"] = "active"
    entry.game["white"]["role"] = "user"
    assert await service._should_flush_entry(entry) is True
    entry.game["white"]["role"] = "bot"
    entry.game["moves"] = [{"ply": index + 1} for index in range(BOT_GAME_FLUSH_PLIES)]
    assert await service._should_flush_entry(entry) is True
    entry.game["moves"] = []
    entry.last_activity_at = now - BOT_GAME_IDLE_FLUSH
    assert await service._should_flush_entry(entry) is True

    flushed: list[str] = []
    service._cache[entry.game["_id"]] = entry

    async def always_due(item: CachedGameEntry) -> bool:  # noqa: ARG001
        return True

    monkeypatch.setattr(service, "_should_flush_entry", always_due)
    monkeypatch.setattr(service, "_schedule_flush", lambda item, reason: flushed.append(reason))  # noqa: ARG005
    await service._flush_due_entries()
    assert flushed == ["background"]

    sweep_calls: list[tuple[str, datetime]] = []

    async def expire(*, now: datetime) -> None:
        sweep_calls.append(("expire", now))

    async def sweep(*, now: datetime) -> None:
        sweep_calls.append(("timeout", now))

    monkeypatch.setattr(service, "_expire_waiting_games", expire)
    monkeypatch.setattr(service, "_sweep_timeouts", sweep)
    service._last_waiting_game_sweep_at = None
    service._last_timeout_sweep_at = None
    await service._maybe_expire_waiting_games()
    await service._maybe_expire_waiting_games()
    await service._maybe_sweep_timeouts()
    await service._maybe_sweep_timeouts()

    assert sweep_calls == [("expire", now), ("timeout", now)]


@pytest.mark.asyncio
async def test_pre_start_active_sweep_deletes_abandoned_games_without_history() -> None:
    games = FakeGamesCollection()
    now = datetime(2026, 5, 16, 18, tzinfo=UTC)

    def pre_start_doc(code: str, *, updated_at: datetime, moves: list[dict] | None = None) -> dict:
        return {
            "_id": ObjectId(),
            "game_code": code,
            "rule_variant": "berkeley",
            "creator_color": "black",
            "opponent_type": "human",
            "white": {"user_id": "white", "username": f"white-{code}", "role": "guest"},
            "black": {"user_id": "black", "username": f"black-{code}", "role": "guest"},
            "state": "active",
            "turn": "white",
            "move_number": 1,
            "moves": moves or [],
            "engine_state": serialize_game_state(create_new_game(rule_variant="berkeley")),
            "time_control": {
                "base": 1500.0,
                "increment": 10.0,
                "white_remaining": 1500.0,
                "black_remaining": 1500.0,
                "active_color": None,
                "last_updated_at": updated_at,
            },
            "created_at": updated_at,
            "updated_at": updated_at,
            "expires_at": None,
        }

    stale = pre_start_doc("STALE1", updated_at=now - PRE_START_ACTIVE_GAME_TTL - timedelta(seconds=1))
    illegal_only = pre_start_doc(
        "TRYBAD",
        updated_at=now - PRE_START_ACTIVE_GAME_TTL - timedelta(seconds=1),
        moves=[{"move_done": False, "announcement": "ILLEGAL_MOVE"}],
    )
    young = pre_start_doc("YOUNG1", updated_at=now - PRE_START_ACTIVE_GAME_TTL + timedelta(seconds=1))
    started = pre_start_doc("START1", updated_at=now - PRE_START_ACTIVE_GAME_TTL - timedelta(seconds=1))
    started["move_number"] = 2
    started["moves"] = [{"move_done": True, "announcement": "REGULAR_MOVE"}]
    started["time_control"]["active_color"] = "black"

    games.docs.extend([stale, illegal_only, young, started])
    service = GameService(games)

    await service._expire_pre_start_active_games(now=now)

    assert {game["game_code"] for game in games.docs} == {"YOUNG1", "START1"}


@pytest.mark.asyncio
async def test_pre_start_active_sweep_evicts_cached_abandoned_game() -> None:
    games = FakeGamesCollection()
    now = datetime(2026, 5, 16, 18, tzinfo=UTC)
    gid = ObjectId()
    doc = {
        "_id": gid,
        "game_code": "ZC42PB",
        "rule_variant": "berkeley",
        "creator_color": "black",
        "opponent_type": "human",
        "white": {"user_id": "white", "username": "guest_ernst_benko", "role": "guest"},
        "black": {"user_id": "black", "username": "guest_alexander_sargissian", "role": "guest"},
        "state": "active",
        "turn": "white",
        "move_number": 1,
        "moves": [],
        "engine_state": serialize_game_state(create_new_game(rule_variant="berkeley")),
        "time_control": {
            "base": 1500.0,
            "increment": 10.0,
            "white_remaining": 1500.0,
            "black_remaining": 1500.0,
            "active_color": None,
            "last_updated_at": now - PRE_START_ACTIVE_GAME_TTL - timedelta(minutes=1),
        },
        "created_at": now - PRE_START_ACTIVE_GAME_TTL - timedelta(minutes=1),
        "updated_at": now - PRE_START_ACTIVE_GAME_TTL - timedelta(minutes=1),
        "expires_at": None,
    }
    games.docs.append(doc)
    service = GameService(games)
    await service._prime_cache(doc, persisted=True)

    await service._expire_pre_start_active_games(now=now)

    assert games.docs == []
    assert await service._get_cached_entry(gid) is None


@pytest.mark.asyncio
async def test_timeout_sweep_skips_archive_conflicts_without_failing_startup(monkeypatch: pytest.MonkeyPatch) -> None:
    games = FakeGamesCollection()
    now = datetime.now(UTC)
    gid = ObjectId()
    games.docs.append(
        {
            "_id": gid,
            "game_code": "A7K2M9",
            "rule_variant": "berkeley_any",
            "state": "active",
            "white": {"user_id": "u1", "username": "white", "role": "bot"},
            "black": {"user_id": "u2", "username": "black", "role": "bot"},
            "turn": "white",
            "move_number": 1,
            "created_at": now,
            "updated_at": now,
        }
    )
    service = GameService(games)

    async def fail_timeout_adjudication(*, game: dict, now: datetime) -> dict:  # noqa: ARG001
        raise GameConflictError(code="ARCHIVE_WRITE_MISMATCH", message="archive mismatch")

    monkeypatch.setattr(service, "_adjudicate_timeout_if_needed", fail_timeout_adjudication)

    await service._sweep_timeouts(now=now)


@pytest.mark.asyncio
async def test_completed_background_flush_archives_without_rewriting_live_document(monkeypatch: pytest.MonkeyPatch) -> None:
    games = FakeGamesCollection()
    archives = FakeGamesCollection()
    now = datetime(2026, 4, 11, tzinfo=UTC)
    gid = ObjectId()
    entry = CachedGameEntry(
        game={
            "_id": gid,
            "game_code": "F7SH99",
            "rule_variant": "berkeley_any",
            "state": "completed",
            "white": {"user_id": "u1", "username": "white", "role": "bot"},
            "black": {"user_id": "u2", "username": "black", "role": "bot"},
            "result": {"winner": "white", "reason": "checkmate"},
            "moves": [],
            "created_at": now,
            "updated_at": now,
        },
        dirty=True,
        version=1,
    )
    service = GameService(games, archives_collection=archives)
    service._cache[gid] = entry

    async def fail_live_persist(game: dict) -> None:  # noqa: ARG001
        raise AssertionError("completed background flush should not rewrite games")

    monkeypatch.setattr(service, "_persist_game_document", fail_live_persist)

    await service._flush_entry(entry, reason="completion")

    assert games.docs == []
    assert archives.docs[0]["_id"] == gid
    assert archives.docs[0]["stats_recorded_at"] is not None
    assert gid not in service._cache


@pytest.mark.asyncio
async def test_flush_loop_and_assert_active_fallbacks_cover_nonstandard_collections(monkeypatch: pytest.MonkeyPatch) -> None:
    service = GameService(FakeGamesCollection())
    loop_calls: list[str] = []

    async def one_tick(_seconds: float) -> None:
        service._shutdown = True

    monkeypatch.setattr("app.services.game_service.asyncio.sleep", one_tick)
    monkeypatch.setattr(service, "_flush_due_entries", lambda: loop_calls.append("flush_due"))
    monkeypatch.setattr(service, "_maybe_expire_waiting_games", lambda: loop_calls.append("expire"))
    monkeypatch.setattr(service, "_maybe_sweep_timeouts", lambda: loop_calls.append("timeouts"))

    async def call_recorder(name: str):
        async def _inner() -> None:
            loop_calls.append(name)

        return _inner

    monkeypatch.setattr(service, "_flush_due_entries", await call_recorder("flush_due"))
    monkeypatch.setattr(service, "_maybe_expire_waiting_games", await call_recorder("expire"))
    monkeypatch.setattr(service, "_maybe_sweep_timeouts", await call_recorder("timeouts"))
    await service._flush_loop()
    assert loop_calls == ["flush_due", "expire", "timeouts"]

    cancel_service = GameService(FakeGamesCollection())

    async def cancel_sleep(_seconds: float) -> None:
        raise asyncio.CancelledError

    monkeypatch.setattr("app.services.game_service.asyncio.sleep", cancel_sleep)
    with pytest.raises(asyncio.CancelledError):
        await cancel_service._flush_loop()

    gid = ObjectId()
    list_games = type("ListGames", (), {"docs": [{"_id": gid, "state": "active"}]})()
    list_service = GameService(list_games)
    now = datetime(2026, 4, 11, 12, tzinfo=UTC)
    await list_service._assert_active_game_still_current(game_id=gid, now=now)
    assert list_games.docs[0]["updated_at"] == now

    class PlainGames:
        async def find_one(self, query: dict):  # noqa: ARG002
            return {"_id": gid, "state": "waiting"}

    with pytest.raises(GameValidationError):
        await GameService(PlainGames())._assert_active_game_still_current(game_id=gid, now=now)


@pytest.mark.asyncio
async def test_bot_flush_with_update_only_storage_and_info_only_logger(monkeypatch):
    game = active_game_doc(white_role="bot", black_role="bot")
    update = AsyncMock(return_value=game)
    service = GameService(SimpleNamespace(find_one_and_update=update))
    entry = await service._prime_cache(game, persisted=False)
    monkeypatch.setattr(game_service_module, "logger", SimpleNamespace(info=lambda *args, **kwargs: None))
    await service.flush_all()
    assert not entry.dirty
    assert update.await_args.args[0] == {"_id": game["_id"]}
    assert update.await_args.args[1]["$set"]["engine_state"] == game["engine_state"]


@pytest.mark.asyncio
async def test_persist_game_document_and_terminal_entry_cover_fallback_collections() -> None:
    class ListFallbackGames:
        def __init__(self) -> None:
            self.docs: list[dict] = []

    games = ListFallbackGames()
    service = GameService(games)
    gid = ObjectId()
    await service._persist_game_document({"_id": gid, "state": "active", "moves": []})
    assert games.docs[0]["_id"] == gid

    entry = CachedGameEntry(
        game={"_id": gid, "state": "active", "moves": [], "white": {"role": "bot"}, "black": {"role": "bot"}},
        dirty=True,
        version=1,
    )
    persisted = await service._persist_terminal_entry(entry, expected_previous_state="active")
    assert persisted["state"] == "active"

    waiting_id = ObjectId()
    games.docs.append({"_id": waiting_id, "state": "waiting", "moves": []})
    bad_entry = CachedGameEntry(game={"_id": waiting_id, "state": "active", "moves": []}, dirty=True, version=1)
    with pytest.raises(GameValidationError):
        await service._persist_terminal_entry(bad_entry, expected_previous_state="active")


def test_matches_query_comparison_operators_cover_all_supported_ranges() -> None:
    doc = {"score": 5, "nested": {"value": 7}}

    assert GameService._matches_query(doc, {"score": {"$gt": 4, "$lt": 6, "$lte": 5}})
    assert GameService._matches_query(doc, {"nested.value": {"$gte": 7}})
    assert GameService._matches_query(doc, {"nested.value": {"$lt": 8}})
    assert not GameService._matches_query(doc, {"score": {"$gt": 5}})
    assert not GameService._matches_query(doc, {"nested.value": {"$lte": 6}})


@pytest.mark.asyncio
async def test_get_open_games_and_not_found_paths_cover_expired_and_missing_cases(monkeypatch: pytest.MonkeyPatch) -> None:
    now = datetime(2026, 4, 12, tzinfo=UTC)

    class FrozenGameService(GameService):
        @staticmethod
        def utcnow() -> datetime:
            return now

    games = FakeGamesCollection()
    games.docs.extend(
        [
            {
                "_id": ObjectId(),
                "game_code": "EXP222",
                "rule_variant": "berkeley_any",
                "creator_color": "white",
                "white": {"user_id": "u1", "username": "expired", "connected": True},
                "black": None,
                "state": "waiting",
                "created_at": now - timedelta(minutes=1),
                "updated_at": now - timedelta(minutes=1),
                "expires_at": now - timedelta(seconds=1),
            },
            {
                "_id": ObjectId(),
                "game_code": "HVR222",
                "rule_variant": "berkeley_any",
                "creator_color": "white",
                "white": {"user_id": "u2", "username": "live", "connected": True},
                "black": None,
                "state": "waiting",
                "created_at": now,
                "updated_at": now,
                "expires_at": now + timedelta(minutes=10),
            },
        ]
    )
    service = FrozenGameService(games)

    open_games = await service.get_open_games(limit=10)
    assert [item.game_code for item in open_games.games] == ["HVR222"]

    with pytest.raises(GameNotFoundError):
        await service.get_game_transcript(game_id=str(ObjectId()), user_id="u1")
    with pytest.raises(GameNotFoundError):
        await service.hydrate_document(game_id=str(ObjectId()))


@pytest.mark.asyncio
async def test_execute_move_and_ask_any_cover_timeout_and_validation_edges(monkeypatch: pytest.MonkeyPatch) -> None:
    now = datetime(2026, 4, 12, 12, tzinfo=UTC)

    def timeout_payload(winner: str = "black") -> dict:
        return {
            "winner": winner,
            "clock": {
                "white_remaining": 0.0,
                "black_remaining": 1.0,
                "active_color": None,
            },
        }

    move_games = FakeGamesCollection()
    move_game = active_game_doc(white_role="bot", black_role="bot")
    move_games.docs.append(move_game)
    move_service = GameService(move_games)
    move_service.utcnow = lambda: now  # type: ignore[method-assign]
    move_reasons: list[str] = []
    timeout_checks = iter([None, timeout_payload("black")])
    monkeypatch.setattr(
        "app.services.game_service.attempt_move",
        lambda engine, uci: {  # noqa: ARG005
            "move_done": True,
            "announcement": "REGULAR_MOVE",
            "special_announcement": None,
            "capture_square": None,
            "full_fen": "full",
            "white_fen": "white",
            "black_fen": "black",
            "turn": "black",
            "game_over": False,
        },
    )
    monkeypatch.setattr(move_service._clock, "check_timeout", lambda **kwargs: next(timeout_checks))
    monkeypatch.setattr(move_service, "_schedule_flush", lambda entry, reason: move_reasons.append(reason))  # noqa: ARG005

    move_response = await move_service.execute_move(game_id=str(move_game["_id"]), user_id="u1", uci="e2e4")
    assert move_response["game_over"] is True
    assert move_reasons == ["completion"]

    ask_games = FakeGamesCollection()
    completed = active_game_doc()
    completed["state"] = "completed"
    ask_games.docs.append(completed)
    ask_service = GameService(ask_games)
    ask_service.utcnow = lambda: now  # type: ignore[method-assign]

    with pytest.raises(GameValidationError) as inactive_exc:
        await ask_service.execute_ask_any(game_id=str(completed["_id"]), user_id="u1")
    assert inactive_exc.value.code == "GAME_NOT_ACTIVE"

    waiting_turn = active_game_doc(turn="black")
    ask_games_turn = FakeGamesCollection()
    ask_games_turn.docs.append(waiting_turn)
    turn_service = GameService(ask_games_turn)
    turn_service.utcnow = lambda: now  # type: ignore[method-assign]
    with pytest.raises(GameValidationError) as turn_exc:
        await turn_service.execute_ask_any(game_id=str(waiting_turn["_id"]), user_id="u1")
    assert turn_exc.value.code == "NOT_YOUR_TURN"

    human_games = FakeGamesCollection()
    human_game = active_game_doc()
    human_games.docs.append(human_game)
    human_service = GameService(human_games)
    human_service.utcnow = lambda: now  # type: ignore[method-assign]
    ask_timeout_checks = iter([None, timeout_payload("black")])
    monkeypatch.setattr(
        "app.services.game_service.ask_any",
        lambda engine: {  # noqa: ARG005
            "move_done": False,
            "announcement": "HAS_ANY",
            "special_announcement": None,
            "capture_square": None,
            "full_fen": "full",
            "white_fen": "white",
            "black_fen": "black",
            "turn": "black",
            "game_over": False,
            "has_any": True,
        },
    )
    monkeypatch.setattr(human_service._clock, "check_timeout", lambda **kwargs: next(ask_timeout_checks))

    ask_response = await human_service.execute_ask_any(game_id=str(human_game["_id"]), user_id="u1")
    assert ask_response["game_over"] is True
    assert human_games.docs[0]["state"] == "completed"


@pytest.mark.asyncio
async def test_small_helper_branches_cover_collection_and_cache_fallbacks() -> None:
    class ReplaceResult:
        def __init__(self, matched_count: int) -> None:
            self.matched_count = matched_count

    class ReplaceOnlyGames:
        def __init__(self, matched_count: int = 1) -> None:
            self.calls: list[tuple[dict, dict, bool]] = []
            self.matched_count = matched_count

        async def replace_one(self, query: dict, document: dict, upsert: bool = False):
            self.calls.append((query, document, upsert))
            return ReplaceResult(self.matched_count)

    class ReplaceOnlyArchives:
        def __init__(self) -> None:
            self.calls: list[tuple[dict, dict, bool]] = []

        async def replace_one(self, query: dict, document: dict, upsert: bool = False):
            self.calls.append((query, document, upsert))
            return ReplaceResult(1)

    class ListOnlyGames:
        def __init__(self, docs: list[dict]) -> None:
            self.docs = docs

    replace_games = ReplaceOnlyGames()
    replace_service = GameService(replace_games)
    gid = ObjectId()
    await replace_service._persist_game_document({"_id": gid, "state": "active", "moves": []})
    assert replace_games.calls[0][0] == {"_id": gid}
    assert replace_games.calls[0][2] is True

    entry = CachedGameEntry(game={"_id": gid, "state": "active", "moves": []}, dirty=True, version=1)
    persisted = await replace_service._persist_terminal_entry(entry, expected_previous_state="active")
    assert persisted["_id"] == gid

    with pytest.raises(GameValidationError):
        await GameService(ReplaceOnlyGames(matched_count=0))._persist_terminal_entry(
            CachedGameEntry(game={"_id": gid, "state": "active", "moves": []}, dirty=True, version=1),
            expected_previous_state="active",
        )

    archive_doc = {"_id": gid, "state": "completed"}
    replace_archives = ReplaceOnlyArchives()
    archive_service = GameService(FakeGamesCollection(), archives_collection=replace_archives)
    await archive_service._upsert_archive(archive_doc)
    assert replace_archives.calls[0][0] == {"_id": gid}
    assert replace_archives.calls[0][2] is True

    archive_list = ListOnlyGames([{"_id": gid, "state": "waiting"}])
    list_archive_service = GameService(FakeGamesCollection(), archives_collection=archive_list)
    await list_archive_service._upsert_archive({"_id": gid, "state": "completed"})
    assert archive_list.docs == [{"_id": gid, "state": "completed"}]

    waiting_id = ObjectId()
    list_games = ListOnlyGames(
        [
            {"_id": waiting_id, "state": "waiting"},
            {"_id": ObjectId(), "state": "active"},
        ]
    )
    list_service = GameService(list_games)
    await list_service._delete_waiting_game_document(game_id=waiting_id)
    await list_service._evict_cached_game(None)
    assert [doc["state"] for doc in list_games.docs] == ["active"]


@pytest.mark.asyncio
async def test_branch_helpers_cover_user_noops_finalize_and_cache_scan_paths() -> None:
    now = datetime(2026, 4, 13, tzinfo=UTC)

    noop_service = GameService(FakeGamesCollection())
    await noop_service._update_user_stats(user_id=None, stats=default_user_stats_payload())
    await noop_service._set_bot_join_cooldown(user_id="u1", now=now)

    users = FakeUsersCollection(docs=[{"_id": "user-1", "stats": default_user_stats_payload(), "bot_profile": {}}])
    invalid_id_service = GameService(FakeGamesCollection(), users_collection=users)
    await invalid_id_service._update_user_stats(user_id="not-an-object-id", stats=default_user_stats_payload())
    await invalid_id_service._set_bot_join_cooldown(user_id="not-an-object-id", now=now)
    assert users.docs[0]["stats"]["games_played"] == 0
    assert users.docs[0]["bot_profile"] == {}

    with pytest.raises(GameConflictError) as own_game_exc:
        await invalid_id_service._enforce_bot_join_rules(
            user_id="creator",
            game={"white": {"user_id": "creator", "role": "bot"}},
            now=now,
        )
    assert own_game_exc.value.code == "CANNOT_JOIN_OWN_GAME"

    finalize_games = FakeGamesCollection()
    finalize_archives = FakeGamesCollection()
    completed = {
        "_id": ObjectId(),
        "game_code": "MISSU1",
        "rule_variant": "berkeley_any",
        "white": {"user_id": "white-only", "username": "white", "role": "user"},
        "black": {"user_id": "missing-black", "username": "black", "role": "user"},
        "state": "completed",
        "result": {"winner": "white", "reason": "checkmate"},
        "moves": [],
        "created_at": now,
        "updated_at": now,
    }
    finalize_games.docs.append(completed)
    finalize_service = GameService(
        finalize_games,
        users_collection=FakeUsersCollection([{"_id": "white-only", "stats": default_user_stats_payload(), "role": "user"}]),
        archives_collection=finalize_archives,
    )
    finalized = await finalize_service._finalize_completed_game(completed)
    assert finalized["stats_recorded_at"] is not None
    assert "rating_snapshot" not in finalized
    assert finalize_archives.docs[0] == {**finalized, "move_count": 0, "turn_count": 0}
    assert finalize_games.docs == []

    list_only_games = type(
        "ListOnlyGames",
        (),
        {"docs": [{"_id": ObjectId(), "state": "active"}, {"_id": ObjectId(), "state": "waiting"}]},
    )()
    cache_scan_service = GameService(list_only_games)
    uncached = await cache_scan_service._active_games_not_in_cache()
    assert len(uncached) == 1
    assert uncached[0]["state"] == "active"
    assert await GameService(object())._active_games_not_in_cache() == []


@pytest.mark.asyncio
async def test_runtime_branches_cover_bot_completion_timeout_and_stale_list_paths(monkeypatch: pytest.MonkeyPatch) -> None:
    now = datetime(2026, 4, 14, 12, tzinfo=UTC)

    move_games = FakeGamesCollection()
    move_game = active_game_doc(white_role="bot", black_role="bot")
    move_games.docs.append(move_game)
    move_service = GameService(move_games)
    move_service.utcnow = lambda: now  # type: ignore[method-assign]
    move_reasons: list[str] = []
    monkeypatch.setattr(
        "app.services.game_service.attempt_move",
        lambda engine, uci: {  # noqa: ARG005
            "move_done": True,
            "announcement": "CHECKMATE",
            "special_announcement": "CHECKMATE_WHITE_WINS",
            "capture_square": None,
            "full_fen": "full",
            "white_fen": "white",
            "black_fen": "black",
            "turn": None,
            "game_over": True,
        },
    )
    monkeypatch.setattr(move_service, "_schedule_flush", lambda entry, reason: move_reasons.append(reason))  # noqa: ARG005
    move_response = await move_service.execute_move(game_id=str(move_game["_id"]), user_id="u1", uci="e2e4")
    assert move_response["game_over"] is True
    assert move_reasons == ["completion"]

    ask_games = FakeGamesCollection()
    ask_game = active_game_doc(white_role="bot", black_role="bot")
    ask_games.docs.append(ask_game)
    ask_service = GameService(ask_games)
    ask_service.utcnow = lambda: now  # type: ignore[method-assign]
    timeout_reasons: list[str] = []
    monkeypatch.setattr(
        ask_service._clock,
        "check_timeout",
        lambda **kwargs: {  # noqa: ARG005
            "winner": "black",
            "clock": {"white_remaining": 0.0, "black_remaining": 1.0, "active_color": None},
        },
    )
    monkeypatch.setattr(ask_service, "_schedule_flush", lambda entry, reason: timeout_reasons.append(reason))  # noqa: ARG005
    with pytest.raises(GameValidationError) as timeout_exc:
        await ask_service.execute_ask_any(game_id=str(ask_game["_id"]), user_id="u1")
    assert timeout_exc.value.code == "GAME_NOT_ACTIVE"
    assert timeout_reasons == ["timeout"]

    bot_ask_games = FakeGamesCollection()
    bot_ask_game = active_game_doc(white_role="bot", black_role="bot")
    bot_ask_games.docs.append(bot_ask_game)
    bot_ask_service = GameService(bot_ask_games)
    bot_ask_service.utcnow = lambda: now  # type: ignore[method-assign]
    completion_reasons: list[str] = []
    monkeypatch.setattr(
        "app.services.game_service.ask_any",
        lambda engine: {  # noqa: ARG005
            "move_done": False,
            "announcement": "HAS_ANY",
            "special_announcement": None,
            "capture_square": None,
            "full_fen": "full",
            "white_fen": "white",
            "black_fen": "black",
            "turn": "black",
            "game_over": True,
            "has_any": True,
        },
    )
    timeout_checks = iter([None, None])
    monkeypatch.setattr(bot_ask_service._clock, "check_timeout", lambda **kwargs: next(timeout_checks))
    monkeypatch.setattr(
        bot_ask_service, "_schedule_flush", lambda entry, reason: completion_reasons.append(reason)
    )  # noqa: ARG005
    ask_response = await bot_ask_service.execute_ask_any(game_id=str(bot_ask_game["_id"]), user_id="u1")
    assert ask_response["game_over"] is True
    assert completion_reasons == ["completion"]

    stale_list_games = type("ListGames", (), {"docs": [{"_id": ObjectId(), "state": "waiting"}]})()
    with pytest.raises(GameValidationError):
        await GameService(stale_list_games)._assert_active_game_still_current(game_id=ObjectId(), now=now)


@pytest.mark.asyncio
async def test_misc_branch_helpers_cover_timeout_passthrough_and_replay_edge_cases(monkeypatch: pytest.MonkeyPatch) -> None:
    now = datetime(2026, 4, 15, tzinfo=UTC)
    game = {"_id": ObjectId(), "state": "active", "turn": "white"}
    service = GameService(FakeGamesCollection())
    monkeypatch.setattr(service._clock, "check_timeout", lambda **kwargs: None)
    assert await service._adjudicate_timeout_if_needed(game=game, now=now) is game

    replay = GameService._build_replay_fens(
        [
            {"question_type": "COMMON", "move_done": True, "uci": "not-uci"},
            {"question_type": "ASK_ANY", "move_done": False, "uci": None},
        ]
    )
    assert len(replay) == 2

    assert not GameService._matches_query({"white": None}, {"white.user_id": "u1"})


@pytest.mark.asyncio
async def test_event_queue_publish_and_close_helpers_cover_edge_paths() -> None:
    service = GameService(FakeGamesCollection())
    gid = ObjectId()

    queue: asyncio.Queue[dict] = asyncio.Queue(maxsize=1)
    GameService._queue_game_event(queue, {"type": "old"})
    GameService._queue_game_event(queue, {"type": "new"})
    assert queue.get_nowait() == {"type": "new"}

    class AlwaysFullQueue:
        def put_nowait(self, event: dict) -> None:  # noqa: ARG002
            raise asyncio.QueueFull

        def get_nowait(self) -> dict:
            raise asyncio.QueueEmpty

    GameService._queue_game_event(AlwaysFullQueue(), {"type": "dropped"})

    payload = GameService._game_event_payload(
        {"_id": gid, "game_code": "ABC123", "state": "active", "updated_at": "later"},
        event_type="custom",
    )
    assert payload["updated_at"] == "later"

    await service._publish_game_event({"_id": "not-an-object-id"})
    subscriber: asyncio.Queue[dict] = asyncio.Queue()
    service._event_subscribers[gid] = {subscriber: "white"}
    await service._publish_game_event({"_id": gid, "game_code": "ABC123", "state": "active"}, event_type="changed")
    assert (await subscriber.get())["type"] == "changed"

    await service.unsubscribe_game_events(SimpleNamespace(game_id=ObjectId(), queue=subscriber))
    service._event_subscribers[gid] = {subscriber: "white"}
    await service._close_event_subscribers()
    assert (await subscriber.get())["type"] == "shutdown"
    assert service._event_subscribers == {}


@pytest.mark.asyncio
async def test_expiry_and_timeout_sweeps_cover_cache_and_collection_fallbacks(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    now = datetime(2026, 5, 9, 12, tzinfo=UTC)

    class ListOnlyGames:
        def __init__(self, docs: list[dict]) -> None:
            self.docs = docs

    waiting_id = ObjectId()
    waiting_doc = {"_id": waiting_id, "state": "waiting", "expires_at": now - timedelta(seconds=1)}
    waiting_games = ListOnlyGames([waiting_doc])
    waiting_service = GameService(waiting_games)
    waiting_service._cache[waiting_id] = CachedGameEntry(game=dict(waiting_doc), dirty=False, version=0)

    await waiting_service._expire_waiting_games(now=now)

    assert waiting_games.docs == []
    assert waiting_id not in waiting_service._cache

    class DuplicateFindGames:
        def __init__(self, doc: dict) -> None:
            self.doc = doc
            self.delete_calls = 0

        def find(self, query: dict):  # noqa: ARG002
            return FakeCursor([self.doc])

        async def delete_one(self, query: dict):  # noqa: ARG002
            self.delete_calls += 1
            return FakeDeleteResult(1)

    duplicate_id = ObjectId()
    duplicate_doc = {"_id": duplicate_id, "state": "waiting", "expires_at": now - timedelta(seconds=1)}
    duplicate_games = DuplicateFindGames(duplicate_doc)
    duplicate_service = GameService(duplicate_games)
    duplicate_service._cache[duplicate_id] = CachedGameEntry(game=dict(duplicate_doc), dirty=False, version=0)

    await duplicate_service._expire_waiting_games(now=now)

    assert duplicate_games.delete_calls == 1

    class DeleteZeroGames:
        def __init__(self, docs: list[dict] | None = None) -> None:
            self.docs = docs or []

        def find(self, query: dict):  # noqa: ARG002
            return FakeCursor(list(self.docs))

        async def delete_one(self, query: dict):  # noqa: ARG002
            return FakeDeleteResult(0)

    pre_start_id = ObjectId()
    old_active = {
        "_id": pre_start_id,
        "state": "active",
        "move_number": 1,
        "updated_at": now - PRE_START_ACTIVE_GAME_TTL - timedelta(seconds=1),
        "time_control": {"active_color": None},
        "moves": [],
    }
    pre_start_service = GameService(DeleteZeroGames())
    pre_start_service._cache[ObjectId()] = CachedGameEntry(
        game={**old_active, "_id": ObjectId(), "updated_at": now},
        dirty=False,
        version=0,
    )
    pre_start_service._cache["bad-id"] = CachedGameEntry(game={**old_active, "_id": "bad-id"}, dirty=False, version=0)
    pre_start_service._cache[pre_start_id] = CachedGameEntry(game=dict(old_active), dirty=False, version=0)

    await pre_start_service._expire_pre_start_active_games(now=now)

    assert pre_start_id in pre_start_service._cache

    list_pre_start_id = ObjectId()
    list_pre_start_games = ListOnlyGames(
        [
            {**old_active, "_id": "bad-id"},
            {**old_active, "_id": list_pre_start_id},
        ]
    )
    await GameService(list_pre_start_games)._expire_pre_start_active_games(now=now)
    assert list_pre_start_games.docs == [{**old_active, "_id": "bad-id"}]

    find_pre_start_id = ObjectId()
    find_pre_start_games = DeleteZeroGames([{**old_active, "_id": find_pre_start_id}])
    await GameService(find_pre_start_games)._expire_pre_start_active_games(now=now)
    assert find_pre_start_games.docs

    timeout_service = GameService(object())
    timeout_service._cache[ObjectId()] = CachedGameEntry(game={"_id": ObjectId(), "state": "waiting"}, dirty=False, version=0)
    timeout_service._cache[ObjectId()] = CachedGameEntry(
        game={"_id": ObjectId(), "state": "active", "time_control": {"active_color": "white"}},
        dirty=False,
        version=0,
    )
    monkeypatch.setattr(timeout_service._clock, "check_timeout", lambda **kwargs: None)
    await timeout_service._sweep_timeouts(now=now)


@pytest.mark.asyncio
async def test_collection_fallback_and_small_game_helpers_cover_remaining_branches() -> None:
    now = datetime(2026, 5, 9, 12, tzinfo=UTC)
    service = GameService(FakeGamesCollection())
    oid = ObjectId()

    class ListOnlyCollection:
        def __init__(self, docs: list[dict]) -> None:
            self.docs = docs

    archives = ListOnlyCollection([{"_id": oid, "game_code": "ABC123", "state": "completed"}])
    games = ListOnlyCollection([{"_id": oid, "state": "completed"}])
    list_service = GameService(games, archives_collection=archives)

    assert await GameService(FakeGamesCollection(), archives_collection=None)._find_archived_game_by_id(oid) is None
    assert await GameService(FakeGamesCollection(), archives_collection=None)._find_archived_game_by_code("ABC123") is None
    assert await list_service._find_archived_game_by_id(oid) == archives.docs[0]
    assert await list_service._find_archived_game_by_code("ABC123") == archives.docs[0]
    assert await list_service._find_live_game_by_id(oid) == games.docs[0]
    assert await list_service._find_archived_game_by_id(ObjectId()) is None
    assert await list_service._find_archived_game_by_code("MISS00") is None
    assert await list_service._find_live_game_by_id(ObjectId()) is None
    assert await list_service._get_archived_game_document(game_id="ABC123") == archives.docs[0]

    with pytest.raises(GameNotFoundError):
        empty_archive_service = GameService(FakeGamesCollection(), archives_collection=ListOnlyCollection([]))
        await empty_archive_service._get_live_or_archived_game_document(game_id="   ")

    assert await service._count_documents(None, {}) == 0
    assert await service._estimated_document_count(None) == 0
    assert await service._estimated_document_count(ListOnlyCollection([{}, {}])) == 2

    class CursorOnlyCollection:
        def find(self, query: dict):  # noqa: ARG002
            return FakeCursor([{"state": "active"}, {"state": "waiting"}])

    assert await service._count_documents(CursorOnlyCollection(), {"state": "active"}) == 2
    assert await service._estimated_document_count(CursorOnlyCollection()) == 2

    assert GameService._metadata_created_at({"created_at": "bad"}) == datetime.min.replace(tzinfo=UTC)
    assert GameService._scoresheet_entry_to_history_move(entry={"question": {}, "answer": {}}, color="white") is None
    assert (
        GameService._merge_public_history_metadata(
            detailed_moves=[{"move_done": True, "uci": "e2e4", "announcement": "REGULAR_MOVE", "question_type": "COMMON"}],
            public_moves=[{"move_done": True, "uci": "d2d4", "announcement": "REGULAR_MOVE", "question_type": "COMMON"}],
        )[0].get("timestamp")
        is None
    )
    assert (
        GameService._review_history_moves(
            {
                "state": "completed",
                "rule_variant": "wild16",
                "moves": [{"question_type": "COMMON", "move_done": True, "uci": "not-uci"}],
            }
        )[0]["uci"]
        == "not-uci"
    )
    assert GameService._clock_active_color_for_game({"state": "active", "move_number": "bad", "turn": "white"}) is None
    assert GameService._is_pre_start_active_game_expired(game={"state": "waiting"}, now=now) is False
    assert (
        GameService._is_pre_start_active_game_expired(
            game={"state": "active", "updated_at": now, "time_control": {"active_color": None}},
            now=now,
        )
        is False
    )
    assert (
        GameService._is_pre_start_active_game_expired(
            game={
                "state": "active",
                "updated_at": now - PRE_START_ACTIVE_GAME_TTL - timedelta(seconds=1),
                "time_control": {"active_color": "white"},
            },
            now=now,
        )
        is False
    )
    assert GameService._has_completed_move({"moves": [{"move_done": True}]}) is True
    assert GameService._has_completed_move({"move_number": "bad"}) is False
    assert GameService._matches_pre_start_delete_query(doc={"_id": ObjectId()}, query={"_id": oid}) is False
    assert (
        GameService._matches_pre_start_delete_query(
            doc={"_id": oid, "state": "active", "move_number": "bad"},
            query={"_id": oid, "updated_at": {"$lte": now}},
        )
        is False
    )
    assert (
        GameService._matches_pre_start_delete_query(
            doc={"_id": oid, "state": "active", "move_number": 1, "updated_at": now, "time_control": {"active_color": None}},
            query={"_id": oid, "updated_at": {"$lte": now}},
        )
        is True
    )
    assert GameService._normalized_result(result=None, moves=[{"special_announcement": None}]) is None
    assert GameService._normalized_result(result={}, moves=[{"special_announcement": "UNKNOWN"}]) == {}

    class EngineWithoutPawnFactory:
        must_use_pawns = True

    GameService._repair_forced_pawn_capture_state(
        game={"state": "active", "moves": [{"question_type": "ASK_ANY", "announcement": "HAS_ANY", "move_done": False}]},
        engine=EngineWithoutPawnFactory(),
    )

    state_service = GameService(
        FakeGamesCollection(),
        archives_collection=ListOnlyCollection([{"_id": oid, "state": "active"}]),
    )
    with pytest.raises(GameNotFoundError):
        await state_service._get_game_for_state(game_id=str(oid))


@pytest.mark.asyncio
async def test_additional_game_service_branch_edges(monkeypatch: pytest.MonkeyPatch) -> None:
    now = datetime(2026, 5, 10, 12, tzinfo=UTC)
    service = GameService(FakeGamesCollection())

    service._flush_loop_task = SimpleNamespace(done=lambda: False)
    monkeypatch.setattr(service, "_maybe_expire_waiting_games", AsyncMock())
    monkeypatch.setattr(service, "_maybe_expire_pre_start_active_games", AsyncMock())
    monkeypatch.setattr(service, "_maybe_sweep_timeouts", AsyncMock())
    await service.start()
    assert service._flush_loop_task is not None

    waiting_id = ObjectId()
    service._cache[waiting_id] = CachedGameEntry(
        game={"_id": waiting_id, "state": "waiting", "expires_at": now + timedelta(minutes=1)},
        dirty=False,
        version=0,
    )
    await service._expire_waiting_games(now=now)
    assert waiting_id in service._cache

    class WaitingFindEdges:
        def find(self, query: dict):  # noqa: ARG002
            return FakeCursor(
                [
                    {"_id": "bad-id", "state": "waiting", "expires_at": now - timedelta(seconds=1)},
                    {"_id": ObjectId(), "state": "waiting", "expires_at": now + timedelta(minutes=1)},
                ]
            )

        async def delete_one(self, query: dict):  # noqa: ARG002
            return FakeDeleteResult(1)

    await GameService(WaitingFindEdges())._expire_waiting_games(now=now)
    await GameService(SimpleNamespace(docs=()))._expire_waiting_games(now=now)

    interval_service = GameService(FakeGamesCollection())
    interval_service._last_pre_start_active_game_sweep_at = interval_service.utcnow()
    await interval_service._maybe_expire_pre_start_active_games()

    old_active = {
        "_id": ObjectId(),
        "state": "active",
        "move_number": 1,
        "updated_at": now - PRE_START_ACTIVE_GAME_TTL - timedelta(seconds=1),
        "time_control": {"active_color": None},
        "moves": [],
    }

    class PreStartFindEdges:
        def find(self, query: dict):  # noqa: ARG002
            return FakeCursor([{**old_active, "updated_at": now}, old_active])

        async def delete_one(self, query: dict):  # noqa: ARG002
            return FakeDeleteResult(0)

    await GameService(PreStartFindEdges())._expire_pre_start_active_games(now=now)
    await GameService(SimpleNamespace(docs=()))._expire_pre_start_active_games(now=now)

    flush_service = GameService(FakeGamesCollection())
    flush_entry = CachedGameEntry(game={"_id": ObjectId(), "state": "active"}, dirty=False, version=0)
    flush_service._cache[flush_entry.game["_id"]] = flush_entry
    await flush_service._flush_due_entries()

    sweep_service = GameService(FakeGamesCollection())
    monkeypatch.setattr(
        sweep_service,
        "_active_games_not_in_cache",
        AsyncMock(return_value=[{"_id": ObjectId(), "state": "active"}]),
    )
    monkeypatch.setattr(
        sweep_service,
        "_adjudicate_timeout_if_needed",
        AsyncMock(return_value={"_id": ObjectId(), "state": "active"}),
    )
    await sweep_service._sweep_timeouts(now=now)

    queue_one: asyncio.Queue[dict] = asyncio.Queue()
    queue_two: asyncio.Queue[dict] = asyncio.Queue()
    event_service = GameService(FakeGamesCollection())
    event_id = ObjectId()
    event_service._event_subscribers[event_id] = {queue_one: "white", queue_two: "black"}
    await event_service.unsubscribe_game_events(SimpleNamespace(game_id=event_id, queue=queue_one))
    assert event_service._event_subscribers[event_id] == {queue_two: "black"}

    class DocsOnly:
        def __init__(self, docs: list[dict] | tuple = ()) -> None:
            self.docs = docs

    persist_id = ObjectId()
    persist_docs = DocsOnly([{"_id": ObjectId(), "state": "active"}])
    await GameService(persist_docs)._persist_game_document({"_id": persist_id, "state": "active"})
    assert persist_docs.docs[-1]["_id"] == persist_id

    flush_race_service = GameService(FakeGamesCollection(), archives_collection=FakeGamesCollection())
    flush_race_entry = CachedGameEntry(
        game={
            "_id": ObjectId(),
            "game_code": "RACE01",
            "rule_variant": "berkeley_any",
            "state": "completed",
            "white": {"user_id": "u1", "username": "white", "role": "bot"},
            "black": {"user_id": "u2", "username": "black", "role": "bot"},
            "result": {"winner": "white", "reason": "checkmate"},
            "moves": [],
            "created_at": now,
            "updated_at": now,
        },
        dirty=True,
        version=1,
    )

    async def finalize_none(_game: dict) -> None:
        flush_race_entry.version += 1
        return None

    monkeypatch.setattr(flush_race_service, "_finalize_completed_game", finalize_none)
    await flush_race_service._flush_entry(flush_race_entry, reason="race")
    assert flush_race_entry.dirty is True
    assert flush_race_entry.game["state"] == "completed"

    with pytest.raises(GameValidationError):
        await GameService(SimpleNamespace(docs=()))._persist_terminal_entry(
            CachedGameEntry(game={"_id": ObjectId(), "state": "active"}, dirty=True, version=1),
            expected_previous_state="active",
        )
    with pytest.raises(GameValidationError):
        await GameService(DocsOnly([]))._persist_terminal_entry(
            CachedGameEntry(game={"_id": ObjectId(), "state": "active"}, dirty=True, version=1),
            expected_previous_state="active",
        )

    terminal_race_id = ObjectId()
    terminal_race_docs = DocsOnly([{"_id": terminal_race_id, "state": "active", "moves": []}])
    terminal_race_service = GameService(terminal_race_docs)
    terminal_race_entry = CachedGameEntry(
        game={
            "_id": terminal_race_id,
            "state": "completed",
            "moves": [],
            "white": {"role": "bot"},
            "black": {"role": "bot"},
        },
        dirty=True,
        version=1,
    )

    async def finalize_with_version_race(game: dict) -> dict:
        terminal_race_entry.version += 1
        return game

    monkeypatch.setattr(terminal_race_service, "_finalize_completed_game", finalize_with_version_race)
    terminal_race_persisted = await terminal_race_service._persist_terminal_entry(
        terminal_race_entry,
        expected_previous_state="active",
    )
    assert terminal_race_persisted["state"] == "completed"
    assert terminal_race_entry.dirty is True

    class FindOneOnly:
        async def find_one(self, query: dict):  # noqa: ARG002
            return {"_id": ObjectId(), "state": "active"}

    await GameService(FindOneOnly())._assert_active_game_still_current(game_id=ObjectId(), now=now)

    with monkeypatch.context() as scoresheet_patch:
        scoresheet_patch.setattr(
            GameService,
            "_stored_scoresheets",
            classmethod(
                lambda cls, game: {
                    "white": {"moves_own": [["bad-entry"]]},
                    "black": {"moves_own": []},
                }
            ),
        )
        assert GameService._scoresheet_history_moves({"moves": []}) == []

    await GameService(FakeGamesCollection(), archives_collection=None)._upsert_archive({"_id": ObjectId()})
    await GameService(FakeGamesCollection(), archives_collection=SimpleNamespace(docs=()))._upsert_archive({"_id": ObjectId()})
    archive_id = ObjectId()
    archive_docs = DocsOnly([{"_id": ObjectId()}, {"_id": archive_id, "state": "old"}])
    await GameService(FakeGamesCollection(), archives_collection=archive_docs)._upsert_archive(
        {"_id": archive_id, "state": "new"}
    )
    assert archive_docs.docs[1]["state"] == "new"

    assert (
        await GameService(FakeGamesCollection(), archives_collection=SimpleNamespace(docs=()))._find_archived_game_by_id(
            ObjectId()
        )
        is None
    )
    assert (
        await GameService(FakeGamesCollection(), archives_collection=SimpleNamespace(docs=()))._find_archived_game_by_code(
            "ABC123"
        )
        is None
    )
    assert await GameService(SimpleNamespace(docs=()))._find_live_game_by_id(ObjectId()) is None

    delete_docs = DocsOnly(({"_id": ObjectId()},))
    await GameService(delete_docs)._delete_completed_live_game_document(game_id=ObjectId())
    empty_delete_docs = DocsOnly([])
    await GameService(empty_delete_docs)._delete_completed_live_game_document(game_id=ObjectId())
    nonmatch_delete_docs = DocsOnly([{"_id": ObjectId()}])
    await GameService(nonmatch_delete_docs)._delete_completed_live_game_document(game_id=ObjectId())

    claim_id = ObjectId()
    claim_service = GameService(
        DocsOnly(
            [
                {"_id": ObjectId(), "state": "completed"},
                {"_id": claim_id, "state": "completed", "stats_recorded_at": now},
                {
                    "_id": claim_id,
                    "state": "completed",
                    "stats_recorded_at": None,
                    "stats_recording_started_at": now - timedelta(days=1),
                },
            ]
        )
    )
    assert claim_service._stats_recording_is_claimable({"stats_recorded_at": now}, now=now) is False
    assert await claim_service._claim_completed_game_stats_recording(game_id=claim_id, now=now) is None
    fresh_claim_id = ObjectId()
    fresh_claim_service = GameService(
        DocsOnly(
            [
                {
                    "_id": fresh_claim_id,
                    "state": "completed",
                    "stats_recorded_at": None,
                    "stats_recording_started_at": now - timedelta(days=1),
                }
            ]
        )
    )
    assert await fresh_claim_service._claim_completed_game_stats_recording(game_id=fresh_claim_id, now=now) is not None
    assert (
        await GameService(SimpleNamespace(docs=()))._claim_completed_game_stats_recording(game_id=ObjectId(), now=now) is None
    )
    assert await GameService(DocsOnly([]))._claim_completed_game_stats_recording(game_id=ObjectId(), now=now) is None

    assert not GameService._matches_query({"updated_at": now}, {"updated_at": {"$lt": now}})
    with pytest.raises(GameNotFoundError):
        await GameService(FakeGamesCollection(), archives_collection=None)._resolve_archived_game_object_id("ABC123")

    public_service = GameService(FakeGamesCollection(), users_collection=FakeUsersCollection([]))
    public_player = await public_service._public_player(
        {"user_id": str(ObjectId()), "username": "missing", "connected": True},
        user_doc_cache={},
    )
    assert public_player["username"] == "missing"
    public_player_without_id = await public_service._public_player({"username": "embedded", "connected": False})
    assert public_player_without_id["username"] == "embedded"

    class EmptyRepairEngine:
        must_use_pawns = True

        def __init__(self) -> None:
            self.prepared = False

        def _prepare_players_board(self) -> None:
            self.prepared = True

        def _generate_possible_pawn_captures(self) -> list:
            return []

    repair_engine = EmptyRepairEngine()
    GameService._repair_forced_pawn_capture_state(
        game={"state": "active", "moves": [{"question_type": "ASK_ANY", "announcement": "HAS_ANY", "move_done": False}]},
        engine=repair_engine,
    )
    assert repair_engine.prepared is True

    await GameService(SimpleNamespace(docs=()))._delete_waiting_game_document(game_id=ObjectId())
    await GameService(DocsOnly([]))._delete_waiting_game_document(game_id=ObjectId())
    await GameService(DocsOnly([{"_id": ObjectId(), "state": "active"}]))._delete_waiting_game_document(game_id=ObjectId())
    assert (
        await GameService(SimpleNamespace(docs=()))._delete_pre_start_active_game_document(
            game_id=ObjectId(),
            cutoff=now,
        )
        is False
    )
    assert (
        await GameService(DocsOnly([]))._delete_pre_start_active_game_document(
            game_id=ObjectId(),
            cutoff=now,
        )
        is False
    )
    pre_start_query_id = ObjectId()
    assert not GameService._matches_pre_start_delete_query(
        doc={"_id": pre_start_query_id, "state": "active", "move_number": 2},
        query={"_id": pre_start_query_id, "updated_at": {"$lte": now}},
    )

    waiting_games = FakeGamesCollection()
    waiting_games.docs.append(
        {
            "_id": "bad-id",
            "state": "waiting",
            "white": {"user_id": "bot"},
            "expires_at": now - timedelta(seconds=1),
        }
    )
    waiting_service = GameService(waiting_games)
    waiting_service.utcnow = lambda: now  # type: ignore[method-assign]
    assert await waiting_service._find_waiting_game_for_creator(user_id="bot") is None

    cooldown_user_id = str(ObjectId())
    cooldown_users = FakeUsersCollection([{"_id": cooldown_user_id, "bot_profile": {}}])
    await GameService(FakeGamesCollection(), users_collection=cooldown_users)._set_bot_join_cooldown(
        user_id=cooldown_user_id,
        now=now,
    )
    assert cooldown_users.docs[0]["bot_profile"]["last_bot_game_joined_at"] == now

    with pytest.raises(GameConflictError):
        await GameService(FakeGamesCollection())._enforce_bot_join_rules(
            user_id="bot",
            game={"creator_color": "white", "white": None},
            now=now,
        )

    join_games = FakeGamesCollection()
    join_games.docs.append(
        {
            "_id": "bad-id",
            "game_code": "BADID1",
            "state": "waiting",
            "expires_at": now - timedelta(seconds=1),
        }
    )
    join_service = GameService(join_games)
    join_service.utcnow = lambda: now  # type: ignore[method-assign]
    with pytest.raises(GameNotFoundError):
        await join_service.join_game(user_id="u2", username="joiner", game_code="BADID1")

    missing_creator_games = FakeGamesCollection()
    missing_creator_games.docs.append({"_id": ObjectId(), "game_code": "MISSCR", "state": "waiting", "creator_color": "white"})
    with pytest.raises(GameConflictError):
        await GameService(missing_creator_games).join_game(user_id="u2", username="joiner", game_code="MISSCR")

    open_games = FakeGamesCollection()
    open_games.docs.append(
        {"_id": ObjectId(), "game_code": "MISSCR", "state": "waiting", "creator_color": "white", "created_at": now}
    )
    assert (await GameService(open_games).get_open_games()).games == []

    assert await GameService(FakeGamesCollection(), archives_collection=None).get_my_archived_games(user_id="u1") == []

    duplicate_id = ObjectId()
    duplicate_games = FakeGamesCollection()
    duplicate_games.docs.extend(
        [
            {
                "_id": duplicate_id,
                "game_code": "DUP222",
                "rule_variant": "berkeley_any",
                "state": "active",
                "white": {"user_id": "u1", "username": "one"},
                "black": {"user_id": "u2", "username": "two"},
                "turn": "white",
                "move_number": 1,
                "created_at": now,
                "updated_at": now,
            },
            {
                "_id": duplicate_id,
                "game_code": "DUP222",
                "rule_variant": "berkeley_any",
                "state": "active",
                "white": {"user_id": "u1", "username": "one"},
                "black": {"user_id": "u2", "username": "two"},
                "turn": "white",
                "move_number": 1,
                "created_at": now - timedelta(days=1),
                "updated_at": now - timedelta(days=1),
            },
        ]
    )
    mine = await GameService(duplicate_games)._get_my_games_from_sources(user_id="u1", sources=[duplicate_games])
    assert len(mine) == 1

    waiting_state_id = ObjectId()
    waiting_state_games = FakeGamesCollection()
    waiting_state_games.docs.append(
        {
            "_id": waiting_state_id,
            "game_code": "WAIT01",
            "rule_variant": "berkeley_any",
            "white": {"user_id": "u1", "username": "white", "connected": True},
            "black": None,
            "state": "waiting",
            "turn": None,
            "move_number": 1,
            "moves": [],
            "created_at": now,
            "updated_at": now,
        }
    )
    waiting_state = await GameService(waiting_state_games).get_game_state(
        game_id=str(waiting_state_id),
        user_id="u1",
    )
    assert waiting_state.state == "waiting"
