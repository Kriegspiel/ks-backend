from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from copy import deepcopy
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
import random
from types import SimpleNamespace
from typing import Any, Literal
from weakref import WeakValueDictionary

from fastapi import HTTPException
from bson import ObjectId
import chess
from pymongo import ReturnDocument
from pymongo.read_concern import ReadConcern
from pymongo.write_concern import WriteConcern
import structlog

from app.models.bot import supported_rule_variants_for_bot
from app.models.game import (
    AgentActiveGameMetadataResponse,
    ClockState,
    CreateGameRequest,
    CreateGameResponse,
    GameDocument,
    LobbyStatsResponse,
    GameState,
    GameMetadataResponse,
    GameReviewResponse,
    GameStateResponse,
    GameTranscriptResponse,
    JoinGameResponse,
    OpenGameItem,
    OpenGamesResponse,
    RecentGameItem,
    RecentGamesResponse,
)
from app.services.archive_turn_counts import archive_count_fields
from app.services.bot_service import BotService
from app.services.clock_service import ClockService, Receipts
from app.models.spectators import Controls, Decision, Listing, Notice, Position, Preference, Watch
from app.services.spectators import Audience, WAIT_SECONDS, change_policy, effective, listing
from app.services.code_generator import generate_game_code
from app.services.game_usage_stats import (
    LlmUsageReport,
    apply_llm_usage_to_game_stats,
    store_llm_usage_in_game_stats,
)
from app.services.engine_adapter import (
    ask_any,
    attempt_move,
    compact_stored_scoresheets,
    create_new_game,
    deserialize_game_state,
    deserialize_scoresheet,
    extract_stored_scoresheets,
    full_fen,
    visible_fen,
    public_material_summary,
    public_reserve_summary,
    serialize_game_state,
)
from app.llm_bot_policy import (
    LlmBotTier,
    bot_required_tier_for_document,
    is_llm_bot_document,
    llm_bot_ply_limit_for_tier,
    normalize_llm_bot_tier,
    tier_allows_bot,
)
from app.services.mongo_document_compare import mongo_documents_equal
from app.services.state_projection import (
    allowed_moves_for_player,
    build_viewer_referee_log_from_turns,
    build_viewer_scoresheet,
    compute_possible_actions,
    normalize_wild16_scoresheets,
    project_player_fen,
    public_check_directions,
    reconstruct_scoresheets_from_moves,
    serialize_engine_scoresheets,
    spectator_calls,
)
from app.models.user import UserModel, normalize_user_stats_payload

PlayerColor = Literal["white", "black"]
logger = structlog.get_logger("app.game")
ELO_K_FACTOR = 32
WAITING_GAME_TTL = timedelta(minutes=10)
PRE_START_ACTIVE_GAME_TTL = timedelta(hours=1)
BOT_GAME_FLUSH_PLIES = 20
BOT_VS_BOT_LLM_TURN_LIMIT_MIN = 128
BOT_VS_BOT_LLM_TURN_LIMIT_MAX = 256
BOT_GAME_IDLE_FLUSH = timedelta(seconds=30)
FLUSH_LOOP_INTERVAL_SECONDS = 1.0
TIMEOUT_SWEEP_INTERVAL = timedelta(minutes=25)
WAITING_GAME_SWEEP_INTERVAL = timedelta(seconds=5)
STATS_RECORDING_STALE_AFTER = timedelta(minutes=5)
NONSENSE_HISTORY_ANNOUNCEMENTS = frozenset({"IMPOSSIBLE_TO_ASK", "INVALID_UCI", "NONSENSE"})
OPTIONAL_MOVE_ANNOUNCEMENTS = (
    "special_announcement",
    "capture_square",
    "captured_piece_announcement",
    "dropped_piece_announcement",
    "with_can_i",
    "can_i_notice",
    "en_passant_announced",
    "promotion_announced",
    "next_turn_pawn_tries",
    "next_turn_has_pawn_capture",
    "next_turn_pawn_try_squares",
)
GAME_METADATA_PROJECTION = {
    "_id": 1,
    "game_code": 1,
    "rule_variant": 1,
    "state": 1,
    "opponent_type": 1,
    "white": 1,
    "black": 1,
    "turn": 1,
    "move_number": 1,
    "llm_bot_tier": 1,
    "llm_bot_ply_limit": 1,
    "llm_bot_ply_limits": 1,
    "llm_bot_turn_limit": 1,
    "llm_bot_turn_limits": 1,
    "llm_bot_user_id": 1,
    "created_at": 1,
    "updated_at": 1,
    "public_updated_at": 1,
    "result": 1,
    "rating_snapshot": 1,
}


def _log_debug(event: str, **kwargs: Any) -> None:
    debug = getattr(logger, "debug", None)
    if callable(debug):
        debug(event, **kwargs)


class GameServiceError(Exception):
    def __init__(self, *, code: str, message: str):
        self.code = code
        super().__init__(message)


class GameNotFoundError(GameServiceError):
    def __init__(self, message: str = "Game not found"):
        super().__init__(code="GAME_NOT_FOUND", message=message)


class GameConflictError(GameServiceError):

    def __init__(self, *, code: str, message: str, details: dict[str, Any] | None = None):
        super().__init__(code=code, message=message)
        self.details = details


class GameForbiddenError(GameServiceError):
    pass


class GameValidationError(GameServiceError):
    pass


@dataclass(frozen=True)
class PlayerAction:
    user_id: str
    action_id: str | None
    command: str

    @property
    def key(self) -> str:
        return f"{self.user_id}:{self.action_id}"

    def replay(self, game: dict[str, Any]) -> dict[str, Any] | None:
        record = game.get("action_receipts", {}).get(self.key) if self.action_id is not None else None
        if record is None:
            return None
        if record["command"] != self.command:
            raise GameConflictError(code="ACTION_ID_REUSED", message="This action ID belongs to a different request")
        reply = record["reply"]
        if "error" in reply:
            raise GameValidationError(**reply["error"])
        return reply

    def record(self, game: dict[str, Any], reply: dict[str, Any]) -> None:
        if self.action_id is not None:
            game["action_receipts"] = {**game.get("action_receipts", {}), self.key: {"command": self.command, "reply": reply}}


@dataclass
class CachedGameEntry:
    game: dict[str, Any]
    lock: asyncio.Lock = field(default_factory=asyncio.Lock)
    dirty: bool = False
    version: int = 0
    last_activity_at: datetime = field(default_factory=lambda: datetime.now(UTC))
    last_persisted_ply: int = 0
    nonpublic_ply_count: int = 0
    flush_task: asyncio.Task[None] | None = None
    state_projection_cache: dict[PlayerColor, GameStateResponse] = field(default_factory=dict)
    discarded: bool = False
    audience: Audience = field(default_factory=Audience)
    unconfirmed_private_save: tuple[PlayerColor, ObjectId] | None = None


@dataclass(frozen=True)
class GameEventSubscription:
    game_id: ObjectId
    queue: asyncio.Queue[dict[str, Any]]


class GameService:
    def __init__(
        self,
        games_collection: Any,
        archives_collection: Any | None = None,
        users_collection: Any | None = None,
        *,
        site_origin: str = "https://kriegspiel.org",
        rng: Any | None = None,
        mongo_client: Any | None = None,
    ):
        self._games = games_collection
        self._checkpoints = (
            games_collection.with_options(
                write_concern=WriteConcern(w="majority", j=True), read_concern=ReadConcern("majority")
            )
            if hasattr(games_collection, "with_options")
            else games_collection
        )
        self._mongo_client = mongo_client
        self._users = users_collection
        self._archives = archives_collection
        self._site_origin = site_origin.rstrip("/")
        self._rng = rng
        self._clock = ClockService()
        self.receipts = Receipts()
        self.tournaments: Any = None
        self._cache: dict[ObjectId, CachedGameEntry] = {}
        self._cached_codes: dict[str, ObjectId] = {}
        self._cache_lock = asyncio.Lock()
        # Only outstanding database reads keep their game's eviction signal alive.
        self._read_evictions: WeakValueDictionary[ObjectId, asyncio.Event] = WeakValueDictionary()
        self._event_subscribers: dict[ObjectId, dict[asyncio.Queue[dict[str, Any]], PlayerColor]] = {}
        self._event_lock = asyncio.Lock()
        self._flush_loop_task: asyncio.Task[None] | None = None
        self._timeout_tasks: dict[ObjectId, asyncio.Task[None]] = {}
        self._shutdown = False
        self._last_timeout_sweep_at: datetime | None = None
        self._last_waiting_game_sweep_at: datetime | None = None
        self._last_pre_start_active_game_sweep_at: datetime | None = None

    async def start(self) -> None:
        self._shutdown = False
        await self._maybe_expire_waiting_games()
        await self._maybe_expire_pre_start_active_games()
        now = self.utcnow()
        self._last_timeout_sweep_at = now
        await self._sweep_timeouts(now=now, restore_regular_games=True)
        if self._flush_loop_task is None or self._flush_loop_task.done():
            self._flush_loop_task = asyncio.create_task(self._flush_loop(), name="game-service-flush-loop")

    async def shutdown(self) -> None:
        self._shutdown = True
        await self._close_event_subscribers()
        if self._flush_loop_task is not None:
            self._flush_loop_task.cancel()
            try:
                await self._flush_loop_task
            except asyncio.CancelledError:
                pass
            self._flush_loop_task = None
        timeouts = tuple(self._timeout_tasks.values())
        self._timeout_tasks.clear()
        for task in timeouts:
            task.cancel()
        await asyncio.gather(*timeouts, return_exceptions=True)
        await self.flush_all()

    async def flush_all(self) -> None:
        async with self._cache_lock:
            entries = list(self._cache.values())
        for entry in entries:
            pending = entry.flush_task
            if pending is not None:
                # A failed background save leaves the entry dirty for the final attempt.
                await asyncio.shield(asyncio.gather(pending, return_exceptions=True))
            await self._flush_entry(entry, reason="shutdown")

    async def _flush_loop(self) -> None:
        try:
            while not self._shutdown:
                await asyncio.sleep(FLUSH_LOOP_INTERVAL_SECONDS)
                await self._flush_due_entries()
                await self._maybe_expire_waiting_games()
                await self._maybe_expire_pre_start_active_games()
                await self._maybe_sweep_timeouts()
        except asyncio.CancelledError:
            raise

    async def _close_event_subscribers(self) -> None:
        async with self._event_lock:
            subscribers = [queue for queues in self._event_subscribers.values() for queue in queues]
            self._event_subscribers.clear()
        for queue in subscribers:
            self._queue_game_event(queue, {"type": "shutdown"})

    async def _maybe_expire_waiting_games(self) -> None:
        now = self.utcnow()
        if (
            self._last_waiting_game_sweep_at is not None
            and now - self._last_waiting_game_sweep_at < WAITING_GAME_SWEEP_INTERVAL
        ):
            return
        self._last_waiting_game_sweep_at = now
        await self._expire_waiting_games(now=now)

    async def _expire_waiting_games(self, *, now: datetime) -> None:
        async with self._cache_lock:
            cached_entries = list(self._cache.items())

        expired_cached_ids: list[ObjectId] = []
        for game_id, entry in cached_entries:
            if not self._is_waiting_game_expired(game=entry.game, now=now):
                continue
            async with entry.lock:
                game = entry.game
                if not self._is_waiting_game_expired(game=game, now=now):
                    continue
                expired_cached_ids.append(game_id)

        for game_id in expired_cached_ids:
            await self._delete_waiting_game_document(game_id=game_id)
            await self._evict_cached_game(game_id)
            logger.info("waiting_game_expired", game_id=str(game_id), source="cache")

        expired_uncached_ids: list[ObjectId] = []
        if hasattr(self._games, "find"):
            cursor = self._games.find({"state": "waiting", "expires_at": {"$lte": now}})
            async for doc in cursor:
                game_id = doc.get("_id")
                if isinstance(game_id, ObjectId):
                    expired_uncached_ids.append(game_id)
        else:
            docs = getattr(self._games, "docs", None)
            if isinstance(docs, list):
                expired_uncached_ids = [
                    doc["_id"]
                    for doc in docs
                    if self._is_waiting_game_expired(game=doc, now=now) and isinstance(doc.get("_id"), ObjectId)
                ]

        for game_id in expired_uncached_ids:
            if game_id in expired_cached_ids:
                continue
            await self._delete_waiting_game_document(game_id=game_id)
            logger.info("waiting_game_expired", game_id=str(game_id), source="db")

    async def _maybe_expire_pre_start_active_games(self) -> None:
        now = self.utcnow()
        if (
            self._last_pre_start_active_game_sweep_at is not None
            and now - self._last_pre_start_active_game_sweep_at < WAITING_GAME_SWEEP_INTERVAL
        ):
            return
        self._last_pre_start_active_game_sweep_at = now
        await self._expire_pre_start_active_games(now=now)

    async def _expire_pre_start_active_games(self, *, now: datetime) -> None:
        cutoff = now - PRE_START_ACTIVE_GAME_TTL
        async with self._cache_lock:
            cached_entries = list(self._cache.items())

        expired_cached_games: list[dict[str, Any]] = []
        for game_id, entry in cached_entries:
            if not self._is_pre_start_active_game_expired(game=entry.game, now=now):
                continue
            async with entry.lock:
                game = entry.game
                if not self._is_pre_start_active_game_expired(game=game, now=now):
                    continue
                expired_cached_games.append(dict(game))

        for game in expired_cached_games:
            game_id = game.get("_id")
            if not isinstance(game_id, ObjectId):
                continue
            deleted = await self._delete_pre_start_active_game_document(game_id=game_id, cutoff=cutoff)
            if not deleted:
                continue
            await self._evict_cached_game(game_id)
            await self._publish_game_event(game, event_type="game_changed")
            logger.info("pre_start_active_game_expired", game_id=str(game_id), source="cache")

        expired_uncached_games: list[dict[str, Any]] = []
        query = {"state": "active", "updated_at": {"$lte": cutoff}, "time_control.active_color": None}
        if hasattr(self._games, "find"):
            cursor = self._games.find(query)
            async for doc in cursor:
                if self._is_pre_start_active_game_expired(game=doc, now=now):
                    expired_uncached_games.append(doc)
        else:
            docs = getattr(self._games, "docs", None)
            if isinstance(docs, list):
                expired_uncached_games = [doc for doc in docs if self._is_pre_start_active_game_expired(game=doc, now=now)]

        for game in expired_uncached_games:
            game_id = game.get("_id")
            if not isinstance(game_id, ObjectId) or game_id in {cached.get("_id") for cached in expired_cached_games}:
                continue
            if game_id in self._cache:
                continue  # Its live entry is handled by the cache pass.
            deleted = await self._delete_pre_start_active_game_document(game_id=game_id, cutoff=cutoff)
            if not deleted:
                continue
            await self._evict_cached_game(game_id, pre_start_expiry=now)
            await self._publish_game_event(game, event_type="game_changed")
            logger.info("pre_start_active_game_expired", game_id=str(game_id), source="db")

    async def _maybe_sweep_timeouts(self) -> None:
        now = self.utcnow()
        if self._last_timeout_sweep_at is not None and now - self._last_timeout_sweep_at < TIMEOUT_SWEEP_INTERVAL:
            return
        self._last_timeout_sweep_at = now
        await self._sweep_timeouts(now=now, wait_for_cached=False)

    async def _flush_due_entries(self) -> None:
        async with self._cache_lock:
            entries = list(self._cache.values())
        for entry in entries:
            if self._should_flush_entry(entry):
                self._schedule_flush(entry, reason="background")

    async def _active_games_not_in_cache(self) -> list[dict[str, Any]]:
        async with self._cache_lock:
            cached_ids = set(self._cache.keys())

        if hasattr(self._checkpoints, "find"):
            cursor = self._checkpoints.find({"state": "active"})
            docs: list[dict[str, Any]] = []
            async for doc in cursor:
                if doc.get("_id") not in cached_ids:
                    docs.append(doc)
            return docs

        docs = getattr(self._games, "docs", None)
        if isinstance(docs, list):
            return [doc for doc in docs if doc.get("state") == "active" and doc.get("_id") not in cached_ids]

        return []

    async def _adjudicate_cached_timeout(self, game_id: ObjectId, entry: CachedGameEntry, now: datetime) -> None:
        try:
            async with entry.lock:
                if entry.discarded or not await self._check_unconfirmed_private_save_locked(entry):
                    return
                game = entry.game
                if game.get("state") != "active":
                    return
                time_control = self._active_time_control(game=game, now=now)
                timeout = self._clock.check_timeout(time_control=time_control, now=self.receipts.cutoff(game, now))
                if timeout is None:
                    return
                game = await self._commit_timeout_locked(entry, timeout, now=now, reason="timeout_sweep")
            await self._publish_game_event(game, event_type="game_changed")
        except Exception as exc:
            logger.warning("cached_game_timeout_failed", game_id=str(game_id), error=type(exc).__name__)
        finally:
            self._timeout_tasks.pop(game_id, None)

    async def schedule_due_clocks(self, now: datetime) -> None:
        """Dispatch each expired clock independently without polling Mongo for every move."""
        async with self._cache_lock:
            cached_entries = list(self._cache.items())

        for game_id, entry in cached_entries:
            game = entry.game
            if entry.discarded or game.get("state") != "active" or game_id in self._timeout_tasks:
                continue
            time_control = self._active_time_control(game=game, now=now)
            if self._clock.check_timeout(time_control=time_control, now=self.receipts.cutoff(game, now)) is None:
                continue
            # Each due game has one task. A busy writer never pauses the
            # sweep or delivery of another game's timeout.
            self._timeout_tasks[game_id] = asyncio.create_task(
                self._adjudicate_cached_timeout(game_id, entry, now), name=f"game-timeout-{game_id}",
            )

    async def _sweep_timeouts(
        self,
        *,
        now: datetime,
        restore_regular_games: bool = False,
        wait_for_cached: bool = True,
    ) -> None:
        await self.schedule_due_clocks(now)
        if wait_for_cached:
            await asyncio.gather(*self._timeout_tasks.values())

        for game in await self._active_games_not_in_cache():
            try:
                updated = await self._adjudicate_timeout_if_needed(game=game, now=now)
            except GameConflictError as exc:
                logger.warning(
                    "game_timeout_sweep_failed",
                    game_id=str(game.get("_id")),
                    code=exc.code,
                    message=str(exc),
                )
                continue
            if updated.get("state") == "completed":
                await self._evict_cached_game(updated.get("_id"))
                await self._publish_game_event(updated, event_type="game_changed")
                logger.info("game_timeout_swept", game_id=str(updated.get("_id")))
            elif restore_regular_games and (
                self._is_human_involved_game(updated)
                or "tournament_id" in updated
                or "opening_deadline" in (updated.get("time_control") or {})
            ):
                # Restore the serving cache before the first request. A private
                # retry must not determine whether the opponent reconnects cold.
                await self._prime_cache(updated, persisted=True)

    def _should_flush_entry(self, entry: CachedGameEntry) -> bool:
        if not entry.dirty or entry.unconfirmed_private_save is not None:
            return False
        game = entry.game
        if game.get("state") == "completed":
            return True
        if self._is_human_involved_game(game):
            return True
        current_ply = self._ply_count(game)
        if current_ply - entry.last_persisted_ply >= BOT_GAME_FLUSH_PLIES:
            return True
        return self.utcnow() - entry.last_activity_at >= BOT_GAME_IDLE_FLUSH

    def _schedule_flush(self, entry: CachedGameEntry, *, reason: str) -> None:
        if entry.flush_task is not None and not entry.flush_task.done():
            return
        entry.flush_task = asyncio.create_task(self._flush_entry(entry, reason=reason), name=f"game-flush-{reason}")

    @staticmethod
    def _shared_update_timestamps(rule_variant: str | None, now: datetime) -> dict[str, datetime]:
        if rule_variant == "wild16":
            return {"updated_at": now, "public_updated_at": now}
        return {"updated_at": now}

    @staticmethod
    def _public_updated_at(game: dict[str, Any]) -> datetime | str | None:
        if game.get("rule_variant") == "wild16" and game.get("state") == "active":
            # Older active games can have a private retry time in updated_at.
            return game.get("public_updated_at", game.get("created_at"))
        return game.get("updated_at", game.get("created_at"))

    @staticmethod
    def _wire_timestamp(value: Any) -> Any:
        return value.replace(tzinfo=UTC) if isinstance(value, datetime) and value.tzinfo is None else value

    @classmethod
    def _game_event_payload(cls, game: dict[str, Any], *, event_type: str) -> dict[str, Any]:
        updated_at = cls._public_updated_at(game)
        if isinstance(updated_at, datetime):
            updated_at_value = cls._wire_timestamp(updated_at).isoformat()
        else:
            updated_at_value = str(updated_at) if updated_at is not None else None
        return {
            "type": event_type,
            "game_id": str(game.get("_id")),
            "game_code": game.get("game_code"),
            "state": game.get("state"),
            "turn": game.get("turn"),
            "move_number": game.get("move_number"),
            "updated_at": updated_at_value,
        }

    @staticmethod
    def _queue_game_event(queue: asyncio.Queue[dict[str, Any]], event: dict[str, Any]) -> None:
        while True:
            try:
                queue.put_nowait(event)
                return
            except asyncio.QueueFull:
                try:
                    queue.get_nowait()
                except asyncio.QueueEmpty:
                    return

    async def subscribe_game_events(self, *, game_id: str, user_id: str) -> GameEventSubscription:
        game, entry = await self._get_game_for_runtime(game_id=game_id)
        color = self._player_color_for_user(game, user_id)
        if color is None:
            raise GameForbiddenError(code="FORBIDDEN", message="Only participants can subscribe to this game")

        queue: asyncio.Queue[dict[str, Any]] = asyncio.Queue(maxsize=16)
        subscription = GameEventSubscription(game_id=game["_id"], queue=queue)
        async with self._event_lock:
            self._event_subscribers.setdefault(game["_id"], {})[queue] = color
            current = entry.game if entry is not None else game
            self._queue_game_event(queue, self._game_event_payload(current, event_type="connected"))
        return subscription

    async def unsubscribe_game_events(self, subscription: GameEventSubscription) -> None:
        async with self._event_lock:
            queues = self._event_subscribers.get(subscription.game_id)
            if queues is None:
                return
            queues.pop(subscription.queue, None)
            if not queues:
                self._event_subscribers.pop(subscription.game_id, None)

    async def _publish_game_event(
        self, game: dict[str, Any], *, event_type: str = "game_changed", only_color: PlayerColor | None = None
    ) -> None:
        game_id = game.get("_id")
        if not isinstance(game_id, ObjectId):
            return
        # A rejected Wild 16 move is reviewable by spectators. The player
        # event below must still go only to the mover.
        if (only_color is None or game.get("rule_variant") == "wild16") and (entry := self._cache.get(game_id)):
            entry.audience.notify()
        event = self._game_event_payload(game, event_type=event_type)
        async with self._event_lock:
            subscribers = self._event_subscribers.get(game_id, {})
            queues = [queue for queue, color in subscribers.items() if only_color is None or color == only_color]
        for queue in queues:
            self._queue_game_event(queue, event)

    async def _flush_entry(self, entry: CachedGameEntry, *, reason: str) -> None:
        persisted_snapshot: dict[str, Any] | None = None
        should_evict = False
        try:
            async with entry.lock:
                if not entry.dirty or entry.unconfirmed_private_save is not None:
                    return
                snapshot = self._persistable_game(entry.game)
                version = entry.version
                persisted_ply = self._ply_count(snapshot)

            if snapshot.get("state") == "completed" and self._archives is not None:
                persisted_snapshot = await self._finalize_completed_game(snapshot)
            else:
                if not await self._persist_game_document(snapshot):
                    async with entry.lock:
                        if entry.version == version:
                            await self._discard_entry_locked(entry)
                    return
                persisted_snapshot = snapshot
                if snapshot.get("state") == "completed":
                    persisted_snapshot = await self._finalize_completed_game(snapshot)

            async with entry.lock:
                if entry.version == version:
                    entry.dirty = False
                    entry.game = persisted_snapshot
                entry.last_persisted_ply = max(entry.last_persisted_ply, persisted_ply)
                should_evict = entry.game.get("state") != "active" and not entry.dirty
        finally:
            current_task = asyncio.current_task()
            async with entry.lock:
                if entry.flush_task is current_task:
                    entry.flush_task = None

        if should_evict and persisted_snapshot is not None:
            await self._evict_cached_game(persisted_snapshot.get("_id"), expected=entry)
        if persisted_snapshot is not None:
            _log_debug("game_flushed", game_id=str(persisted_snapshot.get("_id")), reason=reason)

    async def _persist_game_document(self, document: dict[str, Any]) -> bool:
        """Write the detached snapshot taken by the background flusher under the game lock."""
        # A delayed write can never replace a newer revision or recreate an archived game.
        return await self._replace_game_if_current(document, "active", document.get("play_checkpoint"))

    async def _replace_game_if_current(
        self, document: dict[str, Any], state: GameState, checkpoint: ObjectId | None
    ) -> bool:
        # A null checkpoint also matches active games created before 1.6.12.
        query = {"_id": document["_id"], "state": state, "play_checkpoint": checkpoint}
        if hasattr(self._checkpoints, "replace_one"):
            result = await self._checkpoints.replace_one(query, document, upsert=False)
            return bool(result.matched_count)
        if hasattr(self._checkpoints, "find_one_and_update"):
            updated = await self._checkpoints.find_one_and_update(
                query,
                {"$set": {key: value for key, value in document.items() if key != "_id"}},
                return_document=ReturnDocument.AFTER,
            )
            return updated is not None
        docs = getattr(self._checkpoints, "docs", ())
        for index, existing in enumerate(docs):
            if self._matches_query(existing, query):
                docs[index] = document
                return True
        return False

    async def _assert_active_game_still_current(self, *, game_id: ObjectId, now: datetime) -> None:
        if hasattr(self._games, "find_one_and_update"):
            updated = await self._games.find_one_and_update(
                {"_id": game_id, "state": "active"},
                {"$set": {"updated_at": now}},
                return_document=ReturnDocument.AFTER,
            )
            if updated is None:
                raise GameValidationError(code="GAME_NOT_ACTIVE", message="Game is not active")
            return

        docs = getattr(self._games, "docs", None)
        if isinstance(docs, list):
            for doc in docs:
                if doc.get("_id") == game_id and doc.get("state") == "active":
                    doc["updated_at"] = now
                    return
            raise GameValidationError(code="GAME_NOT_ACTIVE", message="Game is not active")

        current = await self._games.find_one({"_id": game_id})
        if current is None or current.get("state") != "active":
            raise GameValidationError(code="GAME_NOT_ACTIVE", message="Game is not active")

    @staticmethod
    def _persistable_game(game: dict[str, Any]) -> dict[str, Any]:
        return deepcopy(game)

    @staticmethod
    def _ply_count(game: dict[str, Any]) -> int:
        return len(game.get("moves", []))

    @staticmethod
    def _successful_board_ply_count(game: dict[str, Any]) -> int:
        engine_state = game.get("engine_state")
        if isinstance(engine_state, dict):
            game_state = engine_state.get("game_state")
            if isinstance(game_state, dict) and isinstance(game_state.get("move_stack"), list):
                return len(game_state["move_stack"])

        moves = game.get("moves")
        if not isinstance(moves, list):
            return 0
        return sum(
            1
            for move in moves
            if isinstance(move, dict)
            and bool(move.get("move_done"))
            and str(move.get("question_type") or "COMMON") == "COMMON"
        )

    @classmethod
    def _completed_turn_count(cls, game: dict[str, Any]) -> int:
        return cls._successful_board_ply_count(game) // 2

    @staticmethod
    def _find_with_projection(collection: Any, query: dict[str, Any], projection: dict[str, int]):
        try:
            return collection.find(query, projection)
        except TypeError:
            return collection.find(query)

    @staticmethod
    def _metadata_created_at(game: dict[str, Any]) -> datetime:
        created_at = game.get("created_at")
        if isinstance(created_at, datetime):
            return created_at if created_at.tzinfo is not None else created_at.replace(tzinfo=UTC)
        return datetime.min.replace(tzinfo=UTC)

    @staticmethod
    def _is_nonsense_history_entry(source: dict[str, Any]) -> bool:
        announcement = source.get("announcement")
        return isinstance(announcement, str) and announcement in NONSENSE_HISTORY_ANNOUNCEMENTS

    @staticmethod
    def _is_private_attempt(*, rule_variant: str, source: dict[str, Any]) -> bool:
        return not source.get("move_done") and (rule_variant, source.get("announcement")) in (
            ("wild16", "ILLEGAL_MOVE"),
            ("dutch", "NONSENSE"),
        )

    @classmethod
    def _should_store_public_history_entry(cls, *, rule_variant: str, source: dict[str, Any]) -> bool:
        return not (
            cls._is_nonsense_history_entry(source) or cls._is_private_attempt(rule_variant=rule_variant, source=source)
        )

    @classmethod
    def _history_moves(cls, moves: list[dict[str, Any]]) -> list[dict[str, Any]]:
        return [move for move in moves if not cls._is_nonsense_history_entry(move)]

    @staticmethod
    def _scoresheet_own_turns(scoresheet: dict[str, Any]) -> list[list[dict[str, Any]]]:
        turns = scoresheet.get("moves_own")
        return turns if isinstance(turns, list) else []

    @staticmethod
    def _scoresheet_entry_to_history_move(*, entry: dict[str, Any], color: PlayerColor) -> dict[str, Any] | None:
        question = entry.get("question") if isinstance(entry.get("question"), dict) else {}
        answer = entry.get("answer") if isinstance(entry.get("answer"), dict) else {}
        question_type = str(question.get("question_type") or "").upper()
        announcement = answer.get("main_announcement")
        if not question_type or question_type == "NONE" or not isinstance(announcement, str):
            return None

        return {
            "color": color,
            "question_type": question_type,
            "uci": question.get("move_uci"),
            "announcement": announcement,
            "special_announcement": answer.get("special_announcement"),
            "checks": answer.get("checks") if isinstance(answer.get("checks"), list) else [],
            "capture_square": answer.get("capture_square"),
            "captured_piece_announcement": answer.get("captured_piece_announcement"),
            "dropped_piece_announcement": answer.get("dropped_piece_announcement"),
            "with_can_i": answer.get("with_can_i"),
            "can_i_notice": answer.get("can_i_notice"),
            "en_passant_announced": answer.get("en_passant_announced"),
            "promotion_announced": answer.get("promotion_announced"),
            "next_turn_pawn_tries": answer.get("next_turn_pawn_tries"),
            "next_turn_has_pawn_capture": answer.get("next_turn_has_pawn_capture"),
            "next_turn_pawn_try_squares": answer.get("next_turn_pawn_try_squares"),
            "move_done": bool(answer.get("move_done", False)),
        }

    @staticmethod
    def _matches_public_history_entry(*, detailed: dict[str, Any], public: dict[str, Any]) -> bool:
        return (
            detailed.get("color") == public.get("color")
            and detailed.get("question_type") == public.get("question_type")
            and detailed.get("uci") == public.get("uci")
            and detailed.get("announcement") == public.get("announcement")
            and bool(detailed.get("move_done", False)) == bool(public.get("move_done", False))
        )

    @classmethod
    def _merge_public_history_metadata(
        cls,
        *,
        detailed_moves: list[dict[str, Any]],
        public_moves: list[dict[str, Any]],
    ) -> list[dict[str, Any]]:
        public_index = 0
        for detailed in detailed_moves:
            if not bool(detailed.get("move_done", False)):
                continue

            for index in range(public_index, len(public_moves)):
                public = public_moves[index]
                if not cls._matches_public_history_entry(detailed=detailed, public=public):
                    continue
                public_index = index + 1
                detailed["timestamp"] = public.get("timestamp")
                detailed["replay_fen"] = public.get("replay_fen")
                break

        return detailed_moves

    @classmethod
    def _scoresheet_history_moves(cls, game: dict[str, Any]) -> list[dict[str, Any]]:
        stored_scoresheets = cls._stored_scoresheets(game)
        white_turns = cls._scoresheet_own_turns(stored_scoresheets["white"])
        black_turns = cls._scoresheet_own_turns(stored_scoresheets["black"])
        turn_count = max(len(white_turns), len(black_turns))
        moves: list[dict[str, Any]] = []

        for index in range(turn_count):
            for color, turns in (("white", white_turns), ("black", black_turns)):
                if index >= len(turns):
                    continue
                for entry in turns[index]:
                    if not isinstance(entry, dict):
                        continue
                    move = cls._scoresheet_entry_to_history_move(entry=entry, color=color)
                    if move is not None:
                        moves.append(move)

        return cls._merge_public_history_metadata(
            detailed_moves=moves,
            public_moves=cls._history_moves(game.get("moves", [])),
        )

    @classmethod
    def _review_history_moves(cls, game: dict[str, Any], *, spectating: bool = False) -> list[dict[str, Any]]:
        public_moves = cls._history_moves(game.get("moves", []))
        if game.get("rule_variant") == "wild16" and (game.get("state") == "completed" or spectating):
            detailed_moves = cls._scoresheet_history_moves(game)
            if len(detailed_moves) > len(public_moves):
                return cls._normalize_wild16_review_pawn_tries(detailed_moves)
            return cls._normalize_wild16_review_pawn_tries(public_moves)
        return public_moves

    @staticmethod
    def _wild16_pawn_try_count(board: chess.Board) -> int:
        pawn_squares = board.pieces(chess.PAWN, board.turn)
        return len(
            {
                (move.from_square, move.to_square)
                for move in board.legal_moves
                if move.from_square in pawn_squares and board.is_capture(move)
            }
        )

    @classmethod
    def _normalize_wild16_review_pawn_tries(cls, moves: list[dict[str, Any]]) -> list[dict[str, Any]]:
        board = chess.Board()
        out: list[dict[str, Any]] = []
        for source in moves:
            move = dict(source)
            if move.get("question_type") == "COMMON" and move.get("move_done") and move.get("uci"):
                try:
                    board.push(chess.Move.from_uci(move["uci"]))
                except ValueError:
                    pass
                if isinstance(move.get("next_turn_pawn_tries"), int):
                    move["next_turn_pawn_tries"] = cls._wild16_pawn_try_count(board)
            out.append(move)
        return out

    @staticmethod
    def _is_human_involved_game(game: dict[str, Any]) -> bool:
        players = [game.get("white"), game.get("black")]
        return any(player and player.get("role") != "bot" for player in players)

    async def _evict_cached_game(
        self, game_id: ObjectId | None, *, pre_start_expiry: datetime | None = None, expected: CachedGameEntry | None = None
    ) -> None:
        if game_id is None:
            return
        async with self._cache_lock:
            entry = self._cache.get(game_id)
            if expected is not None and entry is not expected:
                return
            if pre_start_expiry is not None and entry is not None:
                if not self._is_pre_start_active_game_expired(game=entry.game, now=pre_start_expiry):
                    return
            self._cache.pop(game_id, None)
            if entry is not None:
                entry.audience.notify()
                self._cached_codes.pop(entry.game.get("game_code", ""), None)
            if signal := self._read_evictions.pop(game_id, None):
                signal.set()

    async def _discard_entry_locked(self, entry: CachedGameEntry) -> None:
        entry.discarded = True
        entry.dirty = False
        entry.version += 1
        await self._evict_cached_game(entry.game["_id"], expected=entry)

    @classmethod
    def _prepare_loaded_game(cls, game: dict[str, Any]) -> tuple[dict[str, Any], int]:
        game = deepcopy(game)
        nonpublic_ply_count = 0
        rule_variant = game.get("rule_variant", "berkeley_any")
        # Compact the owned copy once and retain any older private rows
        # needed to reconstruct the mover's scoresheet.
        for move in game.get("moves", []):
            if not isinstance(move, dict):
                continue
            if not cls._should_store_public_history_entry(rule_variant=rule_variant, source=move):
                nonpublic_ply_count += 1
            for key in OPTIONAL_MOVE_ANNOUNCEMENTS:
                if key in move and move[key] is None:
                    del move[key]
        if rule_variant == "wild16" and nonpublic_ply_count and (payload := game.get("engine_state")):
            # Older conversions could leave private entries in opponent
            # scoresheets and use raw ply numbers for their turn groups.
            engine = deserialize_game_state(payload)
            sheets = serialize_engine_scoresheets(engine)
            if any(sheet["moves_own"] for sheet in sheets.values()):
                sheets = normalize_wild16_scoresheets(sheets)
            else:
                sheets = reconstruct_scoresheets_from_moves(game["moves"], rule_variant=rule_variant)
            engine._whites_scoresheet = deserialize_scoresheet(sheets["white"], fallback_color="white")
            engine._blacks_scoresheet = deserialize_scoresheet(sheets["black"], fallback_color="black")
            game["engine_state"] = serialize_game_state(engine)
        compact_stored_scoresheets(game.get("engine_state"))
        return game, nonpublic_ply_count

    def _cache_entry_locked(self, game: dict[str, Any], *, persisted: bool) -> CachedGameEntry:
        entry = self._cache.get(game["_id"])
        if entry is None:
            game, nonpublic_ply_count = self._prepare_loaded_game(game)
            entry = CachedGameEntry(
                game=game,
                dirty=not persisted,
                version=0 if persisted else 1,
                last_activity_at=self.utcnow(),
                last_persisted_ply=self._ply_count(game) if persisted else 0,
                nonpublic_ply_count=nonpublic_ply_count,
            )
            self._cache[game["_id"]] = entry
            if code := game.get("game_code"):
                self._cached_codes[code] = game["_id"]
        return entry

    async def _check_unconfirmed_private_save_locked(self, entry: CachedGameEntry) -> bool:
        pending = entry.unconfirmed_private_save
        if pending is None:
            return True
        color, attempted = pending
        saved = await self._checkpoints.find_one({"_id": entry.game["_id"]})
        if saved is None or saved.get("state") != "active":
            await self._discard_entry_locked(entry)
            return False
        revision = saved.get("play_checkpoint")
        if revision == entry.game.get("play_checkpoint"):
            # A majority read may still precede the attempted replacement.
            # Keep the marker until a newer revision or successful write.
            return True
        entry.game, entry.nonpublic_ply_count = self._prepare_loaded_game(saved)
        # A checkpoint recovered after a lost acknowledgement skipped normal publication.
        entry.audience.notify()
        self._mark_entry_dirty_locked(entry, now=self.utcnow(), only_color=color if revision == attempted else None)
        entry.last_persisted_ply = self._ply_count(entry.game)
        entry.dirty = False
        entry.unconfirmed_private_save = None
        return True

    async def _prime_cache(self, game: dict[str, Any], *, persisted: bool) -> CachedGameEntry:
        async with self._cache_lock:
            return self._cache_entry_locked(game, persisted=persisted)

    async def _get_cached_entry(self, oid: ObjectId) -> CachedGameEntry | None:
        async with self._cache_lock:
            return self._cache.get(oid)

    async def record_llm_usage(self, report: LlmUsageReport, *, now: datetime | None = None) -> bool:
        recorded_at = now or self.utcnow()
        cache_updated = False
        oid: ObjectId | None = None

        try:
            oid = ObjectId(report.game_id)
        except Exception:
            for game_ref in (report.game_id, report.game_code):
                if not game_ref:
                    continue
                try:
                    oid = await self._resolve_live_game_object_id(game_ref)
                    break
                except GameNotFoundError:
                    continue

        if oid is not None:
            cached = await self._get_cached_entry(oid)
            if cached is not None:
                async with cached.lock:
                    if apply_llm_usage_to_game_stats(cached.game, report, now=recorded_at):
                        self._mark_entry_dirty_locked(cached, now=recorded_at)
                        cache_updated = True

        game_collections = tuple(
            collection for collection in (self._games, self._archives) if collection is not None
        )
        stored = await store_llm_usage_in_game_stats(game_collections, report, now=recorded_at)
        return stored or cache_updated

    async def _get_game_for_runtime(self, *, game_id: str) -> tuple[dict[str, Any], CachedGameEntry | None]:
        oid = self._cached_codes.get(game_id.strip().upper()) or await self._resolve_live_game_object_id(game_id)
        while True:
            async with self._cache_lock:
                cached = self._cache.get(oid)
                if cached is not None:
                    return cached.game, cached
                evicted = self._read_evictions.setdefault(oid, asyncio.Event())

            game = await self._checkpoints.find_one({"_id": oid})
            async with self._cache_lock:
                if evicted.is_set():
                    # A terminal save or deletion retired this snapshot during the read.
                    continue
                if game is not None and game.get("state") == "active":
                    cached = self._cache_entry_locked(game, persisted=True)
                else:
                    cached = self._cache.get(oid)
                if cached is not None:
                    return cached.game, cached
                if game is None:
                    raise GameNotFoundError()
                return game, None

    async def _entry_for_action(self, game_id: str) -> CachedGameEntry:
        game, entry = await self._get_game_for_runtime(game_id=game_id)
        # Waiting and completed rows still pass through the usual seat and state checks.
        return entry or CachedGameEntry(game=game)

    @asynccontextmanager
    async def _open_action(
        self, game_id: str, action: PlayerAction,
    ) -> AsyncIterator[CachedGameEntry | dict[str, Any]]:
        while True:
            if action.action_id is not None:
                game, entry, _ = await self._get_game_for_state(game_id=game_id)
                # Receipts belong to the committed document and never change.
                # A retry can therefore return while a later save is pending.
                if (reply := action.replay(game)) is not None:
                    yield reply
                    return
                entry = entry or CachedGameEntry(game=game)
            else:
                entry = await self._entry_for_action(game_id)
                game = entry.game

            if not entry.discarded and game.get("state") == "active" and action.command != "resign":
                color = self._player_color_for_user(game, action.user_id)
                if color is None:
                    raise GameForbiddenError(code="FORBIDDEN", message="Only participants can mutate this game")
                if game.get("turn") != color:
                    # This answer uses only the committed turn. If the clock
                    # expired, adjudicating the timeout still needs the writer.
                    now = self.utcnow()
                    time_control = self._active_time_control(game=game, now=now)
                    if self._clock.check_timeout(time_control=time_control, now=self.receipts.cutoff(game, now)) is None:
                        raise GameValidationError(code="NOT_YOUR_TURN", message="It is not your turn")
            async with entry.lock:
                if entry.discarded:
                    continue
                if not await self._check_unconfirmed_private_save_locked(entry):
                    continue
                # A request for this ID could have committed while we waited.
                if entry.game is not game and (reply := action.replay(entry.game)) is not None:
                    yield reply
                else:
                    yield entry
                return

    async def _live_game_snapshot(self, game_id: str) -> dict[str, Any]:
        while True:
            game, entry = await self._get_game_for_runtime(game_id=game_id)
            if entry is None:
                return game
            if not entry.discarded and game["state"] == "active":
                # Move commits replace the game document. Published play fields
                # stay stable while metadata or transcripts read this reference.
                return game
            async with entry.lock:
                if not entry.discarded:
                    return deepcopy(entry.game)

    async def _get_game_for_state(self, *, game_id: str) -> tuple[dict[str, Any], CachedGameEntry | None, bool]:
        try:
            game, entry = await self._get_game_for_runtime(game_id=game_id)
            return game, entry, False
        except GameNotFoundError as live_error:
            archived = await self._get_archived_game_document(game_id=game_id)
            if archived is None or archived.get("state") != "completed":
                raise live_error
            return archived, None, True

    @staticmethod
    def _mark_entry_dirty_locked(entry: CachedGameEntry, *, now: datetime, only_color: PlayerColor | None = None) -> None:
        entry.dirty = True
        entry.version += 1
        entry.last_activity_at = now
        if only_color is None:
            entry.state_projection_cache.clear()
        else:
            entry.state_projection_cache.pop(only_color, None)

    @staticmethod
    def _apply_timeout_to_game(*, game: dict[str, Any], timeout: dict[str, Any], now: datetime) -> dict[str, Any]:
        projected = timeout["clock"]
        time_control = dict(game.get("time_control") or {})
        time_control.update(
            {
                "white_remaining": projected["white_remaining"],
                "black_remaining": projected["black_remaining"],
                "active_color": None,
                "last_updated_at": now,
            }
        )
        game["state"] = "completed"
        game["turn"] = None
        game["result"] = {"winner": timeout["winner"], "reason": timeout.get("reason", "timeout")}
        game["time_control"] = time_control
        game["updated_at"] = now
        return game

    @staticmethod
    def _expected_score(rating: int, opponent_rating: int) -> float:
        return 1.0 / (1.0 + 10 ** ((opponent_rating - rating) / 400))

    @classmethod
    def _rating_snapshot(cls, *, white_rating: int, black_rating: int, winner: str | None) -> dict[str, int]:
        white_score = 1.0 if winner == "white" else 0.5 if winner is None else 0.0
        expected_white = cls._expected_score(white_rating, black_rating)
        white_delta = int(round(ELO_K_FACTOR * (white_score - expected_white)))
        black_delta = -white_delta
        white_after = white_rating + white_delta
        black_after = black_rating + black_delta
        return {
            "k_factor": ELO_K_FACTOR,
            "white_before": white_rating,
            "black_before": black_rating,
            "white_after": white_after,
            "black_after": black_after,
            "white_delta": white_delta,
            "black_delta": black_delta,
        }

    @staticmethod
    def _track_for_opponent_role(opponent_role: str) -> str:
        return "vs_bots" if opponent_role == "bot" else "vs_humans"

    async def _find_user_doc(self, user_id: str | None, *, session: Any | None = None) -> dict[str, Any] | None:
        if self._users is None or not user_id:
            return None

        user = await self._users.find_one({"_id": user_id}, **self._session_options(session))
        if user is not None:
            return user

        try:
            oid = ObjectId(user_id)
        except Exception:
            return None
        return await self._users.find_one({"_id": oid}, **self._session_options(session))

    async def _update_user_stats(self, *, user_id: str | None, stats: dict[str, Any], session: Any | None = None) -> None:
        if self._users is None or not user_id:
            return

        update = {"$set": {"stats": normalize_user_stats_payload(stats), "updated_at": self.utcnow()}}
        updated = await self._users.find_one_and_update(
            {"_id": user_id}, update, return_document=ReturnDocument.AFTER, **self._session_options(session)
        )
        if updated is not None:
            return

        try:
            oid = ObjectId(user_id)
        except Exception:
            return
        await self._users.find_one_and_update(
            {"_id": oid}, update, return_document=ReturnDocument.AFTER, **self._session_options(session)
        )

    async def _upsert_archive(self, archived_game: dict[str, Any], *, session: Any | None = None) -> None:
        if self._archives is None:
            return

        if hasattr(self._archives, "replace_one"):
            await self._archives.replace_one(
                {"_id": archived_game["_id"]}, archived_game, upsert=True, **self._session_options(session)
            )
            return

        docs = getattr(self._archives, "docs", None)
        if isinstance(docs, list):
            for index, doc in enumerate(docs):
                if doc.get("_id") == archived_game.get("_id"):
                    docs[index] = archived_game
                    return
            docs.append(archived_game)

    async def _find_archived_game_by_id(self, game_id: ObjectId, *, session: Any | None = None) -> dict[str, Any] | None:
        if self._archives is None:
            return None
        if hasattr(self._archives, "find_one"):
            return await self._archives.find_one({"_id": game_id}, **self._session_options(session))
        docs = getattr(self._archives, "docs", None)
        if isinstance(docs, list):
            for doc in docs:
                if doc.get("_id") == game_id:
                    return doc
        return None

    async def _find_archived_game_by_code(self, game_code: str) -> dict[str, Any] | None:
        if self._archives is None:
            return None
        if hasattr(self._archives, "find_one"):
            return await self._archives.find_one({"game_code": game_code})
        docs = getattr(self._archives, "docs", None)
        if isinstance(docs, list):
            for doc in docs:
                if doc.get("game_code") == game_code:
                    return doc
        return None

    async def _find_live_game_by_id(self, game_id: ObjectId, *, session: Any | None = None) -> dict[str, Any] | None:
        if hasattr(self._games, "find_one"):
            return await self._games.find_one({"_id": game_id}, **self._session_options(session))
        docs = getattr(self._games, "docs", None)
        if isinstance(docs, list):
            for doc in docs:
                if doc.get("_id") == game_id:
                    return doc
        return None

    async def _delete_completed_live_game_document(self, *, game_id: ObjectId, session: Any | None = None) -> None:
        if hasattr(self._games, "delete_one"):
            await self._games.delete_one({"_id": game_id}, **self._session_options(session))
            return
        docs = getattr(self._games, "docs", None)
        if isinstance(docs, list):
            for index, doc in enumerate(docs):
                if doc.get("_id") == game_id:
                    docs.pop(index)
                    return

    async def _archive_completed_game_and_delete_live(self, finalized: dict[str, Any], *, session: Any | None = None) -> None:
        if self._archives is None:
            return

        archive_doc = deepcopy(finalized)
        archive_doc.pop("stats_recording_started_at", None)
        archive_doc.pop("spectators", None)
        archive_doc.update(archive_count_fields(archive_doc))
        await self._upsert_archive(archive_doc, session=session)
        archived = await self._find_archived_game_by_id(archive_doc["_id"], session=session)
        if not mongo_documents_equal(archived, archive_doc):
            raise GameConflictError(
                code="ARCHIVE_WRITE_MISMATCH",
                message="Completed game archive write did not match the live game document",
            )
        if self.tournaments:
            await self.tournaments.db.achievement_jobs.update_one(
                {"_id": archive_doc["_id"]},
                {"$setOnInsert": {"at": archive_doc["updated_at"], "status": "pending", "live": True}},
                upsert=True, session=session,
            )
        await self._delete_completed_live_game_document(game_id=archive_doc["_id"], session=session)
        from app.services.user_service import UserService

        if session is None:
            UserService.evict_profile_metrics_cache_for_user_ids(
                [str((archive_doc.get(color) or {}).get("user_id") or "") for color in ("white", "black")]
            )

    def _stats_recording_is_claimable(self, game: dict[str, Any], *, now: datetime) -> bool:
        if game.get("stats_recorded_at"):
            return False
        started_at = self._normalize_utc_datetime(game.get("stats_recording_started_at"))
        return started_at is None or now - started_at >= STATS_RECORDING_STALE_AFTER

    async def _claim_completed_game_stats_recording(
        self, *, game_id: ObjectId, now: datetime, session: Any | None = None
    ) -> dict[str, Any] | None:
        stale_before = now - STATS_RECORDING_STALE_AFTER
        query = {
            "_id": game_id,
            "state": "completed",
            "stats_recorded_at": None,
            "$or": [
                {"stats_recording_started_at": None},
                {"stats_recording_started_at": {"$lt": stale_before}},
            ],
        }
        update = {"$set": {"stats_recording_started_at": now}}

        if hasattr(self._games, "find_one_and_update"):
            return await self._games.find_one_and_update(
                query, update, return_document=ReturnDocument.AFTER, **self._session_options(session)
            )

        docs = getattr(self._games, "docs", None)
        if isinstance(docs, list):
            for doc in docs:
                if doc.get("_id") != game_id or doc.get("state") != "completed":
                    continue
                if not self._stats_recording_is_claimable(doc, now=now):
                    return None
                doc["stats_recording_started_at"] = now
                return doc
        return None

    async def _completed_game_after_stats_claim_miss(
        self, *, game_id: ObjectId, session: Any | None = None
    ) -> dict[str, Any] | None:
        archived = await self._find_archived_game_by_id(game_id, session=session)
        if archived is not None:
            return archived
        live = await self._find_live_game_by_id(game_id, session=session)
        return live if live is not None and live.get("state") == "completed" else None

    @staticmethod
    def _session_options(session: Any | None) -> dict[str, Any]:
        return {"session": session} if session is not None else {}

    async def _finalize_completed_game(self, game: dict[str, Any]) -> dict[str, Any]:
        if game.get("state") != "completed":
            return game
        if self._mongo_client is None:
            return await self._finalize_completed_game_in_session(deepcopy(game))

        async def record(session: Any) -> dict[str, Any]:
            # with_transaction may retry this callback after a write conflict.
            # Never reuse the mutated document from an aborted attempt.
            return await self._finalize_completed_game_in_session(deepcopy(game), session=session)

        async with await self._mongo_client.start_session() as session:
            finalized = await session.with_transaction(
                record, read_concern=ReadConcern("snapshot"), write_concern=WriteConcern(w="majority", j=True)
            )
        from app.services.user_service import UserService

        UserService.evict_profile_metrics_cache_for_user_ids(
            [str((finalized.get(color) or {}).get("user_id") or "") for color in ("white", "black")]
        )
        return finalized

    async def _finalize_completed_game_in_session(self, game: dict[str, Any], *, session: Any | None = None) -> dict[str, Any]:
        if (game.get("result") or {}).get("reason") == "opening":
            if self.tournaments:
                await self.tournaments.discard_game(game, session)
            await self._delete_completed_live_game_document(game_id=game["_id"], session=session)
            return game
        if game.get("stats_recorded_at"):
            await self._archive_completed_game_and_delete_live(game, session=session)
            return game

        processed_at = self.utcnow()
        claimed_game = await self._claim_completed_game_stats_recording(game_id=game["_id"], now=processed_at, session=session)
        if claimed_game is None:
            existing = await self._completed_game_after_stats_claim_miss(game_id=game["_id"], session=session)
            if existing is not None:
                return existing
            game["stats_recording_started_at"] = processed_at
        else:
            game = claimed_game

        result = game.get("result") or {}
        winner = result.get("winner")
        white_user_id = game.get("white", {}).get("user_id")
        black_user_id = game.get("black", {}).get("user_id")
        white_doc = await self._find_user_doc(white_user_id, session=session)
        black_doc = await self._find_user_doc(black_user_id, session=session)

        rating_snapshot: dict[str, Any] | None = None
        if white_doc is not None and black_doc is not None:
            white_stats = normalize_user_stats_payload(white_doc.get("stats"))
            black_stats = normalize_user_stats_payload(black_doc.get("stats"))
            white_role = str(white_doc.get("role", game.get("white", {}).get("role", "user")))
            black_role = str(black_doc.get("role", game.get("black", {}).get("role", "user")))
            white_track = self._track_for_opponent_role(black_role)
            black_track = self._track_for_opponent_role(white_role)

            white_overall = int(white_stats["ratings"]["overall"]["elo"])
            black_overall = int(black_stats["ratings"]["overall"]["elo"])
            white_matchup = int(white_stats["ratings"][white_track]["elo"])
            black_matchup = int(black_stats["ratings"][black_track]["elo"])
            overall_snapshot = self._rating_snapshot(white_rating=white_overall, black_rating=black_overall, winner=winner)
            specific_snapshot = self._rating_snapshot(white_rating=white_matchup, black_rating=black_matchup, winner=winner)
            rating_snapshot = {
                "overall": overall_snapshot,
                "specific": specific_snapshot,
                "white_track": white_track,
                "black_track": black_track,
                "white_before": overall_snapshot["white_before"],
                "white_after": overall_snapshot["white_after"],
                "white_delta": overall_snapshot["white_delta"],
                "black_before": overall_snapshot["black_before"],
                "black_after": overall_snapshot["black_after"],
                "black_delta": overall_snapshot["black_delta"],
                "k_factor": ELO_K_FACTOR,
            }

            white_stats["games_played"] = int(white_stats.get("games_played", 0)) + 1
            black_stats["games_played"] = int(black_stats.get("games_played", 0)) + 1
            white_stats["results"]["overall"]["games_played"] = (
                int(white_stats["results"]["overall"].get("games_played", 0)) + 1
            )
            black_stats["results"]["overall"]["games_played"] = (
                int(black_stats["results"]["overall"].get("games_played", 0)) + 1
            )
            white_stats["results"][white_track]["games_played"] = (
                int(white_stats["results"][white_track].get("games_played", 0)) + 1
            )
            black_stats["results"][black_track]["games_played"] = (
                int(black_stats["results"][black_track].get("games_played", 0)) + 1
            )
            if winner == "white":
                white_stats["games_won"] = int(white_stats.get("games_won", 0)) + 1
                black_stats["games_lost"] = int(black_stats.get("games_lost", 0)) + 1
                white_stats["results"]["overall"]["games_won"] = int(white_stats["results"]["overall"].get("games_won", 0)) + 1
                black_stats["results"]["overall"]["games_lost"] = (
                    int(black_stats["results"]["overall"].get("games_lost", 0)) + 1
                )
                white_stats["results"][white_track]["games_won"] = (
                    int(white_stats["results"][white_track].get("games_won", 0)) + 1
                )
                black_stats["results"][black_track]["games_lost"] = (
                    int(black_stats["results"][black_track].get("games_lost", 0)) + 1
                )
            elif winner == "black":
                black_stats["games_won"] = int(black_stats.get("games_won", 0)) + 1
                white_stats["games_lost"] = int(white_stats.get("games_lost", 0)) + 1
                black_stats["results"]["overall"]["games_won"] = int(black_stats["results"]["overall"].get("games_won", 0)) + 1
                white_stats["results"]["overall"]["games_lost"] = (
                    int(white_stats["results"]["overall"].get("games_lost", 0)) + 1
                )
                black_stats["results"][black_track]["games_won"] = (
                    int(black_stats["results"][black_track].get("games_won", 0)) + 1
                )
                white_stats["results"][white_track]["games_lost"] = (
                    int(white_stats["results"][white_track].get("games_lost", 0)) + 1
                )
            else:
                white_stats["games_drawn"] = int(white_stats.get("games_drawn", 0)) + 1
                black_stats["games_drawn"] = int(black_stats.get("games_drawn", 0)) + 1
                white_stats["results"]["overall"]["games_drawn"] = (
                    int(white_stats["results"]["overall"].get("games_drawn", 0)) + 1
                )
                black_stats["results"]["overall"]["games_drawn"] = (
                    int(black_stats["results"]["overall"].get("games_drawn", 0)) + 1
                )
                white_stats["results"][white_track]["games_drawn"] = (
                    int(white_stats["results"][white_track].get("games_drawn", 0)) + 1
                )
                black_stats["results"][black_track]["games_drawn"] = (
                    int(black_stats["results"][black_track].get("games_drawn", 0)) + 1
                )

            white_stats["ratings"]["overall"]["elo"] = overall_snapshot["white_after"]
            black_stats["ratings"]["overall"]["elo"] = overall_snapshot["black_after"]
            white_stats["ratings"]["overall"]["peak"] = max(
                int(white_stats["ratings"]["overall"].get("peak", white_overall)), overall_snapshot["white_after"]
            )
            black_stats["ratings"]["overall"]["peak"] = max(
                int(black_stats["ratings"]["overall"].get("peak", black_overall)), overall_snapshot["black_after"]
            )
            white_stats["ratings"][white_track]["elo"] = specific_snapshot["white_after"]
            black_stats["ratings"][black_track]["elo"] = specific_snapshot["black_after"]
            white_stats["ratings"][white_track]["peak"] = max(
                int(white_stats["ratings"][white_track].get("peak", white_matchup)), specific_snapshot["white_after"]
            )
            black_stats["ratings"][black_track]["peak"] = max(
                int(black_stats["ratings"][black_track].get("peak", black_matchup)), specific_snapshot["black_after"]
            )
            white_stats["elo"] = white_stats["ratings"]["overall"]["elo"]
            black_stats["elo"] = black_stats["ratings"]["overall"]["elo"]
            white_stats["elo_peak"] = white_stats["ratings"]["overall"]["peak"]
            black_stats["elo_peak"] = black_stats["ratings"]["overall"]["peak"]

            await self._update_user_stats(user_id=white_user_id, stats=white_stats, session=session)
            await self._update_user_stats(user_id=black_user_id, stats=black_stats, session=session)

        finalized_fields: dict[str, Any] = {"stats_recorded_at": processed_at}
        if rating_snapshot is not None:
            finalized_fields["rating_snapshot"] = rating_snapshot

        updated = await self._games.find_one_and_update(
            {"_id": game["_id"], "state": "completed"},
            {"$set": finalized_fields, "$unset": {"stats_recording_started_at": ""}},
            return_document=ReturnDocument.AFTER,
            **self._session_options(session),
        )
        finalized = updated or game
        finalized.update(finalized_fields)
        finalized.pop("stats_recording_started_at", None)
        await self._archive_completed_game_and_delete_live(finalized, session=session)
        return finalized

    async def _get_live_game_document(self, *, game_id: str) -> dict[str, Any] | None:
        game = await self._live_game_snapshot(game_id)
        if self._is_waiting_game_expired(game=game, now=self.utcnow()):
            if not await self._delete_waiting_game_document(game_id=game["_id"]):
                # A join or another expiry can win the conditional delete.
                return await self._live_game_snapshot(game_id)
            await self._evict_cached_game(game["_id"])
            return None
        return game

    async def _get_archived_game_document(self, *, game_id: str) -> dict[str, Any] | None:
        if self._archives is None:
            return None
        try:
            oid = self._id_query(game_id)
        except GameNotFoundError:
            normalized = str(game_id).strip().upper()
            if not normalized:
                raise
            return await self._find_archived_game_by_code(normalized)
        return await self._find_archived_game_by_id(oid)

    async def _get_live_or_archived_game_document(self, *, game_id: str) -> dict[str, Any]:
        game: dict[str, Any] | None
        try:
            game = await self._get_live_game_document(game_id=game_id)
        except GameNotFoundError:
            game = None
        if game is None:
            try:
                game = await self._get_archived_game_document(game_id=game_id)
            except GameNotFoundError:
                game = None
        if game is None:
            raise GameNotFoundError()
        return game

    @staticmethod
    def _matches_query(doc: dict[str, Any], query: dict[str, Any]) -> bool:
        for key, expected in query.items():
            current = doc
            for part in key.split("."):
                if not isinstance(current, dict):
                    return False
                current = current.get(part)
            if isinstance(expected, dict):
                if "$gte" in expected and not (current is not None and current >= expected["$gte"]):
                    return False
                if "$gt" in expected and not (current is not None and current > expected["$gt"]):
                    return False
                if "$lte" in expected and not (current is not None and current <= expected["$lte"]):
                    return False
                if "$lt" in expected and not (current is not None and current < expected["$lt"]):
                    return False
                continue
            if current != expected:
                return False
        return True

    async def _count_documents(self, collection: Any | None, query: dict[str, Any]) -> int:
        if collection is None:
            return 0
        if hasattr(collection, "count_documents"):
            return int(await collection.count_documents(query))
        docs = getattr(collection, "docs", None)
        if isinstance(docs, list):
            return sum(1 for doc in docs if self._matches_query(doc, query))
        cursor = collection.find(query)
        count = 0
        async for _doc in cursor:
            count += 1
        return count

    async def _estimated_document_count(self, collection: Any | None) -> int:
        if collection is None:
            return 0
        if hasattr(collection, "estimated_document_count"):
            return int(await collection.estimated_document_count())
        docs = getattr(collection, "docs", None)
        if isinstance(docs, list):
            return len(docs)
        return await self._count_documents(collection, {})

    @staticmethod
    def _visible_board_fen_from_board(board: chess.Board, viewer: PlayerColor) -> str:
        projected = board.copy(stack=False)
        viewer_color = chess.WHITE if viewer == "white" else chess.BLACK
        for square in chess.SQUARES:
            piece = projected.piece_at(square)
            if piece is not None and piece.color != viewer_color:
                projected.remove_piece_at(square)
        turn = "w" if board.turn == chess.WHITE else "b"
        return f"{projected.board_fen()} {turn} - - 0 1"

    @classmethod
    def _build_replay_fens(cls, moves: list[dict[str, Any]]) -> list[dict[str, str]]:
        board = chess.Board()
        replay: list[dict[str, str]] = []
        for move in moves:
            if move.get("question_type") == "COMMON" and move.get("move_done") and move.get("uci"):
                try:
                    board.push(chess.Move.from_uci(move["uci"]))
                except ValueError:
                    pass
            replay.append(
                {
                    "full": board.fen(),
                    "white": cls._visible_board_fen_from_board(board, "white"),
                    "black": cls._visible_board_fen_from_board(board, "black"),
                }
            )
        return replay

    @staticmethod
    def _outcome_replay_fen(outcome: dict[str, Any]) -> dict[str, str] | None:
        full = outcome.get("full_fen")
        white = outcome.get("white_fen")
        black = outcome.get("black_fen")
        if not full or not white or not black:
            return None
        return {"full": full, "white": white, "black": black}

    @staticmethod
    def _to_transcript_move(
        move: dict[str, Any],
        *,
        ply: int,
        uci: str | None,
        replay_fen: dict[str, str] | None = None,
    ) -> dict[str, Any]:
        return {
            "ply": ply,
            "color": move.get("color", "white"),
            "question_type": move.get("question_type", "COMMON"),
            "uci": uci,
            "answer": {
                "main": move.get("announcement", ""),
                "capture_square": move.get("capture_square"),
                "captured_piece_announcement": move.get("captured_piece_announcement"),
                "dropped_piece_announcement": move.get("dropped_piece_announcement"),
                "with_can_i": move.get("with_can_i"),
                "can_i_notice": move.get("can_i_notice"),
                "en_passant_announced": move.get("en_passant_announced"),
                "promotion_announced": move.get("promotion_announced"),
                "special": move.get("special_announcement"),
                "checks": public_check_directions(move.get("checks")),
                "next_turn_pawn_tries": move.get("next_turn_pawn_tries"),
                "next_turn_has_pawn_capture": move.get("next_turn_has_pawn_capture"),
                "next_turn_pawn_try_squares": move.get("next_turn_pawn_try_squares"),
            },
            "move_done": bool(move.get("move_done", False)),
            "timestamp": GameService._wire_timestamp(move.get("timestamp")),
            "replay_fen": replay_fen,
        }

    @classmethod
    def _replay_transcript(cls, moves: list[dict[str, Any]]) -> list[dict[str, Any]]:
        # Most games already store all three positions. Reconstruct older rows only when needed.
        fallback = cls._build_replay_fens(moves) if any(not m.get("replay_fen") for m in moves) else []
        return [
            cls._to_transcript_move(
                move, ply=index + 1, uci=move.get("uci"), replay_fen=move.get("replay_fen") or fallback[index]
            )
            for index, move in enumerate(moves)
        ]

    async def get_recent_completed_games(self, *, limit: int = 10) -> RecentGamesResponse:
        bounded = max(1, min(limit, 50))
        if self._archives is None:
            return RecentGamesResponse(games=[])

        cursor = self._archives.find({"state": "completed"}).sort("updated_at", -1).limit(bounded)
        items: list[RecentGameItem] = []
        async for doc in cursor:
            black_player = doc.get("black")
            if not black_player:
                continue
            items.append(
                RecentGameItem(
                    game_id=str(doc["_id"]),
                    game_code=doc["game_code"],
                    rule_variant=doc.get("rule_variant", "berkeley_any"),
                    white={
                        "username": doc["white"]["username"],
                        "connected": doc["white"].get("connected", True),
                        "role": doc["white"].get("role", "user"),
                    },
                    black={
                        "username": black_player["username"],
                        "connected": black_player.get("connected", True),
                        "role": black_player.get("role", "user"),
                    },
                    result=doc.get("result"),
                    completed_at=doc.get("updated_at", doc.get("created_at")),
                )
            )
        return RecentGamesResponse(games=items)

    async def get_lobby_stats(self) -> LobbyStatsResponse:
        now = self.utcnow()
        last_hour = now - timedelta(hours=1)
        last_day = now - timedelta(hours=24)

        active_games_now = await self._count_documents(self._checkpoints, {"state": "active"})
        completed_source = self._archives if self._archives is not None else self._checkpoints
        completed_total = (
            await self._estimated_document_count(completed_source)
            if self._archives is not None
            else await self._count_documents(completed_source, {"state": "completed"})
        )
        completed_last_hour = await self._count_documents(
            completed_source,
            {"state": "completed", "updated_at": {"$gte": last_hour}},
        )
        completed_last_24_hours = await self._count_documents(
            completed_source,
            {"state": "completed", "updated_at": {"$gte": last_day}},
        )

        return LobbyStatsResponse(
            active_games_now=active_games_now,
            completed_last_hour=completed_last_hour,
            completed_last_24_hours=completed_last_24_hours,
            completed_total=completed_total,
        )

    @staticmethod
    def utcnow() -> datetime:
        now = datetime.now(UTC)
        return now.replace(microsecond=now.microsecond // 1000 * 1000)

    @staticmethod
    def _creator_color(requested: Literal["white", "black", "random"], rng: Any | None) -> PlayerColor:
        if requested in ("white", "black"):
            return requested
        if rng is not None and hasattr(rng, "choice"):
            return rng.choice(["white", "black"])

        import random

        return random.choice(["white", "black"])

    @staticmethod
    def _id_query(game_id: str) -> ObjectId:
        try:
            return ObjectId(game_id)
        except Exception as exc:  # noqa: BLE001
            raise GameNotFoundError() from exc

    async def _resolve_game_object_id_from_collection(self, collection: Any, game_ref: str) -> ObjectId:
        try:
            return self._id_query(game_ref)
        except GameNotFoundError:
            normalized = str(game_ref).strip().upper()
            if not normalized:
                raise
            game = await collection.find_one({"game_code": normalized}, {"_id": 1})
            if game is None:
                raise GameNotFoundError()
            return game["_id"]

    async def _resolve_live_game_object_id(self, game_ref: str) -> ObjectId:
        return await self._resolve_game_object_id_from_collection(self._checkpoints, game_ref)

    async def _resolve_archived_game_object_id(self, game_ref: str) -> ObjectId:
        if self._archives is None:
            raise GameNotFoundError()
        return await self._resolve_game_object_id_from_collection(self._archives, game_ref)

    async def _public_player(
        self,
        player: dict[str, Any] | None,
        *,
        user_doc_cache: dict[str, dict[str, Any] | None] | None = None,
    ) -> dict[str, Any] | None:
        if not player:
            return None
        elo = player.get("elo")
        stats = normalize_user_stats_payload(player.get("stats"))
        ratings = stats.get("ratings", {})
        if not isinstance(elo, int):
            elo = int(stats.get("elo", 1200))
        user_id = player.get("user_id")
        if user_id:
            cache_key = str(user_id)
            if user_doc_cache is not None and cache_key in user_doc_cache:
                user_doc = user_doc_cache[cache_key]
            else:
                user_doc = await self._find_user_doc(cache_key)
                if user_doc_cache is not None:
                    user_doc_cache[cache_key] = user_doc
            if user_doc is not None:
                user_stats = normalize_user_stats_payload(user_doc.get("stats"))
                ratings = user_stats.get("ratings", ratings)
                elo = int(user_stats.get("elo", elo))
        return {
            "username": player["username"],
            "connected": player.get("connected", True),
            "role": player.get("role", "user"),
            "elo": elo,
            "ratings": ratings,
        }

    async def _to_metadata(
        self,
        doc: dict[str, Any],
        *,
        user_doc_cache: dict[str, dict[str, Any] | None] | None = None,
    ) -> GameMetadataResponse:
        return GameMetadataResponse.model_validate(
            {
                "game_id": str(doc["_id"]),
                "game_code": doc["game_code"],
                "rule_variant": doc["rule_variant"],
                "state": doc["state"],
                "opponent_type": doc.get("opponent_type", "human"),
                "white": await self._public_player(doc.get("white"), user_doc_cache=user_doc_cache),
                "black": await self._public_player(doc.get("black"), user_doc_cache=user_doc_cache),
                "turn": doc.get("turn"),
                "move_number": doc.get("move_number", 1),
                "created_at": self._wire_timestamp(doc["created_at"]),
                "updated_at": self._wire_timestamp(self._public_updated_at(doc)),
                "result": self._normalized_result(result=doc.get("result"), moves=doc.get("moves")),
                "rating_snapshot": doc.get("rating_snapshot"),
            }
        )

    @staticmethod
    def _player_color_for_user(game: dict[str, Any], user_id: str) -> PlayerColor | None:
        white = game.get("white") or {}
        black = game.get("black") or {}
        if white.get("user_id") == user_id:
            return "white"
        if black.get("user_id") == user_id:
            return "black"
        return None

    @staticmethod
    def _final_result_from_special(special_announcement: str | None) -> dict[str, Any] | None:
        if special_announcement == "CHECKMATE_WHITE_WINS":
            return {"winner": "white", "reason": "checkmate"}
        if special_announcement == "CHECKMATE_BLACK_WINS":
            return {"winner": "black", "reason": "checkmate"}
        if special_announcement == "DRAW_STALEMATE":
            return {"winner": None, "reason": "stalemate"}
        if special_announcement == "STALEMATE_WHITE_WINS":
            return {"winner": "white", "reason": "stalemate"}
        if special_announcement == "STALEMATE_BLACK_WINS":
            return {"winner": "black", "reason": "stalemate"}
        if special_announcement == "DRAW_INSUFFICIENT":
            return {"winner": None, "reason": "insufficient"}
        if special_announcement == "DRAW_TOOMANYREVERSIBLEMOVES":
            return {"winner": None, "reason": "too_many_reversible_moves"}
        return None

    @classmethod
    def _normalized_result(
        cls, *, result: dict[str, Any] | None, moves: list[dict[str, Any]] | None = None
    ) -> dict[str, Any] | None:
        if isinstance(result, dict) and result.get("reason"):
            return result

        for move in reversed(moves or []):
            special = move.get("special_announcement")
            if not isinstance(special, str):
                continue
            derived = cls._final_result_from_special(special)
            if derived is None:
                continue
            if isinstance(result, dict) and "winner" in result:
                derived["winner"] = result.get("winner")
            return derived

        return result if isinstance(result, dict) else None

    def _load_or_bootstrap_engine(self, game: dict[str, Any]) -> Any:
        state = game.get("engine_state")
        if state:
            engine = deserialize_game_state(state)
        else:
            engine = create_new_game(rule_variant=game.get("rule_variant", "berkeley_any"))
        self._repair_forced_pawn_capture_state(game=game, engine=engine)
        return engine

    @staticmethod
    def _repair_forced_pawn_capture_state(*, game: dict[str, Any], engine: Any) -> None:
        if game.get("state") != "active" or not getattr(engine, "must_use_pawns", False):
            return

        moves = game.get("moves", [])
        if not moves:
            return

        last_move = moves[-1]
        if (
            last_move.get("question_type") != "ASK_ANY"
            or last_move.get("announcement") != "HAS_ANY"
            or bool(last_move.get("move_done"))
        ):
            return

        pawn_capture_factory = getattr(engine, "_generate_possible_pawn_captures", None) or getattr(
            engine, "_generate_posible_pawn_captures", None
        )
        if pawn_capture_factory is None:
            return

        prepare_players_board = getattr(engine, "_prepare_players_board", None)
        if prepare_players_board is not None:
            prepare_players_board()
        repaired_moves = list(pawn_capture_factory())
        if repaired_moves:
            engine._possible_to_ask = repaired_moves  # noqa: SLF001

    @staticmethod
    def _stored_scoresheets(game: dict[str, Any], engine: Any | None = None) -> dict[str, dict[str, Any]]:
        def _scoresheet_has_entries(sheet: dict[str, Any]) -> bool:
            return bool(sheet.get("moves_own") or sheet.get("moves_opponent") or int(sheet.get("last_move_number", 0)) > 0)

        engine_state = game.get("engine_state")
        stored_from_engine = extract_stored_scoresheets(engine_state)
        if stored_from_engine is not None:
            white = stored_from_engine["white"]
            black = stored_from_engine["black"]
            if not game.get("moves") or _scoresheet_has_entries(white) or _scoresheet_has_entries(black):
                return stored_from_engine
        moves = game.get("moves", [])
        if moves:
            return reconstruct_scoresheets_from_moves(moves, rule_variant=game.get("rule_variant"))
        if engine is not None:
            return serialize_engine_scoresheets(engine)
        return reconstruct_scoresheets_from_moves(moves)

    def _active_time_control(self, *, game: dict[str, Any], now: datetime) -> dict[str, Any]:
        time_control = game.get("time_control")
        if isinstance(time_control, dict):
            return time_control
        return self._clock.default_time_control(now=now, active_color=self._clock_active_color_for_game(game))

    @staticmethod
    def _clock_active_color_for_game(game: dict[str, Any]) -> PlayerColor | None:
        if game.get("state") != "active":
            return None
        try:
            move_number = int(game.get("move_number", 1) or 1)
        except (TypeError, ValueError):
            move_number = 1
        if move_number <= 1:
            return None
        turn = game.get("turn")
        return turn if turn in ("white", "black") else None

    async def _adjudicate_timeout_if_needed(self, *, game: dict[str, Any], now: datetime) -> dict[str, Any]:
        if game.get("state") != "active":
            return game

        time_control = self._active_time_control(game=game, now=now)
        timeout = self._clock.check_timeout(time_control=time_control, now=self.receipts.cutoff(game, now))
        if timeout is None:
            return game

        projected = timeout["clock"]
        updated = await self._checkpoints.find_one_and_update(
            {"_id": game["_id"], "state": "active", "play_checkpoint": game.get("play_checkpoint")},
            {
                "$set": {
                    "state": "completed",
                    "play_checkpoint": ObjectId(),
                    "turn": None,
                    "result": {"winner": timeout["winner"], "reason": timeout.get("reason", "timeout")},
                    "time_control": {
                        "base": float(time_control.get("base", ClockService.RAPID_BASE_SECONDS)),
                        "increment": float(time_control.get("increment", ClockService.RAPID_INCREMENT_SECONDS)),
                        "white_remaining": projected["white_remaining"],
                        "black_remaining": projected["black_remaining"],
                        "active_color": None,
                        "last_updated_at": now,
                    },
                    "updated_at": now,
                }
            },
            return_document=ReturnDocument.AFTER,
        )
        return await self._finalize_completed_game(updated) if updated is not None else game

    async def _load_bot(self, bot_id: str) -> dict[str, Any]:
        if self._users is None:
            raise GameValidationError(code="BOT_UNAVAILABLE", message="Bot support is unavailable")
        try:
            oid = ObjectId(bot_id)
        except Exception as exc:
            raise GameValidationError(code="BOT_NOT_FOUND", message="Selected bot was not found") from exc
        bot = await self._users.find_one({"_id": oid, "role": "bot", "status": "active"})
        if bot is None:
            raise GameValidationError(code="BOT_NOT_FOUND", message="Selected bot was not found")
        if not BotService.bot_can_start_games(bot, now=self.utcnow()):
            raise GameValidationError(code="BOT_UNAVAILABLE", message="Selected bot is temporarily unavailable")
        return bot

    @staticmethod
    def _bot_supported_rule_variants(bot: dict[str, Any]) -> list[str]:
        profile = bot.get("bot_profile") or {}
        return supported_rule_variants_for_bot(str(bot.get("username") or ""), profile.get("supported_rule_variants"))

    async def _bot_doc_for_player(self, player: dict[str, Any]) -> dict[str, Any]:
        user_id = str(player.get("user_id") or "")
        loaded = await self._find_user_doc(user_id)
        if loaded is not None:
            return loaded
        return {"_id": user_id, "username": player.get("username"), "role": "bot", "bot_profile": {}}

    async def _active_bot_doc(self, user_id: str) -> dict[str, Any] | None:
        bot = await self._find_user_doc(user_id)
        if bot is None or bot.get("role") != "bot" or bot.get("status") != "active":
            return None
        return bot

    @staticmethod
    def _llm_bot_limit_payload(
        *,
        bot: dict[str, Any],
        viewer_role: str,
        viewer_llm_bot_tier: str | None,
    ) -> dict[str, Any]:
        tier = normalize_llm_bot_tier(viewer_llm_bot_tier, role=viewer_role)
        required_tier = bot_required_tier_for_document(bot)
        if not tier_allows_bot(tier, required_tier):
            code = "LLM_BOT_TIER_REQUIRED" if is_llm_bot_document(bot) else "BOT_TIER_REQUIRED"
            raise GameForbiddenError(code=code, message="Your current tier does not include this bot")

        if not is_llm_bot_document(bot):
            return {}

        return {
            "llm_bot_tier": tier,
            "llm_bot_ply_limit": llm_bot_ply_limit_for_tier(tier),
            "llm_bot_user_id": str(bot.get("_id") or ""),
        }

    @staticmethod
    def _stored_llm_bot_ply_limit(game: dict[str, Any]) -> int | None:
        raw = game.get("llm_bot_ply_limit")
        if raw is None:
            return None
        try:
            limit = int(raw)
        except (TypeError, ValueError):
            return None
        return limit if limit > 0 else None

    @classmethod
    def _stored_llm_bot_ply_limit_for_color(cls, game: dict[str, Any], color: str) -> int | None:
        limits = game.get("llm_bot_ply_limits")
        if isinstance(limits, dict):
            raw = limits.get(color)
            if raw is not None:
                try:
                    limit = int(raw)
                except (TypeError, ValueError):
                    return None
                return limit if limit > 0 else None
        return cls._stored_llm_bot_ply_limit(game)

    @staticmethod
    def _stored_llm_bot_turn_limit(game: dict[str, Any]) -> int | None:
        raw = game.get("llm_bot_turn_limit")
        if raw is None:
            return None
        try:
            limit = int(raw)
        except (TypeError, ValueError):
            return None
        return limit if limit > 0 else None

    @classmethod
    def _stored_llm_bot_turn_limit_for_color(cls, game: dict[str, Any], color: str) -> int | None:
        limits = game.get("llm_bot_turn_limits")
        if isinstance(limits, dict):
            raw = limits.get(color)
            if raw is not None:
                try:
                    limit = int(raw)
                except (TypeError, ValueError):
                    return None
                return limit if limit > 0 else None

        return cls._stored_llm_bot_turn_limit(game)

    @staticmethod
    def _has_per_color_llm_bot_turn_limits(game: dict[str, Any]) -> bool:
        limits = game.get("llm_bot_turn_limits")
        return isinstance(limits, dict) and bool(limits)

    def _visible_llm_bot_ply_limit(self, *, game: dict[str, Any], viewer_color: str) -> int | None:
        if "tournament_id" not in game and (
            self._is_human_involved_game(game) or self._has_per_color_llm_bot_turn_limits(game)
        ):
            return None

        player = game.get(viewer_color) if isinstance(game.get(viewer_color), dict) else None
        if not player or player.get("role") != "bot":
            return None
        return self._stored_llm_bot_ply_limit_for_color(game, viewer_color)

    def _visible_llm_bot_turn_limit(self, *, game: dict[str, Any], viewer_color: str) -> int | None:
        if self._is_human_involved_game(game):
            return None

        player = game.get(viewer_color) if isinstance(game.get(viewer_color), dict) else None
        if not player or player.get("role") != "bot":
            return None
        return self._stored_llm_bot_turn_limit_for_color(game, viewer_color)

    def _sample_bot_vs_bot_llm_turn_limit(self) -> int:
        if self._rng is not None and hasattr(self._rng, "randint"):
            return int(self._rng.randint(BOT_VS_BOT_LLM_TURN_LIMIT_MIN, BOT_VS_BOT_LLM_TURN_LIMIT_MAX))
        return random.randint(BOT_VS_BOT_LLM_TURN_LIMIT_MIN, BOT_VS_BOT_LLM_TURN_LIMIT_MAX)

    def _sample_distinct_bot_vs_bot_llm_turn_limits(self, count: int) -> list[int]:
        limits: list[int] = []
        attempts = 0
        while len(limits) < count:
            limit = self._sample_bot_vs_bot_llm_turn_limit()
            attempts += 1
            if count <= 1 or limit not in limits:
                limits.append(limit)
                continue
            if attempts < 16:
                continue

            span = BOT_VS_BOT_LLM_TURN_LIMIT_MAX - BOT_VS_BOT_LLM_TURN_LIMIT_MIN + 1
            fallback = BOT_VS_BOT_LLM_TURN_LIMIT_MIN + ((limit - BOT_VS_BOT_LLM_TURN_LIMIT_MIN + 1) % span)
            while fallback in limits:
                fallback = BOT_VS_BOT_LLM_TURN_LIMIT_MIN + ((fallback - BOT_VS_BOT_LLM_TURN_LIMIT_MIN + 1) % span)
            limits.append(fallback)
        return limits

    async def _bot_vs_bot_llm_limit_payload(
        self,
        *,
        white: dict[str, Any],
        black: dict[str, Any],
    ) -> dict[str, Any]:
        llm_bot_colors: list[PlayerColor] = []
        for color, player in (("white", white), ("black", black)):
            if player.get("role") != "bot":
                continue
            if is_llm_bot_document(await self._bot_doc_for_player(player)):
                llm_bot_colors.append(color)

        if not llm_bot_colors:
            return {}

        sampled_limits = self._sample_distinct_bot_vs_bot_llm_turn_limits(len(llm_bot_colors))
        return {"llm_bot_turn_limits": dict(zip(llm_bot_colors, sampled_limits, strict=True))}

    def _apply_llm_bot_turn_limit_locked(self, *, game: dict[str, Any], now: datetime) -> bool:
        if game.get("state") != "active":
            return False

        if "tournament_id" not in game and self._is_human_involved_game(game):
            return False

        turn = game.get("turn")
        if turn not in ("white", "black"):
            return False

        if "tournament_id" in game:
            limit = self._stored_llm_bot_ply_limit_for_color(game, turn)
            progress = int(game.get("move_number", 1)) - 1
        else:
            limit = self._stored_llm_bot_turn_limit_for_color(game, turn)
            progress = self._completed_turn_count(game)
        if limit is None or progress < limit:
            return False

        player = game.get(turn) if isinstance(game.get(turn), dict) else None
        if not player or player.get("role") != "bot":
            return False

        llm_bot_user_id = str(game.get("llm_bot_user_id") or "")
        if (
            not self._has_per_color_llm_bot_turn_limits(game)
            and llm_bot_user_id
            and str(player.get("user_id") or "") != llm_bot_user_id
        ):
            return False

        winner: PlayerColor = "black" if turn == "white" else "white"
        time_control = dict(self._active_time_control(game=game, now=now))
        time_control["active_color"] = None
        game["state"] = "completed"
        game["turn"] = None
        game["result"] = {"winner": winner, "reason": "resignation"}
        game["time_control"] = time_control
        game["updated_at"] = now
        return True

    @staticmethod
    def _player_embed(*, user_id: str, username: str, role: str = "user") -> dict[str, Any]:
        return {"user_id": user_id, "username": username, "connected": True, "role": role}

    @staticmethod
    def _normalize_utc_datetime(value: datetime | None) -> datetime | None:
        if not isinstance(value, datetime):
            return None
        if value.tzinfo is None:
            return value.replace(tzinfo=UTC)
        return value.astimezone(UTC)

    @classmethod
    def _is_waiting_game_expired(cls, *, game: dict[str, Any], now: datetime) -> bool:
        if game.get("state") != "waiting":
            return False
        expires_at = cls._normalize_utc_datetime(game.get("expires_at"))
        return isinstance(expires_at, datetime) and expires_at <= now

    @classmethod
    def _is_pre_start_active_game_expired(cls, *, game: dict[str, Any], now: datetime) -> bool:
        if game.get("state") != "active":
            return False
        updated_at = cls._normalize_utc_datetime(game.get("updated_at")) or cls._normalize_utc_datetime(game.get("created_at"))
        if updated_at is None or updated_at > now - PRE_START_ACTIVE_GAME_TTL:
            return False
        time_control = game.get("time_control") if isinstance(game.get("time_control"), dict) else {}
        if time_control.get("active_color") in ("white", "black"):
            return False
        return not cls._has_completed_move(game)

    @staticmethod
    def _has_completed_move(game: dict[str, Any]) -> bool:
        moves = game.get("moves")
        if isinstance(moves, list) and any(isinstance(move, dict) and move.get("move_done") is True for move in moves):
            return True
        try:
            return int(game.get("move_number", 1) or 1) > 1
        except (TypeError, ValueError):
            return False

    async def _delete_waiting_game_document(self, *, game_id: ObjectId) -> bool:
        if hasattr(self._checkpoints, "delete_one"):
            result = await self._checkpoints.delete_one({"_id": game_id, "state": "waiting"})
            if self.tournaments and result.deleted_count:
                await self.tournaments.db.play_codes.delete_one({"owner": game_id})
            return bool(result.deleted_count)

        docs = getattr(self._checkpoints, "docs", None)
        if isinstance(docs, list):
            for index, doc in enumerate(docs):
                if doc.get("_id") == game_id and doc.get("state") == "waiting":
                    docs.pop(index)
                    return True
        return False

    async def _delete_pre_start_active_game_document(self, *, game_id: ObjectId, cutoff: datetime) -> bool:
        query = {
            "_id": game_id,
            "state": "active",
            "move_number": {"$lte": 1},
            "updated_at": {"$lte": cutoff},
            "time_control.active_color": None,
        }
        if hasattr(self._checkpoints, "delete_one"):
            result = await self._checkpoints.delete_one(query)
            if self.tournaments and result.deleted_count:
                await self.tournaments.db.play_codes.delete_one({"owner": game_id})
            return bool(getattr(result, "deleted_count", 0))

        docs = getattr(self._checkpoints, "docs", None)
        if isinstance(docs, list):
            for index, doc in enumerate(docs):
                if not self._matches_pre_start_delete_query(doc=doc, query=query):
                    continue
                docs.pop(index)
                return True
        return False

    @classmethod
    def _matches_pre_start_delete_query(cls, *, doc: dict[str, Any], query: dict[str, Any]) -> bool:
        if doc.get("_id") != query["_id"] or doc.get("state") != "active":
            return False
        try:
            if int(doc.get("move_number", 1) or 1) > 1:
                return False
        except (TypeError, ValueError):
            return False
        updated_at = cls._normalize_utc_datetime(doc.get("updated_at"))
        cutoff = cls._normalize_utc_datetime(query["updated_at"]["$lte"])
        time_control = doc.get("time_control") if isinstance(doc.get("time_control"), dict) else {}
        return (
            updated_at is not None and cutoff is not None and updated_at <= cutoff and time_control.get("active_color") is None
        )

    async def _find_waiting_game_for_creator(self, *, user_id: str) -> dict[str, Any] | None:
        waiting = await self._checkpoints.find_one({"state": "waiting", "white.user_id": user_id})
        if waiting is None:
            waiting = await self._checkpoints.find_one({"state": "waiting", "black.user_id": user_id})
        if waiting is None:
            return None
        now = self.utcnow()
        if self._is_waiting_game_expired(game=waiting, now=now):
            game_id = waiting.get("_id")
            if isinstance(game_id, ObjectId):
                await self._delete_waiting_game_document(game_id=game_id)
                await self._evict_cached_game(game_id)
            return None
        return waiting

    @staticmethod
    def _creator_player(game: dict[str, Any]) -> dict[str, Any] | None:
        creator_color: PlayerColor = game.get("creator_color", "white")
        return game.get(creator_color)

    async def _set_bot_join_cooldown(self, *, user_id: str, now: datetime) -> None:
        if self._users is None:
            return

        update = {"$set": {"bot_profile.last_bot_game_joined_at": now, "updated_at": now}}
        updated = await self._users.find_one_and_update({"_id": user_id}, update, return_document=ReturnDocument.AFTER)
        if updated is not None:
            return

        try:
            oid = ObjectId(user_id)
        except Exception:
            return
        await self._users.find_one_and_update({"_id": oid}, update, return_document=ReturnDocument.AFTER)

    async def _enforce_bot_join_rules(self, *, user_id: str, game: dict[str, Any], now: datetime) -> None:
        creator = self._creator_player(game)
        if creator is None:
            raise GameConflictError(code="GAME_NOT_JOINABLE", message="Game creator is missing")
        if creator["user_id"] == user_id:
            raise GameConflictError(code="CANNOT_JOIN_OWN_GAME", message="Cannot join your own game")

        if creator.get("role") != "bot":
            raise GameForbiddenError(code="FORBIDDEN", message="Bots cannot join human-created lobby games")

        bot_user = await self._active_bot_doc(user_id)
        if bot_user is None:
            raise GameForbiddenError(code="BOT_INACTIVE", message="Bot account is not active")

        last_joined = self._normalize_utc_datetime((bot_user.get("bot_profile") or {}).get("last_bot_game_joined_at"))
        if isinstance(last_joined, datetime):
            seconds_since = (now - last_joined).total_seconds()
            if seconds_since < 60:
                raise GameConflictError(
                    code="BOT_JOIN_COOLDOWN",
                    message="Bots can only join another bot's lobby game once per minute",
                )

    async def create_game(
        self,
        *,
        user_id: str,
        username: str,
        request: CreateGameRequest,
        role: str = "user",
        llm_bot_tier: LlmBotTier | None = None,
        attribution: dict[str, Any] | None = None,
    ) -> CreateGameResponse:
        color = self._creator_color(request.play_as, self._rng)
        now = self.utcnow()
        code = await generate_game_code(SimpleNamespace(games=self._games, game_archives=self._archives))

        if role == "bot":
            if await self._active_bot_doc(user_id) is None:
                raise GameForbiddenError(code="BOT_INACTIVE", message="Bot account is not active")
            if request.opponent_type != "human":
                raise GameValidationError(
                    code="BOT_CREATE_REQUIRES_HUMAN_OPPONENT", message="Bots can only create open lobby games"
                )
            waiting = await self._find_waiting_game_for_creator(user_id=user_id)
            if waiting is not None:
                raise GameConflictError(
                    code="BOT_ALREADY_HAS_OPEN_GAME", message="A bot can only have one open lobby game at a time"
                )

        creator = self._player_embed(user_id=user_id, username=username, role=role)
        white_player = creator if color == "white" else None
        black_player = creator if color == "black" else None
        document: dict[str, Any] = {
            "game_code": code,
            "rule_variant": request.rule_variant,
            "creator_color": color,
            "opponent_type": request.opponent_type,
            "selected_bot_id": request.bot_id,
            "white": white_player,
            "black": black_player,
            "state": "waiting",
            "turn": None,
            "move_number": 1,
            "created_at": now,
            **self._shared_update_timestamps(request.rule_variant, now),
            "expires_at": now + WAITING_GAME_TTL,
        }
        if attribution is not None:
            document["attribution"] = dict(attribution)

        bot_payload: dict[str, str] | None = None
        state: Literal["waiting", "active"] = "waiting"
        game_url: str | None = None

        if request.opponent_type == "bot":
            bot = await self._load_bot(request.bot_id or "")
            if request.rule_variant not in self._bot_supported_rule_variants(bot):
                raise GameValidationError(
                    code="BOT_RULE_VARIANT_UNSUPPORTED", message="Selected bot does not support that ruleset"
                )
            document.update(self._llm_bot_limit_payload(bot=bot, viewer_role=role, viewer_llm_bot_tier=llm_bot_tier))
            bot_player = self._player_embed(user_id=str(bot["_id"]), username=bot["username"], role="bot")
            if color == "white":
                document["white"] = creator
                document["black"] = bot_player
            else:
                document["white"] = bot_player
                document["black"] = creator
            engine = create_new_game(rule_variant=request.rule_variant)
            document.update(
                {
                    "state": "active",
                    "turn": "white",
                    "engine_state": serialize_game_state(engine),
                    "moves": [],
                    "time_control": self._clock.seated(now),
                    "expires_at": None,
                }
            )
            state = "active"
            bot_payload = {"bot_id": str(bot["_id"]), "username": bot["username"]}

        document["play_checkpoint"] = ObjectId()
        if self.tournaments:
            result = await self.tournaments.insert_ordinary(document)
            code = document["game_code"]
        else:
            result = await self._checkpoints.insert_one(document)
        document["_id"] = result.inserted_id
        if state == "active":
            await self._prime_cache(document, persisted=True)
        logger.info(
            "game_created",
            game_id=str(result.inserted_id),
            user_id=user_id,
            side=color,
            rule_variant=request.rule_variant,
            opponent_type=request.opponent_type,
        )
        if state == "active":
            game_url = f"{self._site_origin}/game/{code}"
        return CreateGameResponse(
            game_id=str(result.inserted_id),
            game_code=code,
            play_as=color,
            rule_variant=request.rule_variant,
            state=state,
            join_url=f"{self._site_origin}/join/{code}",
            game_url=game_url,
            opponent_type=request.opponent_type,
            bot=bot_payload,
        )

    async def join_game(
        self,
        *,
        user_id: str,
        username: str,
        game_code: str,
        role: str = "user",
        llm_bot_tier: LlmBotTier | None = None,
    ) -> JoinGameResponse:
        normalized = game_code.strip().upper()
        query = {"_id": ObjectId(normalized)} if ObjectId.is_valid(normalized) else {"game_code": normalized}
        game = await self._checkpoints.find_one(query)
        if game is None:
            raise GameNotFoundError(f"No game with code {normalized} exists.")

        now = self.utcnow()
        if self._is_waiting_game_expired(game=game, now=now):
            game_id = game.get("_id")
            if isinstance(game_id, ObjectId):
                await self._delete_waiting_game_document(game_id=game_id)
                await self._evict_cached_game(game_id)
            raise GameNotFoundError(f"No game with code {normalized} exists.")

        creator = self._creator_player(game)
        if creator is None:
            raise GameConflictError(code="GAME_NOT_JOINABLE", message="Game creator is missing")
        if creator["user_id"] == user_id:
            raise GameConflictError(code="CANNOT_JOIN_OWN_GAME", message="Cannot join your own game")

        if game.get("opponent_type") == "bot":
            raise GameConflictError(code="GAME_RESERVED_FOR_BOT", message="This game is reserved for its selected bot")

        if game["state"] != "waiting":
            raise GameConflictError(code="GAME_FULL", message="Game is not joinable")

        if role == "bot":
            await self._enforce_bot_join_rules(user_id=user_id, game=game, now=now)

        llm_bot_payload: dict[str, Any] = {}
        if creator.get("role") == "bot":
            creator_bot = await self._active_bot_doc(str(creator["user_id"]))
            if creator_bot is None:
                raise GameValidationError(code="BOT_UNAVAILABLE", message="Game creator bot is not active")
            if role != "bot":
                llm_bot_payload = self._llm_bot_limit_payload(
                    bot=creator_bot,
                    viewer_role=role,
                    viewer_llm_bot_tier=llm_bot_tier,
                )

        creator_color: PlayerColor = game.get("creator_color", "white")
        joiner_color: PlayerColor = "black" if creator_color == "white" else "white"

        joiner = self._player_embed(user_id=user_id, username=username, role=role)
        if creator_color == "white":
            white = creator
            black = joiner
        else:
            white = joiner
            black = creator

        if role == "bot" and creator.get("role") == "bot":
            llm_bot_payload = await self._bot_vs_bot_llm_limit_payload(white=white, black=black)

        engine = create_new_game(rule_variant=game.get("rule_variant", "berkeley_any"))
        seat = self.tournaments.join_ordinary if self.tournaments else self._checkpoints.find_one_and_update
        updated = await seat(
            {"_id": game["_id"], "state": "waiting"},
            {
                "$set": {
                    "white": white,
                    "black": black,
                    "play_checkpoint": ObjectId(),
                    "state": "active",
                    "turn": "white",
                    "engine_state": serialize_game_state(engine),
                    "moves": [],
                    "time_control": self._clock.seated(now),
                    **self._shared_update_timestamps(game.get("rule_variant"), now),
                    "expires_at": None,
                    **llm_bot_payload,
                },
            },
            return_document=ReturnDocument.AFTER,
        )
        if updated is None:
            raise GameConflictError(code="GAME_FULL", message="Game is no longer joinable")

        if role == "bot":
            await self._set_bot_join_cooldown(user_id=user_id, now=now)

        await self._prime_cache(updated, persisted=True)
        await self._publish_game_event(updated, event_type="game_changed")

        logger.info(
            "game_joined", game_id=str(updated["_id"]), user_id=user_id, side=joiner_color, game_code=updated["game_code"]
        )
        return JoinGameResponse(
            game_id=str(updated["_id"]),
            game_code=updated["game_code"],
            play_as=joiner_color,
            rule_variant=updated["rule_variant"],
            state="active",
            game_url=f"{self._site_origin}/game/{updated['game_code']}",
        )

    async def get_open_games(self, *, limit: int = 20) -> OpenGamesResponse:
        bounded = max(1, min(limit, 100))
        now = self.utcnow()
        cursor = self._checkpoints.find({"state": "waiting"}).sort("created_at", -1)
        items: list[OpenGameItem] = []
        async for doc in cursor:
            if self._is_waiting_game_expired(game=doc, now=now):
                continue
            creator_color: PlayerColor = doc.get("creator_color", "white")
            creator = self._creator_player(doc)
            if creator is None:
                continue
            if creator.get("role") == "bot" and await self._active_bot_doc(str(creator["user_id"])) is None:
                continue
            items.append(
                OpenGameItem(
                    game_code=doc["game_code"],
                    rule_variant=doc["rule_variant"],
                    created_by=creator["username"],
                    created_at=doc["created_at"],
                    available_color="black" if creator_color == "white" else "white",
                )
            )
            if len(items) >= bounded:
                break
        return OpenGamesResponse(games=items)

    async def _player_game_list_page(
        self, collection: Any, *, user_id: str, seat: str, limit: int, active_only: bool
    ) -> list[dict[str, Any]]:
        query: dict[str, Any] = {f"{seat}.user_id": user_id}
        if active_only:
            query["state"] = {"$ne": "completed"}
        live = collection is self._games
        # Keep the entry if its final save evicts it while Mongo is finding the page.
        entries_at_start = self._cache.copy() if live else {}
        source = self._checkpoints if live else collection
        fetch_limit = limit
        while True:
            cursor = self._find_with_projection(source, query, GAME_METADATA_PROJECTION).sort("created_at", -1)
            stored = [doc async for doc in cursor.limit(fetch_limit)]
            if not live:
                return stored
            page = []
            for doc in stored:
                oid = doc["_id"]
                entry = self._cache.get(oid, entries_at_start.get(oid))
                if entry is not None and not entry.discarded:
                    if self._player_color_for_user(entry.game, user_id) is None:
                        continue
                    doc = deepcopy({key: entry.game[key] for key in GAME_METADATA_PROJECTION if key in entry.game})
                if active_only and doc["state"] == "completed":
                    continue
                page.append(doc)
                if len(page) == limit:
                    return page
            if len(stored) < fetch_limit:
                return page
            # An ineligible row (e.g. an unsaved completion) occupied a slot on disk.
            fetch_limit *= 2

    async def _get_my_games_from_sources(
        self,
        *,
        user_id: str,
        sources: list[Any],
        limit: int = 20,
        active_only: bool = False,
        include_opponent_id: bool = False,
    ) -> list[GameMetadataResponse]:
        bounded = max(1, min(limit, 100))
        docs_by_key: dict[str, dict[str, Any]] = {}
        for collection in sources:
            for seat in ("white", "black"):
                page = await self._player_game_list_page(
                    collection, user_id=user_id, seat=seat, limit=bounded, active_only=active_only
                )
                for doc in page:
                    game_key = str(doc.get("_id") or doc.get("game_code") or id(doc))
                    previous = docs_by_key.get(game_key)
                    if previous is None or self._metadata_created_at(doc) >= self._metadata_created_at(previous):
                        docs_by_key[game_key] = doc

        out: list[GameMetadataResponse] = []
        user_doc_cache: dict[str, dict[str, Any] | None] = {}
        for doc in sorted(docs_by_key.values(), key=self._metadata_created_at, reverse=True)[:bounded]:
            metadata = await self._to_metadata(doc, user_doc_cache=user_doc_cache)
            if include_opponent_id:
                viewer_color = self._player_color_for_user(doc, user_id)
                opponent = doc.get("black" if viewer_color == "white" else "white") or {}
                if opponent_id := opponent.get("user_id"):
                    metadata = AgentActiveGameMetadataResponse(**metadata.model_dump(), opponent_id=str(opponent_id))
            out.append(metadata)
        return out

    async def get_my_active_games(
        self, *, user_id: str, limit: int = 20, include_opponent_id: bool = False
    ) -> list[GameMetadataResponse]:
        return await self._get_my_games_from_sources(
            user_id=user_id,
            sources=[self._games],
            limit=limit,
            active_only=True,
            include_opponent_id=include_opponent_id,
        )

    async def get_my_archived_games(self, *, user_id: str, limit: int = 20) -> list[GameMetadataResponse]:
        if self._archives is None:
            return []
        return await self._get_my_games_from_sources(user_id=user_id, sources=[self._archives], limit=limit)

    async def get_my_games(self, *, user_id: str, limit: int = 20) -> list[GameMetadataResponse]:
        sources = [self._games]
        if self._archives is not None:
            sources.append(self._archives)
        return await self._get_my_games_from_sources(user_id=user_id, sources=sources, limit=limit)

    async def get_game(self, *, game_id: str) -> GameMetadataResponse:
        game = await self._get_live_or_archived_game_document(game_id=game_id)
        return await self._to_metadata(game)

    def _spectatable(self, game: dict[str, Any]) -> bool:
        now = self.utcnow()
        return (
            game["state"] == "active"
            and not self._is_pre_start_active_game_expired(game=game, now=now)
            and self._clock.check_timeout(time_control=self._active_time_control(game=game, now=now), now=now) is None
        )

    async def public_games(self) -> list[Listing]:
        query = {"state": "active", "spectators.white": "public", "spectators.black": "public"}
        # A list query can span a restriction or completion. Recheck the current
        # committed game instead of copying names from a stale database row.
        result = []
        async for row in self._checkpoints.find(query, {"_id": 1}):
            try:
                game, _ = await self._get_game_for_runtime(game_id=str(row["_id"]))
            except GameNotFoundError:
                continue
            if self._spectatable(game) and effective(game.get("spectators", {})) == "public":
                result.append(listing(game))
        return result

    async def spectator_controls(self, game_id: str, user: UserModel) -> Controls:
        game, entry = await self._get_game_for_runtime(game_id=game_id)
        if not entry or game["state"] != "active" or not self._player_color_for_user(game, user.id):
            raise HTTPException(403, "Only active players can manage spectators.")
        return entry.audience.controls(game.get("spectators", {}))

    async def update_spectators(
        self, game_id: str, user: UserModel, change: Preference | Decision | None,
    ) -> Controls | Notice:
        entry = await self._entry_for_action(game_id)
        async with entry.lock:
            if (
                entry.discarded
                or not self._spectatable(entry.game)
                or not await self._check_unconfirmed_private_save_locked(entry)
            ):
                raise HTTPException(409, "The game has changed. Refresh the game.")
            game = entry.game
            color = self._player_color_for_user(game, user.id)
            follows = False
            if color and user.role != "bot":
                opponent = game["black" if color == "white" else "white"]
                if opponent.get("role") == "bot":
                    bot = await self._find_user_doc(opponent["user_id"])
                    follows = ((bot or {}).get("bot_profile") or {}).get("follow_human_spectators", False)
            policy = deepcopy(game.get("spectators", {}))
            change_policy(policy, color, change, user, follows)
            if policy == game.get("spectators"):
                return entry.audience.controls(policy) if color else Notice(status="pending")
            # Preserve clock anchors, move counters and private scoresheets.
            await self._commit_game_change_locked(entry, {**game, "spectators": policy}, now=self.utcnow())
            entry.audience.notify()
            if color:
                return entry.audience.controls(policy)
            return Notice(status="pending")

    async def watch(self, game_id: str, user: UserModel | None, watch: Watch) -> Position | Notice:
        try:
            game, entry = await self._get_game_for_runtime(game_id=game_id)
        except GameNotFoundError:
            return Notice(status="ended")
        if not entry or not self._spectatable(game):
            return Notice(status="ended")
        if user and self._player_color_for_user(game, user.id):
            return Notice(status="participant")
        status = entry.audience.admit(game.get("spectators", {}), user, watch)
        if status != "live":
            return Notice(status=status)

        # Count individual review attempts independently of the public move
        # number. Only admitted viewers can reach this replay or its cursor.
        if entry.audience.replay is None:
            history = self._review_history_moves(game, spectating=True)
            entry.audience.replay = self._replay_transcript(history), spectator_calls(history)
        moves, calls = entry.audience.replay
        cursor = str(len(moves))

        # Long polls only signal a refresh. The next request reauthenticates
        # before reading a new position, even if a session expired while waiting.
        if watch.cursor == cursor:
            try:
                await asyncio.wait_for(entry.audience.changed.wait(), timeout=WAIT_SECONDS)
            except TimeoutError:
                return Notice(status="unchanged")
            return Notice(status="refresh")
        now = self.utcnow()
        engine = self._load_or_bootstrap_engine(game)
        return Position(
            **listing(game).model_dump(), turn=game["turn"], move_number=game["move_number"], cursor=cursor,
            clock=self._clock.response_clock(time_control=self._active_time_control(game=game, now=now), now=now),
            boards={"full": full_fen(engine), "white": visible_fen(engine, "white"), "black": visible_fen(engine, "black")},
            calls=calls,
            created_at=self._metadata_created_at(game),
            moves=moves,
        )

    async def get_game_public_status(self, *, game_id: str) -> dict[str, str]:
        game = await self._get_live_or_archived_game_document(game_id=game_id)
        return {"game_code": str(game.get("game_code", "")).strip().upper(), "state": game["state"]}

    def _to_transcript_response(self, *, game: dict[str, Any], user_id: str) -> GameTranscriptResponse:
        viewer_color = self._player_color_for_user(game=game, user_id=user_id)
        rule_variant = game.get("rule_variant", "berkeley_any")
        if game.get("state") == "completed":
            transcript_moves = self._replay_transcript(self._review_history_moves(game))
        else:
            if viewer_color is None:
                raise GameForbiddenError(code="FORBIDDEN", message="Only participants can access an active game transcript")
            public_moves = (
                move
                for move in game.get("moves", [])
                if self._should_store_public_history_entry(rule_variant=rule_variant, source=move)
            )
            transcript_moves = [
                self._to_transcript_move(move, ply=ply, uci=move.get("uci") if move.get("color") == viewer_color else None)
                for ply, move in enumerate(public_moves, start=1)
            ]
        return GameTranscriptResponse(
            game_id=str(game["_id"]),
            rule_variant=rule_variant,
            viewer_color=viewer_color,
            moves=transcript_moves,
        )

    def _build_game_state_projection_response(
        self,
        *,
        game: dict[str, Any],
        viewer_color: PlayerColor,
        ply_count: int,
        time_control: dict[str, Any] | None,
        now: datetime,
    ) -> GameStateResponse:
        engine = self._load_or_bootstrap_engine(game)
        stored_scoresheets = self._stored_scoresheets(game, engine)
        viewer_scoresheet = build_viewer_scoresheet(
            viewer_color=viewer_color,
            stored_scoresheet=stored_scoresheets[viewer_color],
            rule_variant=game.get("rule_variant"),
        )
        referee_turns = viewer_scoresheet["turns"]
        return GameStateResponse(
            game_id=str(game["_id"]),
            state=game["state"],
            turn=game.get("turn"),
            move_number=game.get("move_number", 1),
            ply_count=ply_count,
            llm_bot_tier=game.get("llm_bot_tier"),
            llm_bot_ply_limit=self._visible_llm_bot_ply_limit(game=game, viewer_color=viewer_color),
            llm_bot_turn_limit=self._visible_llm_bot_turn_limit(game=game, viewer_color=viewer_color),
            your_color=viewer_color,
            your_fen=project_player_fen(engine=engine, viewer_color=viewer_color, game_state=game["state"]),
            allowed_moves=allowed_moves_for_player(
                engine=engine,
                game_state=game["state"],
                viewer_color=viewer_color,
                turn=game.get("turn"),
            ),
            material_summary=public_material_summary(engine),
            reserve_summary=public_reserve_summary(engine),
            scoresheet=viewer_scoresheet,
            referee_log=build_viewer_referee_log_from_turns(referee_turns),
            referee_turns=referee_turns,
            possible_actions=compute_possible_actions(
                engine=engine,
                game_state=game["state"],
                viewer_color=viewer_color,
                turn=game.get("turn"),
                rule_variant=game.get("rule_variant"),
            ),
            result=game.get("result"),
            clock=self._clock.response_clock(time_control=time_control, now=now),
        )

    def _game_state_response_with_current_clock(
        self,
        response: GameStateResponse,
        *,
        time_control: dict[str, Any] | None,
        now: datetime,
    ) -> GameStateResponse:
        clock = self._clock.response_clock(time_control=time_control, now=now)
        if not isinstance(clock, ClockState):
            clock = ClockState.model_validate(clock)
        return response.model_copy(update={"clock": clock})

    def _project_game_state_response(
        self,
        *,
        game: dict[str, Any],
        entry: CachedGameEntry | None,
        viewer_color: PlayerColor,
        time_control: dict[str, Any],
        now: datetime,
    ) -> GameStateResponse:
        cached = entry.state_projection_cache.get(viewer_color) if entry is not None else None
        if cached is None:
            ply_count = self._ply_count(game)
            if entry is not None and game["state"] == "active":
                # New writes append only public rows. The offset records
                # hidden rows retained for recovery from older snapshots.
                ply_count -= entry.nonpublic_ply_count
            cached = self._build_game_state_projection_response(
                game=game,
                viewer_color=viewer_color,
                ply_count=ply_count,
                time_control=time_control,
                now=now,
            )
            if entry is not None:
                entry.state_projection_cache[viewer_color] = cached
            return cached
        return self._game_state_response_with_current_clock(cached, time_control=time_control, now=now)

    async def get_game_state(self, *, game_id: str, user_id: str) -> GameStateResponse:
        changed = False
        while True:
            game, entry, archived = await self._get_game_for_state(game_id=game_id)
            now = self.utcnow()
            time_control = self._active_time_control(game=game, now=now)
            if entry is None:
                break
            if (
                not entry.discarded
                and game.get("state") == "active"
                and self._is_human_involved_game(game)
                and (
                    entry.unconfirmed_private_save is None
                    or self._player_color_for_user(game, user_id) != entry.unconfirmed_private_save[0]
                )
                and self._clock.check_timeout(time_control=time_control, now=self.receipts.cutoff(game, now)) is None
            ):
                # There is no await from selecting the committed game through
                # reading or rebuilding its projection for this seat.
                break
            async with entry.lock:
                if entry.discarded:
                    continue
                if not await self._check_unconfirmed_private_save_locked(entry):
                    continue
                game = entry.game
                time_control = self._active_time_control(game=game, now=now)
                timeout = (
                    self._clock.check_timeout(time_control=time_control, now=self.receipts.cutoff(game, now))
                    if game.get("state") == "active"
                    else None
                )
                if timeout is not None:
                    await self._commit_timeout_locked(entry, timeout, now=now)
                    changed = True
                elif self._apply_llm_bot_turn_limit_locked(game=(candidate := dict(game)), now=now):
                    await self._commit_game_change_locked(entry, candidate, now=now, reason="llm-bot-turn-limit")
                    changed = True
                game = entry.game
                if changed:
                    time_control = self._active_time_control(game=game, now=now)
            break
        if entry is None and not archived:
            if game.get("state") == "completed":
                # Finish any interrupted archival without announcing the action again.
                game = await self._finalize_completed_game(game)
            else:
                game = await self._adjudicate_timeout_if_needed(game=game, now=now)
                changed = game.get("state") == "completed"
            time_control = self._active_time_control(game=game, now=now)

        if changed:
            await self._publish_game_event(game, event_type="game_changed")
            entry = None
        if (game.get("result") or {}).get("reason") == "opening":
            raise GameNotFoundError("Opening deadline missed. Game canceled.")

        color = self._player_color_for_user(game, user_id)
        if color is None:
            raise GameForbiddenError(code="FORBIDDEN", message="Only participants can access this game state")
        return self._project_game_state_response(
            game=game, entry=entry, viewer_color=color, time_control=time_control, now=now
        )

    @classmethod
    def _stored_move(
        cls, *, ply: int, color: PlayerColor, uci: str | None, outcome: dict[str, Any], now: datetime
    ) -> dict[str, Any]:
        return {
            "ply": ply,
            "color": color,
            "question_type": "ASK_ANY" if uci is None else "COMMON",
            "uci": uci,
            "announcement": outcome["announcement"],
            "checks": outcome.get("checks", []),
            "move_done": outcome["move_done"],
            "timestamp": now,
            "replay_fen": cls._outcome_replay_fen(outcome),
            **{key: outcome[key] for key in OPTIONAL_MOVE_ANNOUNCEMENTS if outcome.get(key) is not None},
        }

    @staticmethod
    def _action_reply(
        game: dict[str, Any], outcome: dict[str, Any], game_over: bool, clock_payload: dict[str, Any]
    ) -> dict[str, Any]:
        return {
            "move_done": outcome["move_done"],
            "announcement": outcome["announcement"],
            "special_announcement": outcome["special_announcement"],
            "checks": outcome.get("checks", []),
            "capture_square": outcome["capture_square"],
            "captured_piece_announcement": outcome.get("captured_piece_announcement"),
            "dropped_piece_announcement": outcome.get("dropped_piece_announcement"),
            "with_can_i": outcome.get("with_can_i"),
            "can_i_notice": outcome.get("can_i_notice"),
            "en_passant_announced": outcome.get("en_passant_announced"),
            "promotion_announced": outcome.get("promotion_announced"),
            "next_turn_pawn_tries": outcome.get("next_turn_pawn_tries"),
            "next_turn_has_pawn_capture": outcome.get("next_turn_has_pawn_capture"),
            "next_turn_pawn_try_squares": outcome.get("next_turn_pawn_try_squares"),
            "turn": game.get("turn"),
            "game_over": game_over,
            "clock": clock_payload,
        }

    async def _commit_game_change_locked(
        self, entry: CachedGameEntry, game: dict[str, Any], *, now: datetime,
        private_to: PlayerColor | None = None, reason: str = "completion",
    ) -> None:
        # Until the journal acknowledges this replacement, even lock-free readers
        # (lobby and SSE handshakes) must see the preceding, immutable document.
        durable = (
            self._is_human_involved_game(game)
            or bool(game.get("action_receipts"))
            or "spectators" in game
            or "tournament_id" in game
            or "opening_deadline" in (entry.game.get("time_control") or {})
        )
        if durable:
            previous = entry.game.get("play_checkpoint")
            checkpoint = ObjectId()
            game["play_checkpoint"] = checkpoint
            try:
                confirmed = await self._replace_game_if_current(game, "active", previous)
            except (Exception, asyncio.CancelledError):
                if private_to is None:
                    await self._discard_entry_locked(entry)
                else:
                    # The other seat's committed view survives either outcome
                    # of this acknowledgement, including a lost reply.
                    entry.unconfirmed_private_save = (private_to, checkpoint)
                raise
            if not confirmed:
                if entry.unconfirmed_private_save is None:
                    await self._discard_entry_locked(entry)
                raise GameConflictError(code="GAME_CHANGED", message="Game changed. Refresh the game.")
            entry.unconfirmed_private_save = None

        entry.game = game
        self._mark_entry_dirty_locked(entry, now=now, only_color=private_to)
        if durable:
            entry.last_persisted_ply = self._ply_count(game)
            if game["state"] == "completed":
                entry.game = await self._finalize_completed_game(game)
                await self._evict_cached_game(game["_id"], expected=entry)
            entry.dirty = False
        elif game["state"] == "completed":
            self._schedule_flush(entry, reason=reason)

    async def _finish_action_locked(
        self, entry: CachedGameEntry, game: dict[str, Any], action: PlayerAction, reply: dict[str, Any],
        *, now: datetime, private_to: PlayerColor | None = None, reason: str = "completion",
    ) -> dict[str, Any]:
        action.record(game, reply)
        try:
            await self._commit_game_change_locked(entry, game, now=now, private_to=private_to, reason=reason)
        except GameConflictError as exc:
            if exc.code == "GAME_CHANGED" and action.action_id is not None:
                winner, _, _ = await self._get_game_for_state(game_id=str(game["_id"]))
                if (prior := action.replay(winner)) is not None:
                    return prior
            raise
        await self._publish_game_event(game, only_color=private_to)
        return reply

    async def _commit_timeout_locked(
        self, entry: CachedGameEntry, timeout: dict[str, Any], *, now: datetime, reason: str = "timeout",
    ) -> dict[str, Any]:
        game = self._apply_timeout_to_game(game=dict(entry.game), timeout=timeout, now=now)
        await self._commit_game_change_locked(entry, game, now=now, reason=reason)
        return game

    async def _check_action_timeout_locked(
        self, entry: CachedGameEntry, action: PlayerAction, *, now: datetime, time_control: dict[str, Any],
    ) -> dict[str, Any] | None:
        if entry.game.get("state") != "active":
            return None
        timeout = self._clock.check_timeout(time_control=time_control, now=now)
        if timeout is not None:
            candidate = self._apply_timeout_to_game(game=dict(entry.game), timeout=timeout, now=now)
            error = {"code": "GAME_NOT_ACTIVE", "message": "Game timed out"}
            reply = await self._finish_action_locked(entry, candidate, action, {"error": error}, now=now, reason="timeout")
            if "error" in reply:
                raise GameValidationError(**reply["error"])
            return reply  # A concurrent retry already committed this action.
        return None

    async def execute_move(self, *, game_id: str, user_id: str, uci: str, action_id: str | None = None) -> dict[str, Any]:
        action = PlayerAction(user_id, action_id, f"move:{uci}")
        async with self._open_action(game_id, action) as entry:
            if isinstance(entry, dict):
                return entry
            now = self.receipts.received.get() or self.utcnow()
            game = entry.game
            time_control = self._active_time_control(game=game, now=now)
            color = self._player_color_for_user(game, user_id)
            if color is None:
                raise GameForbiddenError(code="FORBIDDEN", message="Only participants can mutate this game")

            prior = await self._check_action_timeout_locked(entry, action, now=now, time_control=time_control)
            if prior is not None:
                return prior
            if game.get("state") != "active":
                raise GameValidationError(code="GAME_NOT_ACTIVE", message="Game is not active")

            if game.get("turn") != color:
                raise GameValidationError(code="NOT_YOUR_TURN", message="It is not your turn")

            engine = self._load_or_bootstrap_engine(game)
            outcome = attempt_move(engine, uci)
            # Lock-free readers (including lobby and SSE reconnects) may still
            # hold the preceding document while the candidate is being saved.
            game = dict(game)

            rule_variant = game.get("rule_variant", "berkeley_any")
            private_to = None
            timeout = None
            if not outcome["game_over"] and self._is_private_attempt(rule_variant=rule_variant, source=outcome):
                private_to = color
            else:
                time_control = self._clock.deduct_and_increment(
                    time_control=time_control,
                    mover_color=color,
                    now=now,
                    move_done=outcome["move_done"],
                    next_active_color=outcome["turn"],
                    completed_at=self.utcnow() if self.receipts.received.get() else None,
                )
                timeout = self._clock.check_timeout(time_control=time_control, now=now)
                game["time_control"] = time_control
                game.update(self._shared_update_timestamps(rule_variant, now))

            game["engine_state"] = serialize_game_state(engine)
            game["turn"] = outcome["turn"]
            if self._should_store_public_history_entry(rule_variant=rule_variant, source=outcome):
                moves = game.get("moves", [])
                record = self._stored_move(ply=len(moves) + 1, color=color, uci=uci, outcome=outcome, now=now)
                game["moves"] = [*moves, record]
            if outcome["move_done"]:
                game["move_number"] = int(game.get("move_number", 1)) + 1
            if outcome["game_over"]:
                game["state"] = "completed"
                game["result"] = self._final_result_from_special(outcome["special_announcement"])
                game["time_control"]["active_color"] = None
            elif timeout is not None:
                self._apply_timeout_to_game(game=game, timeout=timeout, now=now)
            elif "tournament_id" in game and outcome["move_done"]:
                self._apply_llm_bot_turn_limit_locked(game=game, now=now)
            clock_payload = self._clock.response_clock(time_control=game.get("time_control", time_control), now=now)
            game_over = game.get("state") == "completed"
            compact_stored_scoresheets(game["engine_state"])
            reply = self._action_reply(game, outcome, game_over, clock_payload)
            reply = await self._finish_action_locked(entry, game, action, reply, now=now, private_to=private_to)

        logger.info(
            "move_submitted",
            game_id=game_id,
            user_id=user_id,
            side=color,
            question_type="COMMON",
            move_done=outcome["move_done"],
            game_over=bool(game_over),
        )
        return reply

    async def execute_ask_any(self, *, game_id: str, user_id: str, action_id: str | None = None) -> dict[str, Any]:
        action = PlayerAction(user_id, action_id, "ask-any")
        async with self._open_action(game_id, action) as entry:
            if isinstance(entry, dict):
                return entry
            now = self.receipts.received.get() or self.utcnow()
            game = entry.game
            time_control = self._active_time_control(game=game, now=now)
            color = self._player_color_for_user(game, user_id)
            if color is None:
                raise GameForbiddenError(code="FORBIDDEN", message="Only participants can mutate this game")

            prior = await self._check_action_timeout_locked(entry, action, now=now, time_control=time_control)
            if prior is not None:
                return prior
            if game.get("state") != "active":
                raise GameValidationError(code="GAME_NOT_ACTIVE", message="Game is not active")

            if game.get("turn") != color:
                raise GameValidationError(code="NOT_YOUR_TURN", message="It is not your turn")

            engine = self._load_or_bootstrap_engine(game)
            if "ask_any" not in compute_possible_actions(
                engine=engine,
                game_state=game["state"],
                viewer_color=color,
                turn=game.get("turn"),
                rule_variant=game.get("rule_variant"),
            ):
                raise GameValidationError(
                    code="ACTION_NOT_AVAILABLE",
                    message="Ask any pawn captures is not available in this game",
                )

            outcome = ask_any(engine)
            game = dict(game)

            advanced_time_control = self._clock.deduct_and_increment(
                time_control=time_control,
                mover_color=color,
                now=now,
                move_done=False,
                next_active_color=outcome["turn"],
            )
            timeout = self._clock.check_timeout(time_control=advanced_time_control, now=now)

            game["engine_state"] = serialize_game_state(engine)
            game["turn"] = outcome["turn"]
            game["time_control"] = advanced_time_control
            game["updated_at"] = now
            if self._should_store_public_history_entry(rule_variant=game.get("rule_variant", "berkeley_any"), source=outcome):
                moves = game.get("moves", [])
                record = self._stored_move(ply=len(moves) + 1, color=color, uci=None, outcome=outcome, now=now)
                game["moves"] = [*moves, record]
            if timeout is not None:
                self._apply_timeout_to_game(game=game, timeout=timeout, now=now)

            if outcome["game_over"] and game["state"] != "completed":
                game["state"] = "completed"
                game["result"] = self._final_result_from_special(outcome["special_announcement"])
                game["time_control"]["active_color"] = None

            clock_payload = self._clock.response_clock(time_control=game["time_control"], now=now)
            game_over = game.get("state") == "completed" or outcome["game_over"]
            compact_stored_scoresheets(game["engine_state"])
            reply = self._action_reply(game, outcome, game_over, clock_payload)
            reply["has_any"] = outcome["has_any"]
            reply = await self._finish_action_locked(entry, game, action, reply, now=now)

        logger.info(
            "move_submitted",
            game_id=game_id,
            user_id=user_id,
            side=color,
            question_type="ASK_ANY",
            move_done=outcome["move_done"],
            game_over=bool(game_over),
        )
        return reply

    async def resign_game(self, *, game_id: str, user_id: str, action_id: str | None = None) -> dict[str, Any]:
        action = PlayerAction(user_id, action_id, "resign")
        async with self._open_action(game_id, action) as entry:
            if isinstance(entry, dict):
                return entry
            now = self.receipts.received.get() or self.utcnow()
            game = entry.game
            if game["state"] != "active":
                raise GameValidationError(code="GAME_NOT_ACTIVE", message="Game is not active")

            white = game.get("white")
            black = game.get("black")
            is_white = bool(white and white.get("user_id") == user_id)
            is_black = bool(black and black.get("user_id") == user_id)
            if not (is_white or is_black):
                raise GameForbiddenError(code="FORBIDDEN", message="Only participants can resign")

            if game.get("time_control", {}).get("opening_deadline"):
                await self._check_action_timeout_locked(entry, action, now=now, time_control=game["time_control"])
            winner: PlayerColor = "black" if is_white else "white"
            game = dict(game)
            if action_id is None and not game.get("action_receipts") and not self._is_human_involved_game(game):
                await self._assert_active_game_still_current(game_id=game["_id"], now=now)
            time_control = self._active_time_control(game=game, now=now)
            time_control = {
                **time_control,
                **self._clock.get_remaining(time_control=time_control, now=now),
                "active_color": None,
                "last_updated_at": now,
            }
            game["state"] = "completed"
            game["turn"] = None
            game["result"] = {"winner": winner, "reason": "resignation"}
            game["time_control"] = time_control
            game["updated_at"] = now
            reply = await self._finish_action_locked(entry, game, action, {"result": game["result"]}, now=now)

        logger.info("game_resigned", game_id=game_id, user_id=user_id, winner=winner)
        return reply

    async def get_game_transcript(self, *, game_id: str, user_id: str) -> GameTranscriptResponse:
        game = await self._get_live_or_archived_game_document(game_id=game_id)
        return self._to_transcript_response(game=game, user_id=user_id)

    async def get_game_review(self, *, game_id: str, user_id: str) -> GameReviewResponse:
        game = await self._get_live_or_archived_game_document(game_id=game_id)
        if game.get("state") != "completed":
            raise GameForbiddenError(code="FORBIDDEN", message="Game review is available after the game ends")
        return GameReviewResponse(
            game=await self._to_metadata(game),
            transcript=self._to_transcript_response(game=game, user_id=user_id),
        )

    async def delete_waiting_game(self, *, game_id: str, user_id: str) -> None:
        oid = await self._resolve_live_game_object_id(game_id)
        game = await self._checkpoints.find_one({"_id": oid})
        if game is None:
            raise GameNotFoundError()

        if game["state"] != "waiting":
            raise GameConflictError(code="GAME_NOT_WAITING", message="Only waiting games can be deleted")

        creator_color: PlayerColor = game.get("creator_color", "white")
        creator = self._creator_player(game)
        if creator is None or creator["user_id"] != user_id:
            raise GameForbiddenError(code="FORBIDDEN", message="Only the creator can delete this waiting game")

        result = await self._checkpoints.delete_one({"_id": oid, "state": "waiting", f"{creator_color}.user_id": user_id})
        if result.deleted_count != 1:
            raise GameConflictError(code="GAME_NOT_WAITING", message="Game is no longer deletable")
        if self.tournaments:
            await self.tournaments.db.play_codes.delete_one({"owner": oid})

    async def hydrate_document(self, *, game_id: str) -> GameDocument:
        return GameDocument.from_mongo(deepcopy(await self._live_game_snapshot(game_id)))
