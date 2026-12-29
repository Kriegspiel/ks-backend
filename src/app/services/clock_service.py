from __future__ import annotations

import asyncio
from contextlib import contextmanager
from contextvars import ContextVar
from datetime import UTC, datetime, timedelta
from typing import Any, Literal
from weakref import WeakValueDictionary

PlayerColor = Literal["white", "black"]


class ClockService:
    RAPID_BASE_SECONDS = 25 * 60.0
    RAPID_INCREMENT_SECONDS = 10.0

    @staticmethod
    def _seconds_between(start: datetime, end: datetime) -> float:
        return max(0.0, (end - start).total_seconds())

    @classmethod
    def default_time_control(cls, *, now: datetime, active_color: PlayerColor | None = None) -> dict[str, Any]:
        return {
            "base": cls.RAPID_BASE_SECONDS,
            "increment": cls.RAPID_INCREMENT_SECONDS,
            "white_remaining": cls.RAPID_BASE_SECONDS,
            "black_remaining": cls.RAPID_BASE_SECONDS,
            "active_color": active_color,
            "last_updated_at": now,
        }

    @classmethod
    def get_remaining(cls, *, time_control: dict[str, Any], now: datetime) -> dict[str, Any]:
        white = float(time_control.get("white_remaining", cls.RAPID_BASE_SECONDS))
        black = float(time_control.get("black_remaining", cls.RAPID_BASE_SECONDS))
        active_color = time_control.get("active_color")
        last_updated_at = time_control.get("last_updated_at")

        if active_color in ("white", "black") and isinstance(last_updated_at, datetime):
            if last_updated_at.tzinfo is None:
                last_updated_at = last_updated_at.replace(tzinfo=UTC)
            elapsed = cls._seconds_between(last_updated_at, now)
            if active_color == "white":
                white = max(0.0, white - elapsed)
            else:
                black = max(0.0, black - elapsed)

        return {
            "white_remaining": white,
            "black_remaining": black,
            "active_color": active_color,
        }

    @classmethod
    def deduct_and_increment(
        cls,
        *,
        time_control: dict[str, Any],
        mover_color: PlayerColor,
        now: datetime,
        move_done: bool,
        next_active_color: PlayerColor,
        completed_at: datetime | None = None,
    ) -> dict[str, Any]:
        projected = cls.get_remaining(time_control=time_control, now=now)
        white = projected["white_remaining"]
        black = projected["black_remaining"]
        increment = float(time_control.get("increment", cls.RAPID_INCREMENT_SECONDS))

        if move_done:
            if mover_color == "white":
                white += increment
            else:
                black += increment

        clock_has_started = projected.get("active_color") in ("white", "black")
        active_color: PlayerColor | None = next_active_color if move_done else (mover_color if clock_has_started else None)
        start = completed_at if move_done and completed_at else now
        opening = {}
        if deadline := time_control.get("opening_deadline"):
            if not move_done:
                opening["opening_deadline"] = deadline
            elif mover_color == "white":
                opening["opening_deadline"] = start + timedelta(seconds=60)
        return {
            **opening,
            "base": float(time_control.get("base", cls.RAPID_BASE_SECONDS)),
            "increment": increment,
            "white_remaining": white,
            "black_remaining": black,
            "active_color": active_color,
            "last_updated_at": start,
        }

    @classmethod
    def check_timeout(cls, *, time_control: dict[str, Any], now: datetime) -> dict[str, Any] | None:
        projected = cls.get_remaining(time_control=time_control, now=now)
        active_color = projected.get("active_color")
        if cls.opening_clock(time_control, now).get("opening_remaining") == 0:
            return {"winner": "black" if active_color == "white" else "white", "reason": "opening", "clock": projected}
        if active_color == "white" and projected["white_remaining"] <= 0:
            return {"winner": "black", "reason": "timeout", "clock": projected}
        if active_color == "black" and projected["black_remaining"] <= 0:
            return {"winner": "white", "reason": "timeout", "clock": projected}
        return None

    @classmethod
    def response_clock(cls, *, time_control: dict[str, Any], now: datetime) -> dict[str, Any]:
        projected = cls.get_remaining(time_control=time_control, now=now)
        return {
            **cls.opening_clock(time_control, now),
            **{k: time_control[k] for k in ("recovered_at",) if k in time_control},
            "white_remaining": projected["white_remaining"],
            "black_remaining": projected["black_remaining"],
            "active_color": projected.get("active_color"),
        }

    @classmethod
    def seated(cls, now: datetime, minutes: int = 25):
        return {
            **cls.default_time_control(now=now, active_color="white"),
            "base": minutes * 60,
            "white_remaining": minutes * 60,
            "black_remaining": minutes * 60,
            "opening_deadline": now + timedelta(seconds=60),
        }

    @staticmethod
    def opening_clock(control, now):
        deadline = control.get("opening_deadline")
        if deadline is None or control.get("active_color") is None:
            return {}
        return {"opening_remaining": min(60.0, max(0.0, (deadline.replace(tzinfo=UTC) - now).total_seconds()))}


class Receipts:
    """Pin adjudication while a complete server-received action is in flight, including authentication."""

    def __init__(self):
        self.pending = {}
        self.writers = WeakValueDictionary()
        self.received = ContextVar("received", default=None)
        self.interrupted = {}

    @contextmanager
    def register(self, ref, when):
        pending = self.pending.setdefault(ref.upper(), [])
        pending.append(when)
        token = self.received.set(when)
        try:
            writer = self.writers.setdefault(ref.upper(), asyncio.Lock())
            yield writer
        finally:
            self.received.reset(token)
            pending.remove(when)
            if not pending:
                del self.pending[ref.upper()]

    def cutoff(self, game, now):
        for key in (str(game["_id"]).upper(), game.get("game_code")):
            now = min([now, *self.pending.get(key, []), self.interrupted.get(key, now)])
        return now
