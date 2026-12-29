"""Only the player controls can return a spectator link or a viewer identity."""

from datetime import datetime
from typing import Literal
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field

from app.models.game import ClockState, PlayerColor, ReplayFen, RuleVariant, TranscriptMoveItem

Mode = Literal["off", "approval", "link", "public"]
MODES = ("off", "approval", "link", "public")


class Preference(BaseModel):
    model_config = ConfigDict(extra="forbid")
    mode: Mode


class Decision(BaseModel):
    model_config = ConfigDict(extra="forbid")
    request_id: UUID
    approve: bool


class Watch(BaseModel):
    model_config = ConfigDict(extra="forbid")
    viewer: UUID
    link: str = Field(default="", max_length=100)
    cursor: str | None = Field(default=None, max_length=100)


class Approval(BaseModel):
    request_id: UUID
    username: str
    white: bool
    black: bool


class Controls(BaseModel):
    white: Mode
    black: Mode
    effective: Mode
    link: str | None
    requests: list[Approval]
    registered: list[str]
    guests: int


class Listing(BaseModel):
    game_code: str
    rule_variant: RuleVariant
    white: str
    black: str


class Call(BaseModel):
    color: PlayerColor
    messages: list[str]


class Position(Listing):
    status: Literal["live"] = "live"
    cursor: str
    turn: PlayerColor
    move_number: int
    clock: ClockState
    boards: ReplayFen
    calls: list[Call]
    created_at: datetime
    moves: list[TranscriptMoveItem]


class Notice(BaseModel):
    status: Literal["off", "link", "approval", "pending", "participant", "ended", "unchanged", "refresh"]
