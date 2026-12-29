"""Shared competition vocabulary. Only Arena has a playable policy today."""

from datetime import datetime
from typing import Literal

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field

from app.models.game import RuleVariant

Format = Literal["arena", "swiss", "round_robin"]
Phase = Literal["upcoming", "live", "finishing", "completed"]
MIN_BOTS = {"humans": 0, "mixed": 1, "bots": 2}


class TournamentSettings(BaseModel):
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)
    format: Literal["arena"] = "arena"
    name: str = Field(default="", max_length=60)
    rule_variant: RuleVariant
    minutes: Literal[5, 15, 25]
    duration: Literal[30, 60, 120, 180]
    start: AwareDatetime | None = None
    private: bool = False
    participants: Literal["humans", "mixed", "bots"] = "humans"
    bot_ids: list[str] = Field(default_factory=list)
    official: bool = False


class EntryAction(BaseModel):
    model_config = ConfigDict(extra="forbid")
    tournament_id: str
    action: Literal["join", "resume", "pause", "leave", "next", "heartbeat", "cancel"]


class Pairing(BaseModel):
    """Immutable identities survive code recycling. Round formats can schedule before seating."""

    id: str
    white: str
    black: str
    stage: str | None = None
    round_number: int | None = Field(default=None, ge=1)
    board_number: int | None = Field(default=None, ge=1)
    game_id: str | None = None
    game_code: str | None = None
    started: datetime | None = None
    ended: datetime | None = None
    outcome: Literal["white", "black", "draw", "canceled", "forfeit"] | None = None


class Bye(BaseModel):
    """A round assignment with no opponent, game, clock or opening obligation."""

    model_config = ConfigDict(extra="forbid")
    id: str
    entrant: str
    round_number: int = Field(ge=1)
    points: float
    outcome: Literal["bye"] = "bye"
