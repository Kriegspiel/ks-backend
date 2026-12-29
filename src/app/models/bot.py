from __future__ import annotations

from datetime import datetime
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field, field_validator

from app.llm_bot_policy import GPT_SOL_AGENT_USERNAME, LlmBotTier

SupportedRuleVariant = str
LlmReasoningLevel = Literal["none", "enabled", "low", "medium", "high", "xhigh", "max"]
RANDOBOT_DEFAULT_RULE_VARIANTS = ["berkeley", "berkeley_any", "cincinnati", "wild16", "rand", "english", "crazykrieg"]
SUPPORTED_RULE_VARIANT_VALUES = frozenset([*RANDOBOT_DEFAULT_RULE_VARIANTS, "dutch"])
DEFAULT_SUPPORTED_RULE_VARIANTS = ["berkeley", "berkeley_any"]
BOT_USERNAME_PATTERN = r"^[a-zA-Z0-9_]+$"
BOT_SPECIFIC_DEFAULT_RULE_VARIANTS: dict[str, list[SupportedRuleVariant]] = {
    "randobot": RANDOBOT_DEFAULT_RULE_VARIANTS,
    "randobotany": ["berkeley_any"],
    GPT_SOL_AGENT_USERNAME: ["berkeley_any"],
}


def normalize_supported_rule_variants(value: list[str] | None) -> list[SupportedRuleVariant] | None:
    if value is None:
        return None

    normalized: list[SupportedRuleVariant] = []
    for item in value:
        rule = item.strip()
        if rule not in SUPPORTED_RULE_VARIANT_VALUES:
            raise ValueError("Unsupported rule variant")
        if rule not in normalized:
            normalized.append(rule)
    if not normalized:
        raise ValueError("At least one supported rule variant is required")
    return normalized


def supported_rule_variants_for_bot(username: str, variants: object = None) -> list[SupportedRuleVariant]:
    normalized_username = username.strip().lower()
    if isinstance(variants, list) and variants:
        filtered = [str(item) for item in variants if str(item) in SUPPORTED_RULE_VARIANT_VALUES]
        if filtered:
            return filtered

    return BOT_SPECIFIC_DEFAULT_RULE_VARIANTS.get(normalized_username, DEFAULT_SUPPORTED_RULE_VARIANTS).copy()


class BotModelAvailability(BaseModel):
    model_config = ConfigDict(extra="forbid")

    provider: Literal["openai", "anthropic", "openrouter"]
    ready: bool = False
    reason: str = ""
    checked_at: datetime


class BotProfile(BaseModel):
    follow_human_spectators: bool = False
    model_config = ConfigDict(extra="forbid")

    display_name: str
    owner_email: str = "bots@kriegspiel.org"
    description: str = ""
    author_note: str = Field(default="", max_length=2000)
    llm_backed: bool = False
    llm_reasoning_level: LlmReasoningLevel | None = None
    listed: bool = True
    api_token_id: str | None = None
    api_token_hash: str | None = None
    api_token_digest: str | None = None
    registered_at: datetime | None = None
    disabled_at: datetime | None = None
    disabled_reason: str = ""
    last_bot_game_joined_at: datetime | None = None
    supported_rule_variants: list[SupportedRuleVariant] = Field(default_factory=lambda: DEFAULT_SUPPORTED_RULE_VARIANTS.copy())
    model_availability: BotModelAvailability | None = None


class BotListItem(BaseModel):
    model_config = ConfigDict(extra="forbid")

    bot_id: str
    username: str
    display_name: str
    description: str = ""
    elo: int = 1200
    ratings: dict[str, dict[str, int]] = Field(default_factory=dict)
    supported_rule_variants: list[SupportedRuleVariant] = Field(default_factory=lambda: DEFAULT_SUPPORTED_RULE_VARIANTS.copy())
    llm_backed: bool = False
    llm_reasoning_level: LlmReasoningLevel | None = None
    required_tier: LlmBotTier = "guest"
    available_for_viewer: bool = True
    llm_bot_tier: LlmBotTier | None = None
    llm_bot_ply_limit: int | None = None
    llm_bot_limit_label: str | None = None


class BotListResponse(BaseModel):
    model_config = ConfigDict(extra="forbid")

    bots: list[BotListItem]


class BotAvailabilityReportRequest(BaseModel):
    model_config = ConfigDict(str_strip_whitespace=True, extra="forbid")

    provider: Literal["openai", "anthropic", "openrouter"]
    ready: bool
    reason: str = Field(default="", max_length=500)


class BotAvailabilityReportResponse(BaseModel):
    model_config = ConfigDict(extra="forbid")

    ok: bool = True


class BotUsageReportRequest(BaseModel):
    model_config = ConfigDict(str_strip_whitespace=True, extra="forbid")

    game_id: str = Field(min_length=1, max_length=80)
    game_code: str | None = Field(default=None, max_length=20)
    provider: str = Field(min_length=1, max_length=80)
    model: str = Field(min_length=1, max_length=200)
    response_id: str | None = Field(default=None, max_length=240)
    input_tokens: int = Field(default=0, ge=0)
    cached_input_tokens: int = Field(default=0, ge=0)
    output_tokens: int = Field(default=0, ge=0)
    cache_read_input_tokens: int = Field(default=0, ge=0)
    cache_creation_input_tokens: int = Field(default=0, ge=0)
    total_tokens: int = Field(default=0, ge=0)
    cost_usd: float = Field(default=0.0, ge=0.0)


class BotUsageReportResponse(BaseModel):
    model_config = ConfigDict(extra="forbid")

    ok: bool = True


class BotProfileSyncRequest(BaseModel):
    follow_human_spectators: bool | None = None
    model_config = ConfigDict(str_strip_whitespace=True, extra="forbid")

    username: str | None = Field(default=None, min_length=1, max_length=33, pattern=BOT_USERNAME_PATTERN)
    display_name: str | None = Field(default=None, min_length=3, max_length=40)
    description: str | None = Field(default=None, max_length=280)
    author_note: str | None = Field(default=None, max_length=2000)
    supported_rule_variants: list[SupportedRuleVariant] | None = None

    @field_validator("supported_rule_variants")
    @classmethod
    def validate_supported_rule_variants(cls, value: list[str] | None) -> list[SupportedRuleVariant] | None:
        return normalize_supported_rule_variants(value)


class BotProfileSyncResponse(BaseModel):
    model_config = ConfigDict(extra="forbid")

    ok: bool = True
    username: str
    display_name: str
    description: str
    author_note: str
    supported_rule_variants: list[SupportedRuleVariant]
