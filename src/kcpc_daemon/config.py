"""Load and validate runtime configuration."""

from pathlib import Path
from typing import Literal

import yaml
from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    HttpUrl,
    SecretStr,
    field_validator,
    model_validator,
)

CODE_COURT_TYPES = frozenset(
    {"contests", "state", "problems", "teams", "submissions", "judgements", "awards"}
)
BACHELIER_TYPES = frozenset({"prices", "trades", "market_events", "leaderboard"})

_ASCII_PRINTABLE_MIN = 0x20
_ASCII_PRINTABLE_MAX = 0x7E
_BEARER_TOKEN_EXTRA = frozenset("-._~+/=")


class FeedConfig(BaseModel):
    """Configuration for a single upstream competition event feed."""

    model_config = ConfigDict(extra="forbid")

    id: str = Field(min_length=1)
    url: HttpUrl
    read_timeout_seconds: float = Field(default=60, gt=0, allow_inf_nan=False)
    source: Literal["code_court", "bachelier"] = "code_court"
    aggregation_seconds: int = Field(default=60, ge=1)
    catch_up: bool = False

    @model_validator(mode="after")
    def validate_catch_up_source(self) -> "FeedConfig":
        """Ensure downtime catch-up is only enabled on Bachelier feeds."""
        if self.catch_up and self.source != "bachelier":
            raise ValueError("catch_up is only supported for bachelier feeds")
        return self


class RouteConfig(BaseModel):
    """Route mapping a competition feed to a logical community destination."""

    model_config = ConfigDict(extra="forbid")

    competition_id: str = Field(min_length=1)
    community: str = Field(min_length=1)
    event_types: list[str] = Field(default_factory=list)

    @field_validator("community")
    @classmethod
    def header_safe_community(cls, value: str) -> str:
        """Require printable ASCII without leading or trailing spaces."""
        if value != value.strip() or any(
            not _ASCII_PRINTABLE_MIN <= ord(char) <= _ASCII_PRINTABLE_MAX
            for char in value
        ):
            raise ValueError(
                "community must contain printable ASCII without leading or trailing spaces"
            )
        return value


class BotConfig(BaseModel):
    """Endpoint and shared bearer token for KCPC Bot delivery."""

    model_config = ConfigDict(extra="forbid")

    url: HttpUrl
    token: SecretStr

    @field_validator("token")
    @classmethod
    def header_safe_token(cls, value: SecretStr) -> SecretStr:
        """Validate that the bearer token contains only RFC 6750 characters."""
        token = value.get_secret_value()
        if not token or any(
            not (char.isascii() and (char.isalnum() or char in _BEARER_TOKEN_EXTRA))
            for char in token
        ):
            raise ValueError("token must be a nonempty bearer token")
        return value


class Config(BaseModel):
    """Top-level daemon runtime configuration."""

    model_config = ConfigDict(extra="forbid")

    host: str = "127.0.0.1"
    port: int = Field(default=8080, ge=1, le=65535)
    database_path: Path = Path("data/daemon.sqlite3")
    log_level: Literal["DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"] = "INFO"
    feeds: list[FeedConfig] = Field(default_factory=list)
    routes: list[RouteConfig] = Field(default_factory=list)
    bot: BotConfig | None = None

    @model_validator(mode="after")
    def unique_feed_ids(self) -> "Config":
        """Validate feed uniqueness, route references, and event type filters."""
        if len({feed.id for feed in self.feeds}) != len(self.feeds):
            raise ValueError("feed ids must be unique")
        if len(
            {(route.competition_id, route.community) for route in self.routes}
        ) != len(self.routes):
            raise ValueError("routes must have unique competition and community pairs")

        feeds_by_id = {feed.id: feed for feed in self.feeds}
        for route in self.routes:
            feed = feeds_by_id.get(route.competition_id)
            if feed is None:
                raise ValueError("route competition_id must match a feed id")
            allowed = (
                CODE_COURT_TYPES if feed.source == "code_court" else BACHELIER_TYPES
            )
            unknown = sorted(set(route.event_types) - allowed)
            if unknown:
                raise ValueError(
                    f"unsupported event_types for route: {', '.join(unknown)}"
                )
        return self


def load_config(path: Path) -> Config:
    """Load and validate a YAML configuration file from disk."""
    with path.open(encoding="utf-8") as config_file:
        data = yaml.safe_load(config_file)
    if not isinstance(data, dict):
        raise TypeError("configuration must be a YAML mapping")
    return Config.model_validate(data)
