"""Competition event normalization and community routing."""

import hashlib
import json
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field, StrictStr

from kcpc_daemon.config import BACHELIER_TYPES, CODE_COURT_TYPES, RouteConfig

TELEMETRY_TYPES = frozenset({"prices", "trades"})


class FeedEvent(BaseModel):
    """Raw event object parsed from a CLICS-style NDJSON feed."""

    model_config = ConfigDict(extra="allow")

    type: StrictStr = Field(min_length=1)
    id: StrictStr = Field(min_length=1)
    data: dict[str, object] | None
    token: StrictStr = Field(min_length=1)


class NormalizedEvent(BaseModel):
    """Stable normalized event payload delivered to KCPC Bot."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    event_id: str
    competition_id: str
    source: Literal["code_court", "bachelier"] = "code_court"
    type: str
    object_id: str
    data: dict[str, object] | None


def normalize(
    competition_id: str,
    event: FeedEvent,
    source: Literal["code_court", "bachelier"] = "code_court",
) -> NormalizedEvent | None:
    """Normalize a supported feed event, or return None for ignored types."""
    allowed = CODE_COURT_TYPES if source == "code_court" else BACHELIER_TYPES
    if event.type not in allowed:
        return None
    identity = json.dumps([competition_id, event.token], ensure_ascii=False).encode()
    return NormalizedEvent(
        event_id=hashlib.sha256(identity).hexdigest(),
        competition_id=competition_id,
        source=source,
        type=event.type,
        object_id=event.id,
        data=event.data,
    )


def route(event: NormalizedEvent, routes: list[RouteConfig]) -> list[str]:
    """Return matching community keys for a normalized event."""
    return [
        item.community
        for item in routes
        if item.competition_id == event.competition_id
        and (not item.event_types or event.type in item.event_types)
    ]
