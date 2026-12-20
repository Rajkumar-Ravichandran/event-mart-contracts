"""Event schema contract."""

from __future__ import annotations

from datetime import date, datetime
from enum import Enum

from pydantic import BaseModel, ConfigDict, Field, ValidationError, field_validator


class Channel(str, Enum):
    phone = "phone"
    chat = "chat"
    email = "email"


class SupportEvent(BaseModel):
    model_config = ConfigDict(extra="forbid")

    event_id: str = Field(min_length=8, max_length=64, strict=True)
    event_date: date
    channel: Channel
    is_test: bool = Field(default=False, strict=True)
    duration_sec: int = Field(ge=0, le=7200, strict=True)

    @field_validator("event_id")
    @classmethod
    def require_nonblank_id(cls, value: str) -> str:
        if not value.strip():
            raise ValueError("event_id must not be blank")
        return value

    @field_validator("event_date", mode="before")
    @classmethod
    def parse_date(cls, v: object) -> date:
        if isinstance(v, datetime):
            raise ValueError(  # noqa: TRY004 - Pydantic must wrap this as a ValidationError.
                "event_date must be a calendar date, not a timestamp"
            )
        if isinstance(v, date):
            return v
        if isinstance(v, str):
            return date.fromisoformat(v)
        raise ValueError(f"unsupported date type: {type(v)}")


def validate_event_dict(row: dict) -> SupportEvent:
    return SupportEvent.model_validate(row)


def validate_batch(rows: list[dict]) -> tuple[list[SupportEvent], list[str]]:
    ok: list[SupportEvent] = []
    errors: list[str] = []
    seen_ids: set[str] = set()
    for i, row in enumerate(rows):
        try:
            event = validate_event_dict(row)
        except ValidationError as exc:
            errors.append(f"row {i}: {exc.errors()[0]['msg']}")
            continue
        if event.event_id in seen_ids:
            errors.append(f"row {i}: duplicate event_id {event.event_id!r}")
        else:
            seen_ids.add(event.event_id)
        ok.append(event)
    return ok, errors
