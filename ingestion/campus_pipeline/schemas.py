"""Event contracts (schema version 1).

Every message on the `campus.events` topic is a JSON envelope:

    {"event_id": "<uuid4>", "event_type": "footfall", "schema_version": 1,
     "event_ts": "2026-10-20T09:15:00+05:30", "source": "simulator",
     "payload": {...type-specific fields...}}

`event_type` is the discriminator: pydantic reads it first and then validates
`payload` against the matching model only.
"""
from datetime import datetime, timedelta, timezone
from typing import Annotated, Literal, Optional, Union
from uuid import UUID

from pydantic import (
    AwareDatetime,
    BaseModel,
    ConfigDict,
    Field,
    StrictInt,
    TypeAdapter,
    field_validator,
)

# How far in the future an event_ts may be before we call it bad data.
# Small allowance for clock skew between devices and the broker.
MAX_CLOCK_SKEW = timedelta(minutes=5)


class _Payload(BaseModel):
    # extra="ignore": a producer adding a new optional field must not break us
    # (forward compatibility). Removing/renaming a field needs a new version.
    model_config = ConfigDict(extra="ignore", frozen=True)


class Footfall(_Payload):
    location: str = Field(min_length=1, max_length=80)
    direction: Literal["in", "out"]
    count: StrictInt = Field(ge=1, le=500)  # people counted in one sensor tick


class MessFeedback(_Payload):
    hostel: str = Field(min_length=1, max_length=80)
    meal: Literal["breakfast", "lunch", "snacks", "dinner"]
    rating: StrictInt = Field(ge=1, le=5)  # StrictInt: "4" (a string) is rejected
    comment: Optional[str] = Field(default=None, max_length=500)


class EventRegistration(_Payload):
    campus_event_id: str = Field(min_length=1, max_length=40)
    campus_event_name: str = Field(min_length=1, max_length=120)
    student_hash: str = Field(pattern=r"^[0-9a-f]{16}$")  # pseudonymous, never a real ID
    action: Literal["register", "cancel"]


class _Envelope(BaseModel):
    model_config = ConfigDict(extra="ignore", frozen=True)

    event_id: UUID
    schema_version: Literal[1]
    event_ts: AwareDatetime  # naive timestamps are ambiguous, so they are rejected
    source: str = Field(min_length=1, max_length=40)

    @field_validator("event_ts")
    @classmethod
    def not_in_future(cls, value: datetime) -> datetime:
        if value > datetime.now(timezone.utc) + MAX_CLOCK_SKEW:
            raise ValueError("event_ts is in the future")
        return value


class FootfallEvent(_Envelope):
    event_type: Literal["footfall"]
    payload: Footfall


class MessFeedbackEvent(_Envelope):
    event_type: Literal["mess_feedback"]
    payload: MessFeedback


class EventRegistrationEvent(_Envelope):
    event_type: Literal["event_registration"]
    payload: EventRegistration


CampusEvent = Annotated[
    Union[FootfallEvent, MessFeedbackEvent, EventRegistrationEvent],
    Field(discriminator="event_type"),
]

_adapter = TypeAdapter(CampusEvent)


def validate_event(obj: object) -> CampusEvent:
    """Validate an already-decoded JSON object. Raises pydantic.ValidationError."""
    return _adapter.validate_python(obj)
