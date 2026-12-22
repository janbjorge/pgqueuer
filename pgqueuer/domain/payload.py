"""Encode a job payload for storage, and decode it in a handler."""

from __future__ import annotations

from typing import TypeAlias, TypeVar

from pydantic import BaseModel

PayloadModel = TypeVar("PayloadModel", bound=BaseModel)

EnqueuePayload: TypeAlias = bytes | BaseModel | None
"""Payload of one enqueued job: bytes, a pydantic model, or None."""


def encode_payload(payload: EnqueuePayload | bytearray | memoryview) -> bytes | None:
    """Return the stored form of *payload*. A model becomes its JSON.

    Raises TypeError for a value that the payload column cannot hold, such as a dict.
    """
    if isinstance(payload, BaseModel):
        return payload.model_dump_json().encode()
    if isinstance(payload, (bytearray, memoryview)):
        return bytes(payload)
    # psycopg stores a str, so callers can depend on it although the type does not allow it.
    if payload is None or isinstance(payload, (bytes, str)):
        return payload
    raise TypeError(
        f"The payload must be bytes, a pydantic model or None, not {type(payload).__name__}. "
        "Encode it first, for example with json.dumps(payload).encode()."
    )


def decode_payload(payload: bytes | None, model: type[PayloadModel]) -> PayloadModel:
    """Return *payload* validated as JSON for *model*."""
    if payload is None:
        raise ValueError(
            f"The job has no payload. Enqueue the job with a {model.__name__} instance."
        )
    return model.model_validate_json(payload)
