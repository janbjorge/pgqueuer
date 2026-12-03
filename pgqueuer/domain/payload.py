"""Encode a job payload for storage, and decode it in a handler."""

from __future__ import annotations

from typing import TypeAlias, TypeVar, assert_never

from pydantic import BaseModel

PayloadModel = TypeVar("PayloadModel", bound=BaseModel)

EnqueuePayload: TypeAlias = bytes | BaseModel | None
"""Payload of one enqueued job: bytes, a pydantic model, or None."""


def encode_payload(payload: EnqueuePayload) -> bytes | None:
    """Return the stored form of *payload*. A model becomes its JSON."""
    if payload is None:
        return None
    if isinstance(payload, bytes):
        return payload
    if isinstance(payload, BaseModel):
        return payload.model_dump_json().encode()
    assert_never(payload)


def decode_payload(payload: bytes | None, model: type[PayloadModel]) -> PayloadModel:
    """Return *payload* validated as JSON for *model*."""
    if payload is None:
        raise ValueError(
            f"The job has no payload. Enqueue the job with a {model.__name__} instance."
        )
    return model.model_validate_json(payload)
