from __future__ import annotations

from collections.abc import Generator, Mapping, Sequence
from dataclasses import dataclass
from datetime import timedelta
from typing import TypeVar

from pydantic import BaseModel

from pgqueuer.domain.payload import encode_payload
from pgqueuer.domain.types import JobId

T = TypeVar("T")


@dataclass(frozen=True)
class ComposedQuery:
    """A rendered statement paired with its positional arguments."""

    sql: str
    args: tuple[object, ...]


@dataclass
class NormedEnqueueParam:
    priority: list[int]
    entrypoint: list[str]
    payload: list[bytes | None]
    execute_after: list[timedelta]
    dedupe_key: list[str | None]
    headers: list[Mapping[str, object] | None]


def normalize_enqueue_params(
    entrypoint: str | list[str],
    payload: bytes | BaseModel | None | list[bytes | None],
    priority: int | list[int],
    execute_after: timedelta | None | list[timedelta | None] = None,
    dedupe_key: str | list[str | None] | None = None,
    headers: dict[str, str] | list[dict[str, str] | None] | None = None,
) -> NormedEnqueueParam:
    """Normalize parameters for enqueue operations to handle both single and batch inputs."""
    normed_entrypoint = entrypoint if isinstance(entrypoint, list) else [entrypoint]
    normed_payload = (
        [encode_payload(item) for item in payload]
        if isinstance(payload, list)
        else [encode_payload(payload)]
    )
    normed_priority = priority if isinstance(priority, list) else [priority]

    execute_after = (
        [timedelta(seconds=0)] * len(normed_entrypoint) if execute_after is None else execute_after
    )

    normed_execute_after = (
        [x or timedelta(seconds=0) for x in execute_after]
        if isinstance(execute_after, Sequence)
        else [execute_after or timedelta(seconds=0)]
    )

    dedupe_key = [None] * len(normed_entrypoint) if dedupe_key is None else dedupe_key
    normed_dedupe_key = dedupe_key if isinstance(dedupe_key, list) else [dedupe_key]

    normed_headers: list[Mapping[str, object] | None] = (
        [None] * len(normed_entrypoint)
        if headers is None
        else list(headers)
        if isinstance(headers, list)
        else [headers]
    )

    count = len(normed_entrypoint)
    lengths = {
        "payload": len(normed_payload),
        "priority": len(normed_priority),
        "execute_after": len(normed_execute_after),
        "dedupe_key": len(normed_dedupe_key),
        "headers": len(normed_headers),
    }
    for parameter, length in lengths.items():
        if length != count:
            raise ValueError(
                f"Expected {count} values for {parameter} to match entrypoint, got {length}."
            )

    return NormedEnqueueParam(
        priority=normed_priority,
        entrypoint=normed_entrypoint,
        payload=normed_payload,
        execute_after=normed_execute_after,
        dedupe_key=normed_dedupe_key,
        headers=normed_headers,
    )


def reject_repeated_dedupe_keys(dedupe_key: list[str | None]) -> None:
    """``on_conflict="update_priority"`` takes each dedupe key at most once per call.

    PostgreSQL's ``ON CONFLICT DO UPDATE`` cannot update one row twice in a statement.
    """
    keys = [key for key in dedupe_key if key is not None]
    if len(keys) != len(set(keys)):
        raise ValueError(
            "on_conflict='update_priority' needs each dedupe_key at most once per call"
        )


def cell(row: Mapping[str, object], key: str, kind: type[T]) -> T:
    """Return ``row[key]`` checked to be *kind*; driver rows arrive untyped."""
    value = row[key]
    if not isinstance(value, kind):
        raise TypeError(f"column {key!r}: expected {kind.__name__}, got {type(value).__name__}")
    return value


def scatter_ids_by_ordinal(
    rows: list[dict[str, object]],
    count: int,
) -> list[JobId | None]:
    """Place each inserted row's id at its 1-based input ordinal.

    `count` input rows produce `count` slots; positions whose row was skipped by
    ON CONFLICT never appear in *rows* and stay ``None``.
    """
    ids: list[JobId | None] = [None] * count
    for row in rows:
        ids[cell(row, "ord", int) - 1] = JobId(cell(row, "id", int))
    return ids


def merge_tracing_headers(
    headers: list[Mapping[str, object] | None],
    trace_headers: Generator[Mapping[str, object] | None, None, None],
) -> list[Mapping[str, object] | None]:
    """Merge tracing headers into the existing headers for each entrypoint."""
    return [
        {**(h or {}), **(t or {})}
        for h, t in zip(
            headers,
            trace_headers,
            strict=True,
        )
    ]
