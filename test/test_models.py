from __future__ import annotations

import pytest

from pgqueuer.domain.models import Job, JobStatusRow
from pgqueuer.domain.payload import decode_payload, encode_payload
from pgqueuer.domain.types import JobId
from test.helpers import mocked_job


def test_job_headers_drop_a_parsed_list() -> None:
    """psycopg returns a jsonb array as a list. The list becomes None headers."""
    job = Job.model_validate({**mocked_job().model_dump(), "headers": [1]})
    assert job.headers is None


def test_header_section_returns_only_nested_dicts() -> None:
    job = mocked_job(headers={"otel": {"traceparent": "00-abc"}, "logfire": "not-a-dict"})
    assert job.otel_headers() == {"traceparent": "00-abc"}
    assert job.logfire_headers() is None
    assert job.sentry_headers() is None
    assert mocked_job(headers=None).otel_headers() is None


def test_payload_round_trip() -> None:
    """A model encodes and decodes to an equal model. A None payload does not decode."""
    row = JobStatusRow(job_id=JobId(1), status="queued")
    assert decode_payload(encode_payload(row), JobStatusRow) == row
    assert encode_payload(None) is None
    with pytest.raises(ValueError, match="no payload"):
        decode_payload(None, JobStatusRow)
