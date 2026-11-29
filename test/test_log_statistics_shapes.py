"""The log_statistics statement is one text for every filter."""

from __future__ import annotations

import re
from datetime import timedelta

from pgqueuer.adapters.persistence import qb
from pgqueuer.domain.settings import DBSettings


def test_log_statistics_is_one_text_for_every_filter() -> None:
    builder = qb.QueryQueueBuilder(settings=DBSettings())
    filters = [(None, None), (10, None), (None, timedelta(hours=1)), (10, timedelta(hours=1))]
    queries = [
        builder.build_log_statistics_query(limit=limit, last=last) for limit, last in filters
    ]
    assert len({query.sql for query in queries}) == 1
    assert {int(n) for n in re.findall(r"\$(\d+)", queries[0].sql)} == {1, 2}
    assert [query.args for query in queries] == [(last, limit) for limit, last in filters]
