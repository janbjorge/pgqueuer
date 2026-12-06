"""pgq upgrade widens legacy int4 id columns to BIGINT (#671)."""

from __future__ import annotations

from pgqueuer import db, queries
from test.helpers import simulate_legacy_serial, widened_id_tables


async def test_upgrade_widens_legacy_serial_sequence(apgdriver: db.Driver) -> None:
    """Widening the column alone is not enough; the SERIAL sequence caps at 2^31-1 too."""
    q = queries.Queries(apgdriver)
    table = widened_id_tables()[0]
    int4_max = 2**31 - 1
    await simulate_legacy_serial(apgdriver, table)
    await apgdriver.execute(f"SELECT setval('{table}_id_seq', {int4_max - 1});")

    await q.upgrade()

    ids = await q.enqueue(["ep"] * 2, [b"a", b"b"], [0] * 2)
    assert [int(x) for x in ids] == [int4_max, int4_max + 1]
