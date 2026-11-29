"""pgq upgrade widens legacy int4 id columns to BIGINT (#671)."""

from __future__ import annotations

from pgqueuer import db, queries
from test.helpers import id_data_type, simulate_legacy_serial, widened_id_tables


async def test_upgrade_widens_legacy_int_id_columns(apgdriver: db.Driver) -> None:
    """A pre-existing int4 id is migrated to bigint, and re-running is a no-op."""
    q = queries.Queries(apgdriver)

    # Simulate a legacy install whose id columns are still int4 SERIAL.
    for table in widened_id_tables():
        await simulate_legacy_serial(apgdriver, table)
        assert await id_data_type(apgdriver, table) == "integer"

    await q.upgrade()
    for table in widened_id_tables():
        assert await id_data_type(apgdriver, table) == "bigint"

    # Idempotent: a second upgrade leaves the already-widened columns alone.
    await q.upgrade()
    for table in widened_id_tables():
        assert await id_data_type(apgdriver, table) == "bigint"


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
