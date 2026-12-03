"""Database schema and sample data for the delivery daily-report service.

The seeded ``waybills`` table is a *mixed large/small station* sample:

* the original SHA / BJ / GZ rows are kept verbatim (SHA: 4 pieces,
  weight 51.500 kg);
* ``BIG`` is a large hub station with 10_000 deterministic waybills (the
  table is dominated by this station, so its piece-count plan legitimately
  prefers a sequential scan);
* ``SML`` / ``TINY`` are small stations with only a handful of waybills.
  For those sites the planner chooses the original ``idx_waybills_site``
  index — an index-only scan for the piece-count query, which never touches
  the ``weight_kg`` column.
"""

SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS waybills (
    id          BIGSERIAL PRIMARY KEY,
    waybill_no  TEXT NOT NULL UNIQUE,
    site_code   TEXT NOT NULL,
    weight_kg   NUMERIC(12, 3) NOT NULL,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);
-- The original station index. The piece-count report is designed to scan
-- only this index (count(*) needs no column beyond site_code).
CREATE INDEX IF NOT EXISTS idx_waybills_site ON waybills(site_code);

CREATE TABLE IF NOT EXISTS report_calibers (
    version      INTEGER PRIMARY KEY,
    metric       TEXT NOT NULL CHECK (metric IN ('piece_count', 'total_weight_kg')),
    label        TEXT NOT NULL,
    published_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
"""

# Original built-in waybill sample: three sites, several shipments each.
ORIGINAL_WAYBILLS = [
    # (waybill_no, site_code, weight_kg)
    ("WB-1001", "SHA", 12.5),
    ("WB-1002", "SHA", 3.25),
    ("WB-1003", "SHA", 27.0),
    ("WB-1004", "SHA", 8.75),
    ("WB-2001", "BJ",  5.0),
    ("WB-2002", "BJ",  19.4),
    ("WB-2003", "BJ",  2.1),
    ("WB-3001", "GZ",  33.625),
    ("WB-3002", "GZ",  7.875),
]

# Explicit small stations: a few rows each, with hand-known totals.
SMALL_STATION_WAYBILLS = [
    # SML: 3 pieces, total weight 7.750 kg
    ("WB-SML-001", "SML", 1.25),
    ("WB-SML-002", "SML", 4.5),
    ("WB-SML-003", "SML", 2.0),
    # TINY: 2 pieces, total weight 11.000 kg
    ("WB-TINY-001", "TINY", 9.9),
    ("WB-TINY-002", "TINY", 1.1),
]

BIG_STATION_CODE = "BIG"
BIG_STATION_PIECES = 10_000


def _big_station_waybills(n: int = BIG_STATION_PIECES) -> list[tuple[str, str, float]]:
    """Deterministic large-station sample (stable across restarts)."""
    rows: list[tuple[str, str, float]] = []
    for g in range(1, n + 1):
        # Deterministic pseudo weights in [0.500, 25.250] kg, 3 decimals.
        weight = round(0.5 + ((g * 37) % 100) * 0.25, 3)
        rows.append((f"WB-BIG-{g:06d}", BIG_STATION_CODE, weight))
    return rows


# Full mixed sample: original sites + explicit small stations + one big hub.
SEED_WAYBILLS = (
    ORIGINAL_WAYBILLS
    + SMALL_STATION_WAYBILLS
    + _big_station_waybills()
)

SEED_CALIBERS = [
    # version 1: 按件数（旧口径）
    (1, "piece_count", "按件数统计"),
    # version 2: 按重量（新口径，配送日报切换口径）
    (2, "total_weight_kg", "按重量(kg)统计"),
]


async def init_db(conn) -> None:
    """Create schema and seed sample data. Idempotent."""
    async with conn.transaction():
        await conn.execute(SCHEMA_SQL)
        async with conn.cursor() as cur:
            await cur.executemany(
                "INSERT INTO waybills(waybill_no, site_code, weight_kg) "
                "VALUES (%s, %s, %s) ON CONFLICT (waybill_no) DO NOTHING",
                SEED_WAYBILLS,
            )
            await cur.executemany(
                "INSERT INTO report_calibers(version, metric, label) "
                "VALUES (%s, %s, %s) ON CONFLICT (version) DO NOTHING",
                SEED_CALIBERS,
            )
        # Fresh statistics so the planner picks idx_waybills_site for the
        # small stations immediately after seeding (no waiting for autovacuum).
        await conn.execute("ANALYZE waybills")
