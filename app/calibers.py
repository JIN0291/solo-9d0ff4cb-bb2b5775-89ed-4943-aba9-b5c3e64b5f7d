"""Report caliber (口径) definitions and the single per-connection statement.

A caliber snapshot is taken *before* a connection is acquired, so a query
keeps executing under the caliber that was current at admission time even if
a new caliber is published while the query is queued.

Prepared-statement strategy (see ``app/service.py``):

* Every physical PostgreSQL connection prepares the report statement
  **exactly once**, under the stable name :data:`REPORT_STATEMENT_NAME`.
* The statement takes two text parameters: ``$1`` = site code and
  ``$2`` = metric. Switching caliber or publishing a new version only changes
  the ``$2`` value passed at ``EXECUTE`` time — the same prepared statement is
  reused on that physical connection. Only a brand-new physical connection
  (pool open / slot recovery) prepares it again.
* SQL-level ``EXECUTE name ('site', 'metric')`` supplies the arguments as
  literals; PostgreSQL plans each execution with those values folded in, so a
  piece-count execution plans/runs only ``count(*)`` (an index-only scan on
  the original ``idx_waybills_site`` index for small sites — the weight column
  is never referenced), while a weight execution plans/runs only
  ``coalesce(sum(weight_kg), 0)``.
"""
from dataclasses import dataclass


# Stable server-side prepared-statement name. It deliberately carries no
# caliber version: one statement serves every caliber version on a connection.
REPORT_STATEMENT_NAME = "report_daily"

# The one and only report statement prepared on each physical connection.
# Parameter order: ($1 site_code, $2 metric). The metric branches are folded
# by the planner for each EXECUTE (arguments are literals in the SQL-level
# EXECUTE), so only the selected metric's aggregate is ever planned/executed.
REPORT_PREPARE_SQL = f"""
PREPARE {REPORT_STATEMENT_NAME} (text, text) AS
SELECT CASE $2
           WHEN 'piece_count' THEN count(*)::numeric
           WHEN 'total_weight_kg' THEN coalesce(sum(weight_kg), 0)::numeric
           ELSE NULL::numeric
       END AS report_value
FROM waybills
WHERE site_code = $1
""".strip()


@dataclass(frozen=True)
class Caliber:
    version: int
    metric: str
    label: str


# The next metric to use when a new caliber is published.
_NEXT_METRIC = {
    "piece_count": "total_weight_kg",
    "total_weight_kg": "piece_count",
}
_NEXT_LABEL = {
    "piece_count": "按重量(kg)统计",
    "total_weight_kg": "按件数统计",
}


def next_caliber(current: "Caliber") -> tuple[str, str]:
    return _NEXT_METRIC[current.metric], _NEXT_LABEL[current.metric]
