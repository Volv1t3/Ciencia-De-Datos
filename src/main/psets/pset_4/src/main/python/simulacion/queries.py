"""Feature reads never select truth; labels have a separate evaluation-only query."""
import re


def identifier(value: str, parts: int = 1) -> str:
    expression=r"[A-Za-z_][A-Za-z0-9_]*"
    if not re.fullmatch(r"\.".join([expression]*parts),value):
        raise ValueError("Invalid SQL identifier")
    return value


def feature_query(table: str, columns: list[str], disk_limit: int = 64) -> str:
    identifier(table,3)
    if not 0 <= disk_limit <= 5000:
        raise ValueError("disk_limit must be 0 (full holdout) or <=5000")
    for column in columns:
        identifier(column)
        if column != "DAYS_SINCE_FIRST_SEEN" and not re.fullmatch(r"[RN]_\d+(?:_[A-Z_0-9]+)?",column):
            raise ValueError("Unexpected feature outside MC1 signature")
    limit=f"LIMIT {disk_limit}" if disk_limit else ""
    features=", ".join(f'"{c}"::FLOAT AS "{c}"' for c in columns)
    return f"""
WITH cohort AS (
 SELECT SSD_KEY FROM {table}
 WHERE OBSERVATION_DATE BETWEEN '2019-11-01'::DATE AND '2019-11-30'::DATE
 GROUP BY SSD_KEY ORDER BY SHA2(SSD_KEY,256), SSD_KEY {limit}
), aged AS (
 SELECT o.*, DATEDIFF('day', MIN(o.OBSERVATION_DATE) OVER (
 PARTITION BY o.SSD_KEY ORDER BY o.OBSERVATION_DATE
 ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW), o.OBSERVATION_DATE) AS DAYS_SINCE_FIRST_SEEN
 FROM {table} o JOIN cohort c ON o.SSD_KEY=c.SSD_KEY
)
SELECT SSD_KEY, OBSERVATION_DATE, {features}
FROM aged WHERE OBSERVATION_DATE BETWEEN '2019-11-01'::DATE AND '2019-11-30'::DATE
""".strip()
