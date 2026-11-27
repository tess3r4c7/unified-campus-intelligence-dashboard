"""Unsupervised anomaly detection on hourly campus footfall (`marts.fact_footfall_hourly`).

Why "seasonal" features matter
------------------------------
Footfall has a strong daily rhythm: the library is always busy at 21:00 and
empty at 08:00. A model that looks at raw totals flags every normal evening
peak as an "anomaly". So each hour is first compared with its own baseline:

    baseline = median total_in for the same (location, hour of day, weekday/weekend)
    z_in     = (total_in - baseline) / robust_spread        (robust z, uses MAD)

Features fed to IsolationForest (one global model, all features in comparable units):
    1. z_in        - inflow vs. its seasonal baseline    (crowd surge / drop)
    2. z_ticks     - sensor ticks vs. their baseline      (sensor sending too much / too little)
    3. dir_z       - binomial-style directional z-score:  (in - out) / sqrt(in + out + 100)
                     Shrinks coin-flip noise on tiny 2-tick hours while spiking
                     strongly when a busy gate sensor gets stuck in one direction.

`contamination` is an alert budget: the fraction of hours we are willing to
alert on (default 2%, roughly 1-2 alerts per day across 6 locations).

Results are written to `marts.fact_footfall_anomalies` (full rebuild in one
transaction) and served by FastAPI / Streamlit. `ml/evaluate.py` scores the
detector against the anomalies the simulator planted (ground truth).

Usage:
    .\\.venv\\Scripts\\python -m ml.anomaly_detection
"""
import argparse
import json
import math
import os
import statistics
import time
from typing import Any, Optional

import psycopg
from psycopg.rows import dict_row
from sklearn.ensemble import IsolationForest

POSTGRES_DSN = os.getenv("POSTGRES_DSN", "postgresql://campus:campus@localhost:5433/campus")
DEFAULT_CONTAMINATION = 0.02
MODEL_NAME = "IsolationForest(n_estimators=200) on seasonal robust-z features"

FETCH_SQL = """
SELECT f.location_id, dl.location_name AS location, f.date_key, f.hour, dd.is_weekend,
       f.total_in, f.total_out, f.net_flow, f.reading_count
  FROM marts.fact_footfall_hourly f
  JOIN marts.dim_location dl ON dl.location_id = f.location_id
  JOIN marts.dim_date dd     ON dd.date_key = f.date_key
 ORDER BY f.location_id, f.date_key, f.hour
"""

INSERT_SQL = """
INSERT INTO marts.fact_footfall_anomalies (
    location_id, date_key, hour, total_in, total_out, net_flow, reading_count,
    expected_in, z_score, anomaly_score, is_anomaly, anomaly_reason
) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
"""


def _robust_z(value: float, values: list[float]) -> tuple[float, float]:
    """Return (median, robust z of value). MAD-based so one outlier can't hide itself."""
    med = statistics.median(values)
    mad = statistics.median(abs(v - med) for v in values)
    # 1.4826 * MAD estimates the std-dev for normal data. Floor the spread so a
    # group of near-identical values doesn't turn tiny wiggles into huge z.
    spread = max(1.4826 * mad, 0.10 * abs(med), 1.0)
    return med, (value - med) / spread


def seasonal_features(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Add expected_in, z_in, z_ticks, dir_z, imbalance to each row (baseline per location/hour/day-type)."""
    groups: dict[tuple, list[dict[str, Any]]] = {}
    for r in rows:
        groups.setdefault((r["location_id"], r["hour"], r["is_weekend"]), []).append(r)

    out = []
    for r in rows:
        g = groups[(r["location_id"], r["hour"], r["is_weekend"])]
        ins = [float(x["total_in"]) for x in g]
        ticks = [float(x["reading_count"]) for x in g]
        expected_in, z_in = _robust_z(float(r["total_in"]), ins)
        _, z_ticks = _robust_z(float(r["reading_count"]), ticks)
        total = r["total_in"] + r["total_out"]
        imbalance = (r["total_in"] - r["total_out"]) / total if total else 0.0
        # Sample-size-aware directional z: avoids flagging a quiet 2-tick hour (30 in, 0 out)
        # while giving ~10-35 on a genuinely stuck busy gate (500-1500 in, 0 out).
        dir_z = (r["total_in"] - r["total_out"]) / math.sqrt(total + 100.0)
        out.append({
            **r,
            "expected_in": expected_in,
            "z_in": z_in,
            "z_ticks": z_ticks,
            "dir_z": dir_z,
            "imbalance": imbalance,
        })
    return out


def explain(r: dict[str, Any]) -> str:
    """Human-readable reason for a flagged hour, from its strongest feature."""
    if abs(r["dir_z"]) >= 8.0 and abs(r["imbalance"]) >= 0.5:
        side = "in" if r["imbalance"] > 0 else "out"
        return f"Direction imbalance: {abs(r['imbalance']):.0%} net {side} (possible stuck sensor)"
    if r["z_in"] >= 0:
        return f"Crowd surge: inflow {r['total_in']} vs expected ~{r['expected_in']:.0f} (+{r['z_in']:.1f} robust z)"
    return f"Abnormal drop: inflow {r['total_in']} vs expected ~{r['expected_in']:.0f} ({r['z_in']:.1f} robust z)"


def score_rows(
    rows: list[dict[str, Any]],
    contamination: float = DEFAULT_CONTAMINATION,
    random_state: int = 42,
) -> list[dict[str, Any]]:
    """Seasonal features + IsolationForest. Returns rows with anomaly_score, is_anomaly, anomaly_reason."""
    if not rows:
        return []
    feats = seasonal_features(rows)
    x = [[r["z_in"], r["z_ticks"], r["dir_z"]] for r in feats]
    clf = IsolationForest(n_estimators=200, contamination=contamination, random_state=random_state)
    preds = clf.fit_predict(x)            # -1 = anomaly, 1 = normal
    scores = clf.decision_function(x)     # < 0 = more anomalous than the contamination threshold
    out = []
    for r, pred, score in zip(feats, preds, scores):
        is_anom = bool(pred == -1)
        out.append({
            **r,
            "z_score": round(r["z_in"], 2),
            "anomaly_score": round(float(score), 4),
            "is_anomaly": is_anom,
            "anomaly_reason": explain(r) if is_anom else "Normal pattern",
        })
    return out


def naive_scores(rows: list[dict[str, Any]], random_state: int = 42) -> list[float]:
    """Baseline for comparison only: IsolationForest per location on RAW totals (no seasonality).

    This was the first version of the detector. ml/evaluate.py shows why it was replaced.
    """
    by_loc: dict[int, list[int]] = {}
    for i, r in enumerate(rows):
        by_loc.setdefault(r["location_id"], []).append(i)
    scores = [0.0] * len(rows)
    for idx in by_loc.values():
        x = [[rows[i]["total_in"], rows[i]["total_out"], abs(rows[i]["net_flow"]), rows[i]["reading_count"]]
             for i in idx]
        clf = IsolationForest(n_estimators=200, random_state=random_state).fit(x)
        for i, s in zip(idx, clf.decision_function(x)):
            scores[i] = float(s)
    return scores


def fetch_hourly(dsn: str = POSTGRES_DSN) -> list[dict[str, Any]]:
    with psycopg.connect(dsn, row_factory=dict_row, connect_timeout=3) as conn:
        return list(conn.execute(FETCH_SQL).fetchall())


def run_anomaly_detection(
    contamination: float = DEFAULT_CONTAMINATION,
    persist: bool = True,
    dsn: str = POSTGRES_DSN,
) -> dict[str, Any]:
    """Score every location-hour and (optionally) rebuild marts.fact_footfall_anomalies."""
    t0 = time.perf_counter()
    scored = score_rows(fetch_hourly(dsn), contamination=contamination)
    if persist:
        with psycopg.connect(dsn, connect_timeout=3) as conn, conn.transaction(), conn.cursor() as cur:
            # Full rebuild, same pattern as the fact tables: readers see either the
            # old scores or the new ones, never a half-written mix or stale rows.
            cur.execute("TRUNCATE marts.fact_footfall_anomalies")
            cur.executemany(INSERT_SQL, [
                (r["location_id"], r["date_key"], r["hour"], r["total_in"], r["total_out"], r["net_flow"],
                 r["reading_count"], round(r["expected_in"], 1), r["z_score"], r["anomaly_score"],
                 r["is_anomaly"], r["anomaly_reason"])
                for r in scored
            ])
    anomalies = sorted((r for r in scored if r["is_anomaly"]), key=lambda r: r["anomaly_score"])
    return {
        "simulated": True,
        "model": MODEL_NAME,
        "contamination": contamination,
        "total_hours_evaluated": len(scored),
        "anomalies_detected": len(anomalies),
        "elapsed_ms": round((time.perf_counter() - t0) * 1000, 1),
        "anomalies": anomalies,
    }


def query_anomalies(
    location: Optional[str] = None,
    only_anomalies: bool = True,
    dsn: str = POSTGRES_DSN,
) -> list[dict[str, Any]]:
    """Read persisted scores. Empty list if the detector hasn't run yet (no hidden side effects)."""
    with psycopg.connect(dsn, row_factory=dict_row, connect_timeout=3) as conn:
        return list(conn.execute(
            """
            SELECT dl.location_name AS location, a.date_key, a.hour, dd.is_weekend,
                   a.total_in, a.total_out, a.net_flow, a.reading_count,
                   a.expected_in::float8 AS expected_in, a.z_score::float8 AS z_score,
                   a.anomaly_score::float8 AS anomaly_score, a.is_anomaly, a.anomaly_reason
              FROM marts.fact_footfall_anomalies a
              JOIN marts.dim_location dl ON dl.location_id = a.location_id
              JOIN marts.dim_date dd     ON dd.date_key = a.date_key
             WHERE (%s::text IS NULL OR dl.location_name = %s)
               AND (NOT %s::boolean OR a.is_anomaly)
             ORDER BY a.is_anomaly DESC, a.anomaly_score ASC, a.date_key DESC, a.hour ASC
            """,
            (location, location, only_anomalies),
        ).fetchall())


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--contamination", type=float, default=DEFAULT_CONTAMINATION,
                        help="alert budget: fraction of hours to flag (default 0.02)")
    args = parser.parse_args()
    result = run_anomaly_detection(contamination=args.contamination, persist=True)
    print(json.dumps({
        **{k: v for k, v in result.items() if k != "anomalies"},
        "top_10": [
            {"location": r["location"], "date": str(r["date_key"]), "hour": r["hour"],
             "total_in": r["total_in"], "total_out": r["total_out"], "expected_in": round(r["expected_in"]),
             "anomaly_score": r["anomaly_score"], "reason": r["anomaly_reason"]}
            for r in result["anomalies"][:10]
        ],
    }, indent=2))


if __name__ == "__main__":
    main()
