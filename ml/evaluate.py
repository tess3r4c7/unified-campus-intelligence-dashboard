"""Score the anomaly detector against the anomalies the simulator planted.

The simulator (backfill mode, --anomalies K --truth-file ml/ground_truth.json)
records exactly which (location, date, hour) slots it tampered with. That gives
us labels for an otherwise unsupervised problem, so we can report honest
precision / recall instead of "it flagged some hours".

Metrics:
  * precision@budget - of the hours flagged (contamination budget), how many were planted
  * recall@budget    - of the planted anomalies, how many were flagged
  * average precision (AP) - threshold-free: area under the precision-recall curve
                             of the anomaly score. Random guessing scores ~= the base rate.

Both the seasonal detector (current) and the naive raw-totals detector (first
version) are evaluated on the same data for comparison.

Usage:
    .\\.venv\\Scripts\\python -m ml.evaluate --truth-file ml\\ground_truth.json
"""
import argparse
import json
from pathlib import Path

from sklearn.metrics import average_precision_score

from ml.anomaly_detection import DEFAULT_CONTAMINATION, POSTGRES_DSN, fetch_hourly, naive_scores, score_rows


def _labels(rows, truth):
    planted = {(a["location"], a["date"], a["hour"]): a["type"] for a in truth["anomalies"]}
    return [1 if (r["location"], str(r["date_key"]), r["hour"]) in planted else 0 for r in rows], planted


def _at_budget(scores, labels, budget):
    """Flag the `budget` fraction of lowest scores (most anomalous) and compute precision/recall."""
    k = max(1, round(budget * len(scores)))
    flagged = set(sorted(range(len(scores)), key=lambda i: scores[i])[:k])
    tp = sum(labels[i] for i in flagged)
    return {"flagged": k, "true_positives": tp,
            "precision": round(tp / k, 3), "recall": round(tp / max(sum(labels), 1), 3)}


def evaluate(truth_file: str, budget: float = DEFAULT_CONTAMINATION, dsn: str = POSTGRES_DSN) -> dict:
    truth = json.loads(Path(truth_file).read_text(encoding="utf-8"))
    rows = fetch_hourly(dsn)
    labels, planted = _labels(rows, truth)

    seasonal = score_rows(rows, contamination=budget)
    s_scores = [r["anomaly_score"] for r in seasonal]
    n_scores = naive_scores(rows)

    # sklearn's AP expects "higher = more positive"; anomaly scores are "lower = stranger".
    def ap(scores):
        return round(average_precision_score(labels, [-s for s in scores]), 3)

    missed = [
        {"location": r["location"], "date": str(r["date_key"]), "hour": r["hour"],
         "type": planted[(r["location"], str(r["date_key"]), r["hour"])],
         "total_in": r["total_in"], "total_out": r["total_out"], "expected_in": round(r["expected_in"])}
        for r, y in zip(seasonal, labels) if y and not r["is_anomaly"]
    ]
    by_type = {}
    for r, y in zip(seasonal, labels):
        if y:
            t = planted[(r["location"], str(r["date_key"]), r["hour"])]
            hit = by_type.setdefault(t, [0, 0])
            hit[0] += r["is_anomaly"]
            hit[1] += 1

    return {
        "simulated": True,
        "hours_evaluated": len(rows),
        "planted_anomalies": sum(labels),
        "planted_in_truth_file": len(truth["anomalies"]),
        "base_rate": round(sum(labels) / len(rows), 4),
        "alert_budget": budget,
        "seasonal_detector": {"average_precision": ap(s_scores), **_at_budget(s_scores, labels, budget),
                              "recall_by_type": {t: f"{h}/{n}" for t, (h, n) in by_type.items()}},
        "naive_detector": {"average_precision": ap(n_scores), **_at_budget(n_scores, labels, budget)},
        "missed_by_seasonal": missed,
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--truth-file", default="ml/ground_truth.json")
    parser.add_argument("--budget", type=float, default=DEFAULT_CONTAMINATION)
    args = parser.parse_args()
    print(json.dumps(evaluate(args.truth_file, args.budget), indent=2))


if __name__ == "__main__":
    main()
