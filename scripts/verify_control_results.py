
import json
from pathlib import Path
from decimal import Decimal
from datetime import date, timedelta, datetime, timezone

ROOT = Path(__file__).resolve().parents[1]
RESULTS = ROOT / "results" / "experiment_01"

selected = json.loads(
    (RESULTS / "selected_runs.json").read_text(
        encoding="utf-8"
    )
)

report = json.loads(
    (RESULTS / "report.json").read_text(
        encoding="utf-8"
    )
)
def normalize_week(value):
    return datetime.fromtimestamp(
        int(value),
        tz=timezone.utc
    ).date().isoformat()
expected_units = {
    "P001": [50, 50, 50, 50, 50],
    "P002": [20, 35, 50, 65, 80],
    "P003": [80, 65, 50, 35, 20],
    "P004": [35, 35, 110, 35, 35]
}

expected_signals = {
    "P001": ["STABLE", "STABLE", "STABLE"],
    "P002": ["GROWTH", "GROWTH", "GROWTH"],
    "P003": ["DECLINE", "DECLINE", "DECLINE"],
    "P004": ["SPIKE", "STABLE", "STABLE"]
}

weeks = [
    str(date(2026, 1, 5) + timedelta(weeks=i))
    for i in range(5)
]

units_control = {
    (product, weeks[i]): units
    for product, values in expected_units.items()
    for i, units in enumerate(values)
}

signals_control = {
    (product, weeks[i + 2]): signal
    for product, values in expected_signals.items()
    for i, signal in enumerate(values)
}

expected_revenue = Decimal("549885.80")

selected_ids = {
    run["run_id"] for run in selected
}

results = []

print("\n===== CONTROL RESULTS =====\n")

for run in report["runs"]:

    if run["run_id"] not in selected_ids:
        continue

    summary = run["summary"]

    actual_units = {
        (
            row["product_id"],
            normalize_week(row["window_start"])
        ): row["units_sold"]
        for row in run["products"]
    }

    actual_signals = {}

    for row in run["trends"]:

        week = normalize_week(
            row.get("window_start",
                    row.get("week_start"))
        )

        if week in weeks[2:]:
            actual_signals[
                (row["product_id"], week)
            ] = row["signal"]

    checks = {
        "event_count":
            summary["event_count"] == 1000,

        "unique_orders":
            summary["unique_orders"] == 1000,

        "units_sold":
            summary["units_sold"] == 1000,

        "revenue":
            Decimal(str(summary["revenue"]))
            == expected_revenue,

        "weekly_product_units":
            actual_units == units_control,

        "demand_signals":
            actual_signals == signals_control
    }

    passed = all(checks.values())

    results.append({
        "run_id": run["run_id"],
        "load_profile": run["load_profile"],
        "checks": checks,
        "passed": passed
    })

    print(run["run_id"])

    for name, result in checks.items():
        status = "PASS" if result else "FAIL"
        print(f"  {name:24} {status}")

    print()

passed_count = sum(r["passed"] for r in results)

print(f"Passed runs: {passed_count}/{len(results)}")

with (RESULTS / "control_check_v2.json").open(
    "x", encoding="utf-8"
) as f:
    json.dump(results, f, indent=2)

if (
    len(results) != 9
    or passed_count != 9
    or {r["run_id"] for r in results} != selected_ids
):
    raise RuntimeError("Control verification failed")

print("ALL CONTROL CHECKS PASSED")
