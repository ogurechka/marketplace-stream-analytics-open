
import csv
import json
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
RESULTS = ROOT / "results" / "experiment_01"


def read_json(filename):

    with (RESULTS / filename).open(
        encoding="utf-8"
    ) as f:
        return json.load(f)


def read_csv(filename):

    with (RESULTS / filename).open(
        encoding="utf-8"
    ) as f:

        rows = list(csv.DictReader(f))

    result = []

    for row in rows:

        converted = {}

        for key, value in row.items():

            if key in ("run_id", "load_profile"):
                converted[key] = value

            else:
                converted[key] = float(value)

        result.append(converted)

    return result


def build_experiment_report():

    selected = read_json("selected_runs.json")

    consistency = read_json(
        "consistency_check.json"
    )

    control = read_json(
        "control_check_v2.json"
    )

    measurements = read_csv(
        "run_metrics.csv"
    )

    performance = read_csv(
        "performance_summary.csv"
    )

    control_total = sum(
        len(row["checks"])
        for row in control
    )

    control_passed = sum(
        sum(bool(v) for v in row["checks"].values())
        for row in control
    )

    return {
        "experiment_id": "experiment_01",

        "summary": {
            "runs": len(selected),

            "events": sum(
                row["event_count"]
                for row in selected
            ),

            "consistency_passed":
                consistency["passed"],

            "consistency_total":
                consistency["total"],

            "control_passed": control_passed,

            "control_total": control_total
        },

        "selected_runs": selected,
        "measurements": measurements,
        "performance": performance,
        "consistency": consistency,
        "control": control
    }
