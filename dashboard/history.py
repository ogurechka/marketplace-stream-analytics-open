
import json
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
REPORT = ROOT / "results" / "history" / "report.json"


def build_history_report():

    with REPORT.open(encoding="utf-8") as f:
        report = json.load(f)

    if not report["summary"]["event_count"]:
        raise ValueError("Historical report is empty")

    return report
