
import csv

source = "data/processed/sales_events_10000.csv"
target = "data/processed/sales_events_10000_with_ids.csv"

with open(source, "r", encoding="utf-8", newline="") as src:
    reader = csv.DictReader(src)
    fieldnames = ["event_id"] + reader.fieldnames

    with open(target, "w", encoding="utf-8", newline="") as dst:
        writer = csv.DictWriter(dst, fieldnames=fieldnames)
        writer.writeheader()

        for number, row in enumerate(reader, start=1):
            row["event_id"] = f"EVT-{number:06d}"
            writer.writerow(row)

print(f"Created: {target}")
print(f"Events processed: {number}")
