import csv

source = "data/processed/sales_events_10000_with_ids.csv"
target = "data/processed/sales_events_10000_with_ids_sorted.csv"

with open(source, "r", encoding="utf-8", newline="") as f:
    reader = csv.DictReader(f)
    rows = list(reader)
    fields = reader.fieldnames

rows.sort(key=lambda row: row["event_time"])

with open(target, "w", encoding="utf-8", newline="") as f:
    writer = csv.DictWriter(f, fieldnames=fields)
    writer.writeheader()
    writer.writerows(rows)

print(f"Created: {target}")
print(f"Events: {len(rows)}")
print(f"First event: {rows[0]['event_time']}")
print(f"Last event: {rows[-1]['event_time']}")
