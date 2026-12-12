"""Profile the organizer KPI CSV and optionally reconcile the team's SQLite marts."""

import argparse
import csv
import hashlib
import io
import json
import sqlite3
from collections import Counter
from contextlib import closing
from pathlib import Path
from tempfile import NamedTemporaryFile

from src.quality import (
    FIELDS,
    KPI_NUMBER_RULES,
    hourly_coverage,
    num,
    timestamp,
    validate,
)

BLANK = {"", "nan", "none", "null"}


def profile_csv(path, start=None, end=None, towers=None):
    raw = path.read_bytes()
    with io.StringIO(raw.decode("utf-8-sig"), newline="") as file:
        reader = csv.DictReader(file, strict=True)
        columns = reader.fieldnames or []
        rows = list(reader)
    missing_columns = sorted(set(FIELDS["kpi"]) - set(columns))
    repeated_columns = sorted(field for field, count in Counter(columns).items() if count > 1)
    keys = Counter()
    valid_rows_by_key = {}
    times = []
    issues = Counter()
    ranges = {field: [] for field in KPI_NUMBER_RULES}
    valid_rows = repeat_count = conflict_count = 0
    exact_rows = set()
    for row in rows:
        identity = tuple(row.get(field) for field in columns)
        if None not in row:
            repeat_count += identity in exact_rows
            exact_rows.add(identity)
        try:
            observed = timestamp(row.get("timestamp"))
        except (ValueError, TypeError, OverflowError):
            pass
        else:
            times.append(observed)
            tower = (row.get("tower_id") or "").strip()
            if tower.lower() not in BLANK:
                keys[tower, observed] += 1
        for field, options in KPI_NUMBER_RULES.items():
            try:
                ranges[field].append(num(row.get(field), **options))
            except (ValueError, TypeError, OverflowError):
                pass
        valid, row_issues = validate("kpi", row)
        issues.update(code for code, _ in row_issues)
        if valid is not None and not repeated_columns:
            valid_rows += 1
            key = valid["tower_id"], valid["timestamp"]
            if key in valid_rows_by_key and valid_rows_by_key[key] != valid:
                conflict_count += 1
            valid_rows_by_key.setdefault(key, valid)

    return {
        "rows": len(rows),
        "columns": columns,
        "missing_required_columns": missing_columns,
        "csv": {
            "sha256": hashlib.sha256(raw).hexdigest(),
            "valid_rows": valid_rows,
            "repeated_columns": repeated_columns,
            "passed": not missing_columns and not repeated_columns and valid_rows > 0,
        },
        "missing": {field: sum(str(row.get(field)).strip().lower() in BLANK for row in rows)
                    for field in columns},
        "duplicate_excess": sum(count - 1 for count in keys.values()),
        "exact_duplicates": repeat_count,
        "conflicting_valid_rows": conflict_count,
        "distinct_towers": len({tower for tower, _ in keys}),
        "timestamp_min": min(times, default=None),
        "timestamp_max": max(times, default=None),
        "invalid_timestamps": len(rows) - len(times),
        "issue_counts": dict(issues),
        "ranges": {field: {
            "min_valid_nonnegative": min(values, default=None), "max_valid_nonnegative": max(values, default=None),
            "invalid_or_missing": len(rows) - len(values),
        } for field, values in ranges.items()},
        "weather": dict(Counter(str(row.get("weather")) for row in rows)),
        "congestion": dict(Counter(str(row.get("congestion")) for row in rows)),
        "kpi_coverage": hourly_coverage(valid_rows_by_key, keys, start, end, towers),
    }


def reconcile_database(path, kpi_sha256=None):
    with closing(sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True)) as db:
        db.execute("BEGIN")
        sources = {}
        for source in FIELDS:
            raw = db.execute("""
                SELECT count(*) FROM bronze AS b JOIN batches AS f ON f.id = b.batch_id WHERE f.source = ?
            """, (source,)).fetchone()[0]
            accepted = db.execute(f"SELECT count(*) FROM silver_{source}").fetchone()[0]
            rejected = db.execute("SELECT count(*) FROM quarantine WHERE source = ?", (source,)).fetchone()[0]
            sources[source] = {"raw": raw, "accepted": accepted, "quarantined": rejected,
                               "balanced": raw == accepted + rejected}

        columns = ", ".join(FIELDS["kpi"])
        changed = db.execute(f"""
            SELECT count(*) FROM (
                SELECT {columns} FROM silver_kpi
                EXCEPT
                SELECT {columns} FROM gold_enriched_hourly
            )
        """).fetchone()[0]
        gold, distinct_keys, weather_count, calendar_count, both = db.execute("""
            SELECT count(*),
                (SELECT count(*) FROM (SELECT DISTINCT tower_id, timestamp FROM gold_enriched_hourly)),
                count(temperature_2m), count(day_type), count(*) FILTER (
                    WHERE temperature_2m IS NOT NULL AND day_type IS NOT NULL
                )
            FROM gold_enriched_hourly
        """).fetchone()
        silver = sources["kpi"]["accepted"]
        weather_available, calendar_available = db.execute("""
            SELECT count(w.timestamp), count(c.day) FROM silver_kpi AS k
            LEFT JOIN silver_weather AS w ON w.timestamp = k.timestamp
            LEFT JOIN silver_calendar AS c ON c.day = substr(k.timestamp, 1, 10)
        """).fetchone()
        enrichment_mismatches = db.execute("""
            SELECT count(*) FROM gold_enriched_hourly AS g
            LEFT JOIN silver_weather AS w ON w.timestamp = g.timestamp
            LEFT JOIN silver_calendar AS c ON c.day = substr(g.timestamp, 1, 10)
            WHERE g.temperature_2m IS NOT w.temperature_2m
                OR g.precipitation IS NOT w.precipitation
                OR g.wind_speed_10m IS NOT w.wind_speed_10m
                OR g.relative_humidity_2m IS NOT w.relative_humidity_2m
                OR g.day_type IS NOT c.day_type
                OR g.is_workday IS NOT c.is_workday
        """).fetchone()[0]
        kpi_preserved = silver == gold == distinct_keys and changed == 0
        match_counts_agree = (weather_count, calendar_count) == (weather_available, calendar_available)
        report = {
            "sources": sources,
            "join": {
                "silver_kpi_rows": silver, "gold_kpi_rows": gold, "gold_distinct_keys": distinct_keys,
                "original_rows_missing_or_changed": changed, "weather_matches": weather_count,
                "calendar_matches": calendar_count, "both_matches": both,
                "weather_missing": gold - weather_count, "calendar_missing": gold - calendar_count,
                "kpi_preserved": kpi_preserved, "match_counts_agree": match_counts_agree,
                "enrichment_mismatches": enrichment_mismatches,
            },
            "passed": (kpi_preserved and match_counts_agree and enrichment_mismatches == 0
                       and all(source["balanced"] for source in sources.values())),
        }
        if kpi_sha256 is not None:
            report["file_loaded"] = db.execute(
                "SELECT 1 FROM batches WHERE source = 'kpi' AND sha256 = ?", (kpi_sha256,)
            ).fetchone() is not None
        return report


def report_destination(out, csv_path, db_path):
    destination = out.resolve()
    inputs = [("file (CSV)", csv_path)]
    if db_path is not None:
        inputs.append(("--db", db_path))
        # SQLite may create these beside the database while a connection is open.
        inputs.extend(("--db (" + suffix + ")", Path(str(db_path.resolve()) + suffix))
                      for suffix in ("-wal", "-shm", "-journal"))
    for name, path in inputs:
        if destination == path.resolve() or (destination.exists() and path.exists() and destination.samefile(path)):
            raise ValueError(f"--out conflicts with {name}: {out}")
    return destination


def write_report(destination, result):
    destination.parent.mkdir(parents=True, exist_ok=True)
    with NamedTemporaryFile(dir=destination.parent, mode="w", encoding="utf-8", delete=False) as temporary:
        temporary_path = Path(temporary.name)
        try:
            temporary.write(result + "\n")
            temporary.close()
            temporary_path.replace(destination)
        finally:
            temporary_path.unlink(missing_ok=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("file", type=Path)
    parser.add_argument("--out", type=Path)
    parser.add_argument("--start", help="expected start hour, inclusive, Moscow time if offset is omitted")
    parser.add_argument("--end", help="expected end hour, exclusive")
    parser.add_argument("--towers", nargs="+", help="expected tower IDs")
    parser.add_argument("--db", type=Path, help="optionally check the warehouse with read-only SQLite access")
    args = parser.parse_args()
    try:
        destination = report_destination(args.out, args.file, args.db) if args.out else None
        report = profile_csv(args.file, args.start, args.end, args.towers)
        if args.db is not None:
            warehouse = reconcile_database(args.db, report["csv"]["sha256"])
            report["warehouse"] = warehouse
            report["passed"] = report["csv"]["passed"] and warehouse["file_loaded"] and warehouse["passed"]
        result = json.dumps(report, ensure_ascii=False, indent=2)
        if destination is not None:
            write_report(destination, result)
    except (OSError, sqlite3.Error, csv.Error, ValueError) as error:
        parser.exit(1, f"{error}\n")
    print(result)
    return 0 if report.get("passed", True) else 1


if __name__ == "__main__":
    raise SystemExit(main())
