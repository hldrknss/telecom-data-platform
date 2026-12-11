import math
from datetime import date, datetime, timedelta, timezone

MOSCOW = timezone(timedelta(hours=3))
FIELDS = {
    "kpi": ("timestamp", "tower_id", "users_connected", "download_speed", "upload_speed", "latency", "weather", "congestion"),
    "weather": ("timestamp", "temperature_2m", "precipitation", "wind_speed_10m", "relative_humidity_2m"),
    "calendar": ("day", "day_type", "is_workday"),
}
KPI_NUMBER_RULES = {
    "users_connected": {"integer": True},
    "download_speed": {},
    "upload_speed": {},
    "latency": {},
    "congestion": {"integer": True, "max_value": 1},
}

def timestamp(value):
    s = str(value).strip()
    try:
        dt = datetime.fromisoformat(s.replace("Z", "+00:00"))
    except ValueError:
        dt = datetime.strptime(s, "%Y-%m-%d %H:%M:%S")
    dt = dt.replace(tzinfo=MOSCOW) if dt.tzinfo is None else dt.astimezone(MOSCOW)
    if dt.minute or dt.second or dt.microsecond:
        raise ValueError("expected hourly timestamp")
    return dt.isoformat()

def num(value, integer=False, max_value=None, min_value=0):
    if isinstance(value, bool):
        raise ValueError("boolean is not a measurement")
    n = float(value)
    if not math.isfinite(n) or (min_value is not None and n < min_value) or (integer and not n.is_integer()) or (max_value is not None and n > max_value):
        raise ValueError("out of range")
    return int(n) if integer else n

def validate(kind, row):
    missing = [k for k in FIELDS[kind] if k not in row]
    if missing:
        return None, [("schema", ",".join(missing))]
    if None in row or "__extra_csv_cells__" in row:
        return None, [("schema", "unexpected extra CSV cells")]
    blank = [k for k in FIELDS[kind] if row[k] is None or str(row[k]).strip().lower() in ("", "nan", "null", "none")]
    if blank:
        return None, [("completeness", ",".join(blank))]
    out = {k: str(row[k]).strip() for k in FIELDS[kind]}
    issues = []
    converters = {
        "kpi": {"timestamp": timestamp},
        "weather": {"timestamp": timestamp, "temperature_2m": lambda x: num(x,min_value=None),
                    "precipitation": num, "wind_speed_10m": num,
                    "relative_humidity_2m": lambda x: num(x,max_value=100)},
        "calendar": {"day": lambda x: date.fromisoformat(x).isoformat(),
                     "is_workday": lambda x: num(x,True,1)},
    }[kind]
    for field, converter in converters.items():
        try:
            out[field] = converter(out[field])
        except (ValueError, TypeError, OverflowError):
            issues.append(("type_or_range", field))
    if kind == "kpi":
        for field, options in KPI_NUMBER_RULES.items():
            try:
                out[field] = num(row[field], **options)
            except (ValueError, TypeError, OverflowError):
                issues.append(("type_or_range", field))
    if kind == "calendar":
        expected = {"workday":1, "shortened_workday":1, "holiday":0, "weekend":0, "nonworking":0}
        if out["day_type"] not in expected or expected.get(out["day_type"]) != out["is_workday"]:
            issues.append(("domain", "day_type/is_workday"))
    return (None, issues) if issues else (out, [])


def hourly_coverage(keys, observed_keys, start=None, end=None, towers=None):
    """Find intervals without valid KPI in a half-open local-time window."""
    if (start is None) != (end is None):
        raise ValueError("specify both --start and --end")
    one_hour = timedelta(hours=1)
    observed_times = [time for _, time in observed_keys]
    stations = sorted(set(towers) if towers is not None else {tower for tower, _ in observed_keys})
    if start is not None:
        start, end = datetime.fromisoformat(timestamp(start)), datetime.fromisoformat(timestamp(end))
        if start >= end:
            raise ValueError("--end must be after --start")
        window = "declared"
    elif observed_times:
        start = datetime.fromisoformat(min(observed_times))
        end = datetime.fromisoformat(max(observed_times)) + one_hour
        window = "observed"
    else:
        window = "unavailable"

    intervals = []
    by_tower = {}
    expected_each = (end - start) // one_hour if start is not None else 0
    for tower in stations:
        hour = start
        gap_start = None
        measured = 0
        while hour is not None and hour <= end:
            has_kpi = hour < end and (tower, hour.isoformat()) in keys
            if has_kpi or hour == end:
                if gap_start is not None:
                    intervals.append({
                        "tower_id": tower, "start": gap_start.isoformat(), "end_exclusive": hour.isoformat(),
                        "missing_hours": (hour - gap_start) // one_hour,
                    })
                    gap_start = None
                measured += int(has_kpi)
            elif gap_start is None:
                gap_start = hour
            hour += one_hour
        by_tower[tower] = {"expected_hours": expected_each, "measured_hours": measured,
                           "missing_hours": expected_each - measured}
    expected = expected_each * len(stations)
    measured = sum(counts["measured_hours"] for counts in by_tower.values())
    return {
        "window_basis": window,
        "station_basis": "declared" if towers is not None else "observed",
        "start": start.isoformat() if start is not None else None,
        "end_exclusive": end.isoformat() if end is not None else None,
        "expected_hours": expected, "measured_hours": measured, "missing_hours": expected - measured,
        "coverage": measured / expected if expected else None,
        "by_tower": by_tower, "gap_intervals": intervals,
    }
