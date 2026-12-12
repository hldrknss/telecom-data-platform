import math
import re
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation

MOSCOW = timezone(timedelta(hours=3))
FIELDS = {
    "kpi": ("timestamp", "tower_id", "users_connected", "download_speed", "upload_speed", "latency", "weather", "congestion"),
    "weather": ("timestamp", "temperature_2m", "precipitation", "wind_speed_10m", "relative_humidity_2m"),
    "calendar": ("day", "day_type", "is_workday"),
}
SQLITE_INT_MAX = 2**63 - 1
KPI_NUMBER_RULES = {
    "users_connected": {"integer": True, "max_value": SQLITE_INT_MAX},
    "download_speed": {},
    "upload_speed": {},
    "latency": {},
    "congestion": {"integer": True, "max_value": 1},
}

def timestamp(value, *, allow_date=False):
    s = str(value).strip()
    if allow_date and re.fullmatch(r"\d{4}-\d{2}-\d{2}", s):
        s += "T00:00"
    match = re.fullmatch(r"(\d{4}-\d{2}-\d{2})[T ](\d{1,2})(:\d{2}.*)", s)
    if not match:
        raise ValueError("expected an explicit hour and minute")
    day, hour, rest = match.groups()
    # fromisoformat truncates fractional seconds beyond microsecond precision.
    if re.search(r"[.,]\d{6}\d*[1-9]", rest):
        raise ValueError("sub-microsecond precision is unsupported")
    dt = datetime.fromisoformat(f"{day}T{hour.zfill(2)}{rest}")
    dt = dt.replace(tzinfo=MOSCOW) if dt.tzinfo is None else dt.astimezone(MOSCOW)
    if dt.minute or dt.second or dt.microsecond:
        raise ValueError("expected hourly timestamp")
    return dt.isoformat()


def num(value, integer=False, max_value=None, min_value: int | None = 0):
    if isinstance(value, bool):
        raise TypeError("boolean is not a measurement")
    if integer:
        try:
            n = Decimal(str(value))
        except InvalidOperation as error:
            raise ValueError("expected an integer") from error
        if not n.is_finite() or n != n.to_integral_value():
            raise ValueError("expected a finite integer")
    else:
        n = float(value)
        if not math.isfinite(n):
            raise ValueError("expected a finite measurement")
    if (min_value is not None and n < min_value) or (max_value is not None and n > max_value):
        raise ValueError("out of range")
    return int(n) if integer else float(n)


def validate(kind, row):
    missing = [k for k in FIELDS[kind] if k not in row]
    if missing:
        return None, [("schema", ",".join(missing))]
    if None in row or "__extra_csv_cells__" in row:
        return None, [("schema", "unexpected extra CSV cells")]
    blank = [k for k in FIELDS[kind] if row[k] is None or str(row[k]).strip().lower() in ("", "nan", "null", "none")]
    if blank:
        return None, [("completeness", ",".join(blank))]
    out: dict[str, str | int | float] = {k: str(row[k]).strip() for k in FIELDS[kind]}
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
        start = datetime.fromisoformat(timestamp(start, allow_date=True))
        end = datetime.fromisoformat(timestamp(end, allow_date=True))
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
    expected_each = (end - start) // one_hour if start is not None and end is not None else 0
    for tower in stations:
        hour = start
        gap_start = None
        measured = 0
        while hour is not None and end is not None and hour <= end:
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
