from datetime import datetime, date, timezone, timedelta
import math

MOSCOW = timezone(timedelta(hours=3))
FIELDS = {
    "kpi": ("timestamp", "tower_id", "users_connected", "download_speed", "upload_speed", "latency", "weather", "congestion"),
    "weather": ("timestamp", "temperature_2m", "precipitation", "wind_speed_10m", "relative_humidity_2m"),
    "calendar": ("day", "day_type", "is_workday"),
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
        "kpi": {"timestamp": timestamp, "users_connected": lambda x: num(x, True),
                "download_speed": num, "upload_speed": num, "latency": num,
                "congestion": lambda x: num(x, True, 1)},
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
    if kind == "calendar":
        expected = {"workday":1, "shortened_workday":1, "holiday":0, "weekend":0, "nonworking":0}
        if out["day_type"] not in expected or expected.get(out["day_type"]) != out["is_workday"]:
            issues.append(("domain", "day_type/is_workday"))
    return (None, issues) if issues else (out, [])
