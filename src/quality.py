"""Validation of observed KPI schema and proposed event/reference schemas."""
from datetime import datetime, timezone
import math

FIELDS = {
    "kpi": ("timestamp", "tower_id", "users_connected", "download_speed", "upload_speed", "latency", "weather", "congestion"),
    "events": ("event_id", "cell_id", "event_timestamp", "event_type", "severity", "description", "resolution_status"),
    "infra": ("cell_id", "region", "city", "technology", "installation_date", "equipment_type", "vendor"),
}

def timestamp(value):
    s = str(value).strip()
    try:
        dt = datetime.fromisoformat(s.replace("Z", "+00:00"))
    except ValueError:
        dt = datetime.strptime(s, "%Y-%m-%d %H:%M:%S")
    return (dt.replace(tzinfo=timezone.utc) if dt.tzinfo is None else dt.astimezone(timezone.utc)).isoformat()

def num(value, integer=False, max_value=None):
    if isinstance(value, bool):
        raise ValueError("boolean is not a numeric measurement")
    n = float(value)
    if not math.isfinite(n) or n < 0 or (integer and not n.is_integer()) or (max_value is not None and n > max_value):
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
        "events": {"event_timestamp": timestamp},
        "infra": {"installation_date": lambda x: datetime.fromisoformat(x).date().isoformat()},
    }[kind]
    for field, converter in converters.items():
        try:
            out[field] = converter(out[field])
        except (ValueError, TypeError, OverflowError):
            issues.append(("type_or_range", field))
    if kind == "infra" and out["technology"] not in ("4G", "5G"):
        issues.append(("domain", "technology"))
    return (None, issues) if issues else (out, [])
