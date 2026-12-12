import argparse
import csv
import hashlib
import io
import json
import logging
import sqlite3
import xml.etree.ElementTree as ET
from contextlib import closing
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

from .quality import FIELDS, SQLITE_INT_MAX, timestamp, validate

BASE = Path(__file__).resolve().parents[1]
LOG = logging.getLogger("telecom")
TABLES = {k:"silver_"+k for k in FIELDS}
MARTS = ("gold_tower_daily","gold_weather_daily","gold_enriched_hourly","gold_network_hourly")

def records(source, path, raw):
    if source == "kpi":
        reader = csv.DictReader(io.StringIO(raw.decode("utf-8-sig"), newline=""))
        if not reader.fieldnames or len(set(reader.fieldnames)) != len(reader.fieldnames):
            raise ValueError(f"Missing or duplicate CSV headers: {path}")
        for row in reader:
            if None in row:
                row["__extra_csv_cells__"] = row.pop(None)
            yield row
    elif source == "weather":
        data = json.loads(raw)
        if data.get("utc_offset_seconds") != 10800:
            raise ValueError("Expected Moscow UTC+03 weather data")
        units = {"time":"iso8601","temperature_2m":"°C","precipitation":"mm",
                 "wind_speed_10m":"km/h","relative_humidity_2m":"%"}
        if any(data.get("hourly_units",{}).get(k)!=v for k,v in units.items()):
            raise ValueError("Unexpected weather units")
        hourly = data["hourly"]
        arrays = [hourly[k] for k in units]
        if not all(isinstance(a,list) for a in arrays) or len({len(a) for a in arrays}) != 1:
            raise ValueError("Unequal or malformed hourly arrays")
        for values in zip(*arrays):
            yield dict(zip(FIELDS["weather"],values))
    elif source == "calendar":
        root = ET.fromstring(raw)
        if root.tag != "calendar" or root.get("lang") != "ru" or root.find("days") is None:
            raise ValueError("Expected Russian production calendar XML")
        year = int(root.attrib["year"])
        overrides = {}
        for element in root.findall("./days/day"):
            month, day = map(int,element.attrib["d"].split("."))
            d = date(year,month,day)
            t = element.attrib["t"]
            if d in overrides or t not in ("1","2","3"):
                raise ValueError("Invalid/duplicate calendar override")
            overrides[d] = (t,element.get("h"))
        # Expand the annual sparse exception calendar to daily grain.
        d = date(year,1,1)
        while d.year == year:
            weekday = d.weekday() < 5
            kind = "workday" if weekday else "weekend"
            if d in overrides:
                t,h = overrides[d]
                kind = {"1":"holiday" if h else ("nonworking" if weekday else "weekend"),
                        "2":"shortened_workday","3":"workday"}[t]
            yield {"day":d.isoformat(),"day_type":kind,"is_workday":int(kind in ("workday","shortened_workday"))}
            d += timedelta(days=1)

def execute_sql(conn, path):

    for stmt in path.read_text(encoding="utf-8").split(";"):
        if stmt.strip():
            conn.execute(stmt)

def ingest(conn, source, path):
    raw = path.read_bytes()
    checksum = hashlib.sha256(raw).hexdigest()
    if conn.execute("SELECT id FROM batches WHERE source=? AND sha256=?", (source,checksum)).fetchone():
        LOG.info("Replay skipped: %s", path)
        return
    rows = list(records(source,path,raw))
    if not rows:
        raise ValueError(f"Empty source: {path}")
    batch = conn.execute("INSERT INTO batches(source,sha256,filename,row_count,loaded_at,raw_file) VALUES (?,?,?,?,?,?)",
                         (source,checksum,path.name,len(rows),datetime.now(UTC).isoformat(),raw)).lastrowid
    conn.executemany("INSERT INTO bronze(batch_id,row_number,payload) VALUES(?,?,?)",
                     ((batch,n,json.dumps(r,ensure_ascii=False)) for n,r in enumerate(rows,1)))
    LOG.info("Ingested %s: %d rows", source,len(rows))

def rebuild(conn, as_of, max_age_hours):
    for table in (*TABLES.values(),"quarantine","quality_monitor"):
        conn.execute(f"DELETE FROM {table}")
    keys = set()
    late = {"kpi":0,"weather":0}
    watermarks = {}
    batch_peaks = {}
    for kind, table in TABLES.items():
        query = """SELECT b.id,b.payload,f.id AS batch_id FROM bronze b JOIN batches f ON b.batch_id=f.id
                   WHERE f.source=? ORDER BY f.id,b.row_number"""
        for raw_id, payload, batch in conn.execute(query,(kind,)):
            row = json.loads(payload)
            if not isinstance(row,dict):
                clean, issues = None,[("schema","expected object")]
            else:
                clean, issues = validate(kind,row)
            if clean is not None:
                key = (kind,clean["tower_id"],clean["timestamp"]) if kind=="kpi" else (kind,clean["timestamp" if kind=="weather" else "day"])
                if key in keys:
                    issues.append(("uniqueness","duplicate business key; first valid record wins"))
                if not issues:
                    keys.add(key)
                    cols = FIELDS[kind]
                    conn.execute(f"INSERT INTO {table}({','.join(cols)}) VALUES({','.join('?' for _ in cols)})",tuple(clean[c] for c in cols))
                    if kind in late:
                        ts = clean["timestamp"]
                        prev = watermarks.get(kind)
                        if prev is None or prev[0]!=batch:
                            if prev:
                                batch_peaks[kind] = max(batch_peaks.get(kind,""),prev[1])
                            watermarks[kind] = (batch,ts)
                        else:
                            watermarks[kind] = (batch,max(prev[1],ts))
                        if ts < batch_peaks.get(kind,""):
                            late[kind]+=1
            if issues:
                conn.execute("INSERT INTO quarantine VALUES(?,?,?,?)",(raw_id,kind,json.dumps(issues,ensure_ascii=False),payload))
    latest = {k:conn.execute(f"SELECT MAX({col}) FROM {TABLES[k]}").fetchone()[0] for k,col in (("kpi","timestamp"),("weather","timestamp"))}
    reference = timestamp(as_of, allow_date=True) if as_of else max((v for v in latest.values() if v),default=None)
    for k,t in latest.items():
        age = (datetime.fromisoformat(reference)-datetime.fromisoformat(t)).total_seconds()/3600 if reference and t else None
        status = "missing" if age is None else ("future" if age<0 else ("stale" if age>max_age_hours else "fresh"))
        conn.execute("INSERT INTO quality_monitor VALUES(?,?,?,?,?)",(k,reference,t,age,status))
    execute_sql(conn,BASE/"sql/marts.sql")
    summary = {}
    for k, table in TABLES.items():
        raw = conn.execute("SELECT COUNT(*) FROM bronze b JOIN batches f ON f.id=b.batch_id WHERE f.source=?",(k,)).fetchone()[0]
        accepted = conn.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0]
        rejected = conn.execute("SELECT COUNT(*) FROM quarantine WHERE source=?",(k,)).fetchone()[0]
        assert raw == accepted+rejected
        summary[k] = {"raw":raw,"accepted":accepted,"quarantined":rejected,"late_accepted":late.get(k,0)}
    issue_counts = {}
    for kind, raw_issues in conn.execute("SELECT source,issues FROM quarantine"):
        for code, field in json.loads(raw_issues):
            label = f"{kind}:{code}"
            issue_counts[label] = issue_counts.get(label, 0) + 1
    total, weather, calendar, both = conn.execute("""SELECT COUNT(*),COUNT(temperature_2m),COUNT(day_type),
        COALESCE(SUM(temperature_2m IS NOT NULL AND day_type IS NOT NULL),0)
        FROM gold_enriched_hourly""").fetchone()
    coverage = {"kpi_rows":total,"weather_matched":weather,"calendar_matched":calendar,"both_matched":both,
                "weather_missing":total-weather,"calendar_missing":total-calendar}
    LOG.info("Accepted/quarantine by source: %s",summary)
    LOG.info("Join coverage: %s",coverage)
    return {"sources":summary,"issue_counts":issue_counts,"coverage":coverage,
            "freshness_mode":"explicit_as_of" if as_of else "historical_replay",
            "freshness_threshold_hours":max_age_hours,
            "freshness":[dict(zip(("source","as_of","latest","age_hours","status"),r)) for r in conn.execute("SELECT * FROM quality_monitor")],
            "marts":{t:conn.execute(f"SELECT COUNT(*) FROM {t}").fetchone()[0] for t in MARTS}}

class ExactUserSum:
    """SQLite INTEGER when representable, otherwise exact decimal text."""

    def __init__(self):
        self.total = 0

    def step(self, users: int) -> None:
        self.total += users

    def finalize(self) -> int | str:
        return self.total if self.total <= SQLITE_INT_MAX else str(self.total)


def run(db, inputs, as_of=None, max_age_hours=24):
    if max_age_hours < 0:
        raise ValueError("freshness threshold must be nonnegative")
    db.parent.mkdir(parents=True,exist_ok=True)
    conn = sqlite3.connect(db)
    try:
        # SQLite accepts TEXT from finalize. The bundled typeshed stub only allows int.
        conn.create_aggregate("exact_user_sum", 1, ExactUserSum)  # pyright: ignore[reportArgumentType]
        execute_sql(conn,BASE/"sql/schema.sql")
        conn.commit()
        with conn:
            for kind,paths in inputs.items():
                for path in paths:
                    ingest(conn,kind,path)
            present = {r[0] for r in conn.execute("SELECT DISTINCT source FROM batches")}
            missing = set(TABLES)-present
            if missing:
                raise ValueError(f"Missing sources: {sorted(missing)}")
            return rebuild(conn,as_of,max_age_hours)
    finally:
        conn.close()

def export(db,out):
    out.mkdir(parents=True,exist_ok=True)
    with closing(sqlite3.connect(db)) as conn:
        for table in (*MARTS,"quarantine","quality_monitor"):
            cursor = conn.execute(f"SELECT * FROM {table} ORDER BY 1,2")
            with (out/f"{table}.csv").open("w",encoding="utf-8",newline="") as f:
                w=csv.writer(f); w.writerow([d[0] for d in cursor.description]); w.writerows(cursor)

def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--db",type=Path,default=Path("output/v4/telecom.sqlite"))
    parser.add_argument("--out",type=Path,default=Path("output/v4"))
    for name in TABLES:
        parser.add_argument("--"+name,type=Path,action="append",default=[])
    parser.add_argument("--as-of")
    parser.add_argument("--max-age-hours",type=float,default=24)
    args=parser.parse_args()
    logging.basicConfig(level=logging.INFO,format="%(asctime)s %(levelname)s %(message)s")
    try:
        report=run(args.db,{k:getattr(args,k) for k in TABLES},args.as_of,args.max_age_hours)
        export(args.db,args.out)
        (args.out/"quality_report.json").write_text(json.dumps(report,indent=2,ensure_ascii=False),encoding="utf-8")
        print(json.dumps(report,indent=2,ensure_ascii=False))
    except Exception:
        LOG.exception("Pipeline failed"); raise SystemExit(1)

if __name__=="__main__":
    main()
