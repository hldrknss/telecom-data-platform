"""Incremental Bronze ingestion; deterministic transactional Silver/Gold rebuild."""
import argparse
import csv
import hashlib
import json
import logging
import sqlite3
from contextlib import closing
from datetime import datetime, timezone
from pathlib import Path
from .quality import FIELDS, timestamp, validate

BASE = Path(__file__).resolve().parents[1]
LOG = logging.getLogger("telecom")
TABLES = {"kpi":"silver_kpi","infra":"silver_infra","events":"silver_events"}

def records(path):
    if path.suffix.lower() == ".csv":
        with path.open(encoding="utf-8-sig", newline="") as f:
            reader = csv.DictReader(f)
            if not reader.fieldnames or len(set(reader.fieldnames)) != len(reader.fieldnames):
                raise ValueError(f"Missing or duplicate CSV headers: {path}")
            for row in reader:
                if None in row:
                    row["__extra_csv_cells__"] = row.pop(None)
                yield row
    elif path.suffix.lower() == ".json":
        data = json.loads(path.read_text(encoding="utf-8-sig"))
        if not isinstance(data, list):
            raise ValueError("JSON must contain an array of objects")
        yield from data
    elif path.suffix.lower() in (".jsonl", ".ndjson"):
        for line in path.read_text(encoding="utf-8-sig").splitlines():
            if line.strip():
                yield json.loads(line)
    else:
        raise ValueError(f"Unsupported format: {path}")

def execute_sql(conn, path):
    # Avoid executescript implicit commits during pipeline transaction.
    for stmt in path.read_text(encoding="utf-8").split(";"):
        if stmt.strip():
            conn.execute(stmt)

def ingest(conn, source, path):
    checksum = hashlib.sha256(path.read_bytes()).hexdigest()
    if conn.execute("SELECT id FROM batches WHERE source=? AND sha256=?", (source,checksum)).fetchone():
        LOG.info("Replay skipped: %s", path)
        return
    rows = list(records(path))
    batch = conn.execute("INSERT INTO batches(source,sha256,filename,row_count,loaded_at) VALUES (?,?,?,?,?)",
                         (source,checksum,path.name,len(rows),datetime.now(timezone.utc).isoformat())).lastrowid
    conn.executemany("INSERT INTO bronze(batch_id,row_number,payload) VALUES(?,?,?)",
                     ((batch,n,json.dumps(r,ensure_ascii=False)) for n,r in enumerate(rows,1)))
    LOG.info("Ingested %s: %d rows", source,len(rows))

def rebuild(conn, as_of, max_age_hours):
    for table in (*TABLES.values(),"quarantine","quality_monitor"):
        conn.execute(f"DELETE FROM {table}")
    ref_required = bool(conn.execute("SELECT 1 FROM batches WHERE source='infra'").fetchone())
    keys = set()
    late = {"kpi":0,"events":0}
    watermarks = {}
    batch_peaks = {}
    for kind in ("infra","kpi","events"):
        query = """SELECT b.id,b.payload,f.id AS batch_id FROM bronze b JOIN batches f ON b.batch_id=f.id
                   WHERE f.source=? ORDER BY f.id,b.row_number"""
        for raw_id, payload, batch in conn.execute(query,(kind,)):
            row = json.loads(payload)
            if not isinstance(row,dict):
                clean, issues = None,[("schema","expected object")]
            else:
                clean, issues = validate(kind,row)
            if clean is not None:
                key = (kind,clean["tower_id"],clean["timestamp"]) if kind=="kpi" else (kind, clean["cell_id" if kind=="infra" else "event_id"])
                if key in keys:
                    issues.append(("uniqueness","duplicate business key; first valid record wins"))
                if kind in ("kpi","events") and ref_required:
                    cell = clean["tower_id" if kind=="kpi" else "cell_id"]
                    if ("infra",cell) not in keys:
                        issues.append(("referential_integrity","unknown cell/tower"))
                if not issues:
                    keys.add(key)
                    cols = FIELDS[kind]
                    conn.execute(f"INSERT INTO {TABLES[kind]}({','.join(cols)}) VALUES({','.join('?' for _ in cols)})",tuple(clean[c] for c in cols))
                    if kind in late:
                        ts = clean["timestamp" if kind=="kpi" else "event_timestamp"]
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
    latest = {k:conn.execute(f"SELECT MAX({col}) FROM {TABLES[k]}").fetchone()[0] for k,col in (("kpi","timestamp"),("events","event_timestamp"))}
    reference = timestamp(as_of) if as_of else max((v for v in latest.values() if v),default=None)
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
    return {"sources":summary,"issue_counts":issue_counts,"reference_integrity":"checked" if ref_required else "NOT CHECKED: no reference data",
            "freshness_mode":"explicit_as_of" if as_of else "historical_replay",
            "freshness_threshold_hours":max_age_hours,
            "freshness":[dict(zip(("source","as_of","latest","age_hours","status"),r)) for r in conn.execute("SELECT * FROM quality_monitor")],
            "marts":{t:conn.execute(f"SELECT COUNT(*) FROM {t}").fetchone()[0] for t in ("gold_tower_daily","gold_weather_daily","gold_region_daily","gold_incident_daily")}}

def run(db, inputs, as_of=None, max_age_hours=24, partial=False):
    if max_age_hours < 0:
        raise ValueError("freshness threshold must be nonnegative")
    db.parent.mkdir(parents=True,exist_ok=True)
    conn = sqlite3.connect(db)
    try:
        execute_sql(conn,BASE/"sql/schema.sql")
        conn.commit()
        with conn:
            for kind,paths in inputs.items():
                for path in paths:
                    ingest(conn,kind,path)
            present = {r[0] for r in conn.execute("SELECT DISTINCT source FROM batches")}
            missing = set(TABLES)-present
            if missing and not partial:
                raise ValueError(f"Missing sources: {sorted(missing)}; use --partial for KPI-only development, not final submission")
            return rebuild(conn,as_of,max_age_hours)
    finally:
        conn.close()

def export(db,out):
    out.mkdir(parents=True,exist_ok=True)
    with closing(sqlite3.connect(db)) as conn:
        for table in ("gold_tower_daily","gold_weather_daily","gold_region_daily","gold_incident_daily","quarantine","quality_monitor"):
            cursor = conn.execute(f"SELECT * FROM {table} ORDER BY 1,2")
            with (out/f"{table}.csv").open("w",encoding="utf-8",newline="") as f:
                w=csv.writer(f); w.writerow([d[0] for d in cursor.description]); w.writerows(cursor)

def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--db",type=Path,default=Path("output/telecom.sqlite"))
    parser.add_argument("--out",type=Path,default=Path("output"))
    for name in TABLES:
        parser.add_argument("--"+name,type=Path,action="append",default=[])
    parser.add_argument("--as-of")
    parser.add_argument("--max-age-hours",type=float,default=24)
    parser.add_argument("--partial",action="store_true")
    args=parser.parse_args()
    logging.basicConfig(level=logging.INFO,format="%(asctime)s %(levelname)s %(message)s")
    try:
        report=run(args.db,{k:getattr(args,k) for k in TABLES},args.as_of,args.max_age_hours,args.partial)
        export(args.db,args.out)
        (args.out/"quality_report.json").write_text(json.dumps(report,indent=2,ensure_ascii=False),encoding="utf-8")
        print(json.dumps(report,indent=2,ensure_ascii=False))
    except Exception:
        LOG.exception("Pipeline failed"); raise SystemExit(1)

if __name__=="__main__":
    main()
