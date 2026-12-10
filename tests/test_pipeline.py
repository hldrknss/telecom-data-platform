import csv
import json
import sqlite3
from contextlib import closing
import tempfile
import unittest
from pathlib import Path
from src.pipeline import run, export
from src.quality import FIELDS

class PipelineTest(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.root=Path(self.temp.name)
        self.db=self.root/"telecom.sqlite"
        self.infra=self.root/"infra.csv"
        self.events=self.root/"events.json"
        self.kpi=self.root/"kpi.csv"
        self.write_csv(self.infra,"infra",[("1","Test","Test","4G","2025-01-01","test","test")])
        self.events.write_text(json.dumps([dict(zip(FIELDS["events"],("e1","1","2025-01-01 02:00:00","test","low","test","open")))]))
        self.write_csv(self.kpi,"kpi",[
            ("2025-01-01 1:00:00","1",100,5,4,50,"Clear",0),
            ("2025-01-01 2:00:00","1",110,5,4,80,"Rain",1),
            ("2025-01-01 2:00:00","1",110,5,4,80,"Rain",1),
            ("2025-01-01 3:00:00","1",110,5,4,-1,"Rain",1),
            ("2025-01-01 4:00:00","999",110,5,4,80,"Rain",1),
            ("2025-01-01 5:00:00","1","",5,4,80,"Rain",1),
        ])
        self.inputs={"infra":[self.infra],"kpi":[self.kpi],"events":[self.events]}
    def tearDown(self):
        self.temp.cleanup()
    def write_csv(self,path,kind,rows):
        with path.open("w",newline="",encoding="utf-8") as f:
            w=csv.writer(f);w.writerow(FIELDS[kind]);w.writerows(rows)
    def test_quality_marts_replay(self):
        first=run(self.db,self.inputs)
        self.assertEqual(first["sources"]["kpi"]["accepted"],2)
        self.assertEqual(first["sources"]["kpi"]["quarantined"],4)
        self.assertEqual(first["marts"]["gold_tower_daily"],1)
        self.assertEqual(first["marts"]["gold_weather_daily"],2)
        self.assertEqual(first,run(self.db,self.inputs))
        with closing(sqlite3.connect(self.db)) as c:
            self.assertEqual(c.execute("SELECT congestion_share FROM gold_tower_daily").fetchone()[0],0.5)
            self.assertEqual(c.execute("SELECT count(*) FROM batches").fetchone()[0],3)
            for reason in ("completeness","uniqueness","type_or_range","referential_integrity"):
                self.assertEqual(c.execute("SELECT count(*) FROM quarantine WHERE issues LIKE ?",("%"+reason+"%",)).fetchone()[0],1)
        export(self.db,self.root/"out")
        self.assertTrue((self.root/"out/gold_tower_daily.csv").exists())
    def test_late_incremental_and_stale(self):
        run(self.db,self.inputs)
        extra=self.root/"late.csv"
        self.write_csv(extra,"kpi",[("2025-01-01 0:00:00","1",1,2,3,4,"Clear",0)])
        r=run(self.db,{"kpi":[extra]},as_of="2025-01-03T00:00:00Z")
        self.assertEqual(r["sources"]["kpi"]["accepted"],3)
        self.assertEqual(r["sources"]["kpi"]["late_accepted"],1)
        self.assertEqual({x["status"] for x in r["freshness"]},{"stale"})
    def test_partial_and_failure(self):
        with self.assertRaises(ValueError):
            run(self.db,{"kpi":[self.kpi]})
        r=run(self.db,{"kpi":[self.kpi]},partial=True)
        self.assertEqual(r["reference_integrity"],"NOT CHECKED: no reference data")
    def test_schema(self):
        self.kpi.write_text("timestamp,tower_id\n2025-01-01,1\n")
        r=run(self.db,self.inputs)
        self.assertEqual(r["sources"]["kpi"]["quarantined"],1)

if __name__=="__main__":
    unittest.main()
