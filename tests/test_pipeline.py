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
        self.root = Path(self.temp.name)
        self.db = self.root/"telecom.sqlite"
        self.weather = self.root/"weather.json"
        self.calendar = self.root/"calendar.xml"
        self.kpi = self.root/"kpi.csv"
        self.calendar.write_text('<calendar year="2025" lang="ru"><days><day d="01.01" t="1" h="1"/></days></calendar>',encoding="utf-8")
        self.weather.write_text(json.dumps({
            "utc_offset_seconds":10800,
            "hourly_units":{"time":"iso8601","temperature_2m":"°C","precipitation":"mm","wind_speed_10m":"km/h","relative_humidity_2m":"%"},
            "hourly":{"time":["2025-01-01T01:00","2025-01-01T02:00","2025-01-01T03:00"],
                      "temperature_2m":[-5,0,1],"precipitation":[0,1,1],
                      "wind_speed_10m":[3,4,5],"relative_humidity_2m":[80,90,120]}
        }),encoding="utf-8")
        self.write_csv(self.kpi,[
            ("2025-01-01 1:00:00","1",100,5,4,50,"Clear",0),
            ("2025-01-01 2:00:00","1",110,5,4,80,"Rain",1),
            ("2025-01-01 2:00:00","1",110,5,4,80,"Rain",1),
            ("2025-01-01 3:00:00","1",110,5,4,-1,"Rain",1),
            ("2025-01-01 4:00:00","2",110,5,4,80,"Rain",1),
            ("2025-01-01 5:00:00","1","",5,4,80,"Rain",1),
        ])
        self.inputs = {"calendar":[self.calendar],"kpi":[self.kpi],"weather":[self.weather]}
    def tearDown(self):
        self.temp.cleanup()
    def write_csv(self,path,rows):
        with path.open("w",newline="",encoding="utf-8") as f:
            w = csv.writer(f)
            w.writerow(FIELDS["kpi"])
            w.writerows(rows)
    def test_quality_marts_replay(self):
        first = run(self.db,self.inputs)
        self.assertEqual(first["sources"]["kpi"]["accepted"],3)
        self.assertEqual(first["sources"]["kpi"]["quarantined"],3)
        self.assertEqual(first["sources"]["weather"]["quarantined"],1)
        self.assertEqual(first["sources"]["calendar"]["accepted"],365)
        self.assertEqual(first["marts"]["gold_enriched_hourly"],3)
        self.assertEqual(first["coverage"]["both_matched"],2)
        self.assertEqual(first["coverage"]["weather_missing"],1)
        self.assertEqual(first,run(self.db,self.inputs))
        with closing(sqlite3.connect(self.db)) as c:
            self.assertEqual(c.execute("SELECT congestion_share FROM gold_tower_daily WHERE tower_id='1'").fetchone()[0],0.5)
            self.assertEqual(c.execute("SELECT count(*) FROM batches").fetchone()[0],3)
            self.assertEqual(c.execute("SELECT temperature_2m,day_type FROM gold_enriched_hourly ORDER BY timestamp LIMIT 1").fetchone(),(-5,"holiday"))
            self.assertEqual(c.execute("SELECT count(*) FROM silver_calendar WHERE day_type='weekend'").fetchone()[0],104)
            self.assertEqual(c.execute("SELECT raw_file FROM batches WHERE source='weather'").fetchone()[0],self.weather.read_bytes())
        export(self.db,self.root/"out")
        self.assertTrue((self.root/"out/gold_enriched_hourly.csv").exists())
    def test_late_incremental_and_stale(self):
        run(self.db,self.inputs)
        extra = self.root/"late.csv"
        self.write_csv(extra,[("2025-01-01 0:00:00","1",1,2,3,4,"Clear",0)])
        r = run(self.db,{"kpi":[extra]},as_of="2025-01-03T00:00:00Z")
        self.assertEqual(r["sources"]["kpi"]["accepted"],4)
        self.assertEqual(r["sources"]["kpi"]["late_accepted"],1)
        self.assertEqual({x["status"] for x in r["freshness"]},{"stale"})
    def test_missing_source_rolls_back(self):
        with self.assertRaises(ValueError):
            run(self.db,{"kpi":[self.kpi]})
        with closing(sqlite3.connect(self.db)) as c:
            self.assertEqual(c.execute("SELECT count(*) FROM batches").fetchone()[0],0)
    def test_schema(self):
        self.kpi.write_text("timestamp,tower_id\n2025-01-01,1\n")
        r = run(self.db,self.inputs)
        self.assertEqual(r["sources"]["kpi"]["quarantined"],1)
    def test_malformed_weather_rolls_back(self):
        first = run(self.db,self.inputs)
        bad = self.root/"bad.json"
        data = json.loads(self.weather.read_text(encoding="utf-8"))
        data["hourly"]["precipitation"].pop()
        bad.write_text(json.dumps(data),encoding="utf-8")
        with self.assertRaises(ValueError):
            run(self.db,{"weather":[bad]})
        self.assertEqual(first,run(self.db,self.inputs))

if __name__=="__main__":
    unittest.main()
