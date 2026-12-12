import csv
import json
import os
import sqlite3
import subprocess
import sys
import tempfile
import unittest
from contextlib import closing
from pathlib import Path
from unittest.mock import patch

from profile_data import profile_csv, reconcile_database, write_report
from src.pipeline import export, run
from src.quality import FIELDS, timestamp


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

    def test_profile_detects_boundary_gaps_and_fully_missing_tower(self):
        profile = profile_csv(self.kpi, "2025-01-01T00:00", "2025-01-01T06:00", ["1", "2", "3"])
        coverage = profile["kpi_coverage"]
        self.assertEqual((coverage["expected_hours"], coverage["measured_hours"], coverage["missing_hours"]),
                         (18, 3, 15))
        self.assertEqual(coverage["by_tower"]["3"]["missing_hours"], 6)
        gaps = [item for item in coverage["gap_intervals"] if item["tower_id"] == "1"]
        self.assertEqual([(item["start"], item["missing_hours"]) for item in gaps],
                         [("2025-01-01T00:00:00+03:00", 1), ("2025-01-01T03:00:00+03:00", 3)])
        self.assertEqual(profile["exact_duplicates"], 1)

    def test_profile_recognizes_conflicts_and_invalid_numeric_domains(self):
        self.write_csv(self.kpi, [
            ("2025-01-01T00:00", "1", 10, 5, 4, 50, "Clear", 0),
            ("2025-01-01T00:00", "1", 11, 5, 4, 50, "Clear", 0),
            ("2025-01-01T01:00", "2", 1.5, 5, 4, 50, "Clear", 2),
        ])
        profile = profile_csv(self.kpi)
        self.assertEqual(profile["conflicting_valid_rows"], 1)
        self.assertEqual(profile["ranges"]["users_connected"]["invalid_or_missing"], 1)
        self.assertEqual(profile["ranges"]["congestion"]["invalid_or_missing"], 1)
        self.assertEqual(profile["kpi_coverage"]["by_tower"]["2"]["missing_hours"], 2)

    def test_read_only_reconciliation_detects_changed_original_value(self):
        run(self.db, self.inputs)
        report = reconcile_database(self.db)
        self.assertTrue(report["passed"])
        self.assertTrue(all(source["balanced"] for source in report["sources"].values()))
        self.assertEqual(report["join"]["weather_missing"], 1)
        self.assertEqual(report["join"]["both_matches"], 2)
        with closing(sqlite3.connect(self.db)) as db, db:
            db.execute("UPDATE gold_enriched_hourly SET users_connected = 999 WHERE weather = 'Clear'")
        broken = reconcile_database(self.db)
        self.assertEqual(broken["join"]["original_rows_missing_or_changed"], 1)
        self.assertFalse(broken["passed"])

    def test_reconciliation_detects_weather_value_at_wrong_hour(self):
        run(self.db, self.inputs)
        with closing(sqlite3.connect(self.db)) as db, db:
            db.execute("UPDATE gold_enriched_hourly SET temperature_2m = 0 WHERE temperature_2m = -5")
        broken = reconcile_database(self.db)
        self.assertTrue(broken["join"]["match_counts_agree"])
        self.assertEqual(broken["join"]["enrichment_mismatches"], 1)
        self.assertFalse(broken["passed"])

    def test_invalid_timestamp_is_quarantined(self):
        self.write_csv(self.kpi, [
            ("2025-01-01T01:00", "1", 100, 5, 4, 50, "Clear", 0),
            ("not-a-date", "1", 100, 5, 4, 50, "Clear", 0),
            ("2025-01-01T02:30", "1", 100, 5, 4, 50, "Clear", 0),
        ])

        profile = profile_csv(self.kpi)
        self.assertEqual(profile["invalid_timestamps"], 2)

        report = run(self.db, self.inputs)
        self.assertEqual(report["sources"]["kpi"]["accepted"], 1)
        self.assertEqual(report["sources"]["kpi"]["quarantined"], 2)

        with closing(sqlite3.connect(self.db)) as db:
            rows = db.execute(
                "SELECT issues FROM quarantine WHERE source = 'kpi'"
            ).fetchall()

        self.assertEqual(len(rows), 2)

        for (issues,) in rows:
            self.assertIn(
                ["type_or_range", "timestamp"],
                json.loads(issues)
            )

    def profile_cli(self, csv_path, *options):
        script = Path(__file__).resolve().parents[1] / "profile_data.py"
        return subprocess.run([sys.executable, str(script), str(csv_path), *map(str, options)],
                              cwd=self.root, capture_output=True, text=True, check=False)

    def cli_report(self, csv_path, expected_code, *options):
        out = self.root / "profile.json"
        out.write_text("previous report", encoding="utf-8")
        result = self.profile_cli(csv_path, "--out", out, *options)
        self.assertEqual(result.returncode, expected_code, result.stderr)
        report = json.loads(result.stdout)
        self.assertEqual(report, json.loads(out.read_text(encoding="utf-8")))
        return report

    def test_report_cannot_overwrite_inputs_or_aliases(self):
        run(self.db, self.inputs)
        for source, argument in ((self.db, "--db"), (self.kpi, "CSV")):
            before = source.read_bytes()
            hard = source.with_suffix(".hard")
            os.link(source, hard)
            aliases = [source, source.name, hard]

            symbolic = source.with_suffix(".sym")
            with self.subTest(source=source, alias=symbolic):
                try:
                    symbolic.symlink_to(source)
                except OSError as error:
                    if getattr(error, "winerror", None) == 1314:
                        self.skipTest("Symlink creation requires Windows privileges")
                    raise
                aliases.append(symbolic)

            for alias in aliases:
                with self.subTest(source=source, alias=alias):
                    result = self.profile_cli(self.kpi, "--db", self.db, "--out", alias)
                    self.assertEqual(result.returncode, 1)
                    self.assertIn("--out", result.stderr)
                    self.assertIn(argument, result.stderr)
                    self.assertEqual(source.read_bytes(), before)
                    with closing(sqlite3.connect(self.db)) as db:
                        self.assertEqual(db.execute("PRAGMA integrity_check").fetchone(), ("ok",))

    def test_failed_report_replace_preserves_previous_report(self):
        path = self.root / "report.json"
        path.write_text("previous", encoding="utf-8")
        before = set(self.root.iterdir())
        with patch.object(Path, "replace", side_effect=OSError("cannot replace")), self.assertRaises(OSError):
            write_report(path, "new")
        self.assertEqual(path.read_text(encoding="utf-8"), "previous")
        self.assertEqual(set(self.root.iterdir()), before)

    def test_date_only_does_not_fill_midnight(self):
        self.write_csv(self.kpi, [(time, "1", 1, 2, 3, 4, "Clear", 0)
                                  for time in ("2025-01-01", "2025-01-01 1:00:00")])
        weather = json.loads(self.weather.read_text(encoding="utf-8"))
        weather["hourly"]["time"][0] = "2025-01-01"
        self.weather.write_text(json.dumps(weather), encoding="utf-8")
        run(self.db, self.inputs, as_of="2025-01-01")
        report = self.cli_report(self.kpi, 0, "--db", self.db, "--start", "2025-01-01",
                                 "--end", "2025-01-01T02:00", "--towers", "1")
        self.assertEqual(report["kpi_coverage"]["gap_intervals"], [{
            "tower_id": "1", "start": "2025-01-01T00:00:00+03:00",
            "end_exclusive": "2025-01-01T01:00:00+03:00", "missing_hours": 1,
        }])
        self.assertEqual(report["invalid_timestamps"], 1)
        with closing(sqlite3.connect(self.db)) as db:
            for source in ("kpi", "weather"):
                issues = db.execute("SELECT issues FROM quarantine WHERE source = ?", (source,)).fetchall()
                self.assertIn([["type_or_range", "timestamp"]], [json.loads(row[0]) for row in issues])
            self.assertEqual(db.execute("SELECT min(day) FROM silver_calendar").fetchone(), ("2025-01-01",))

    def test_explicit_hour_after_timezone_conversion(self):
        for value in ("2025-01-01T00:00", "2024-12-31T21:00Z", "2025-01-01T02:30:00+05:30"):
            self.assertEqual(timestamp(value), "2025-01-01T00:00:00+03:00")
        for value in ("2025-01-01", "2025-01-01T00", "2025-01-01T00:00:00.0000001",
                      "2025-01-01T02:00:00+05:30"):
            with self.assertRaises(ValueError):
                timestamp(value)

    def test_integer_limits_and_mixed_batch(self):
        values = ("0", "1.0", "9007199254740993", "9223372036854775807",
                  "9223372036854775808", "1e100", "-1", "1.00000000000000000001")
        rows = [("2025-01-01T00:00", str(i), value, 0.25, 0.5, 0.75, "Clear", "1.0")
                for i, value in enumerate(values)]
        rows.append(("2025-01-01T00:00", "bad_flag", "1", 1, 1, 1, "Clear", "1.00000000000000001"))
        self.write_csv(self.kpi, rows)
        run(self.db, self.inputs)
        report = self.cli_report(self.kpi, 0, "--db", self.db)
        self.assertTrue(report["passed"])
        self.assertEqual(report["csv"]["valid_rows"], 4)
        self.assertEqual(report["ranges"]["users_connected"]["invalid_or_missing"], 4)
        self.assertEqual(report["ranges"]["congestion"]["invalid_or_missing"], 1)
        with closing(sqlite3.connect(self.db)) as db:
            received = db.execute("SELECT users_connected FROM silver_kpi ORDER BY tower_id").fetchall()
            self.assertEqual(received, [(0,), (1,), (9007199254740993,), (9223372036854775807,)])
            total = db.execute("SELECT total_users FROM gold_network_hourly").fetchone()[0]
            self.assertEqual(total, str(sum(value for (value,) in received)))
            for issues, payload in db.execute("SELECT issues, payload FROM quarantine WHERE source = 'kpi'"):
                field = "congestion" if json.loads(payload)["tower_id"] == "bad_flag" else "users_connected"
                self.assertEqual(json.loads(issues), [["type_or_range", field]])

    def test_joint_check_matches_each_loaded_csv_by_bytes(self):
        run(self.db, self.inputs)
        other = self.root / "incoming" / self.kpi.name
        other.parent.mkdir()
        other.write_bytes(self.kpi.read_bytes().replace(b"100,", b"101,", 1))
        unknown = self.cli_report(other, 1, "--db", self.db)
        self.assertTrue(unknown["csv"]["passed"])
        self.assertFalse(unknown["warehouse"]["file_loaded"])
        self.assertTrue(unknown["warehouse"]["passed"])
        self.assertFalse(unknown["passed"])
        run(self.db, {"kpi": [other]})
        for csv_path in (self.kpi, other):
            report = self.cli_report(csv_path, 0, "--db", self.db)
            self.assertTrue(report["csv"]["passed"])
            self.assertTrue(report["warehouse"]["file_loaded"])
            self.assertTrue(report["warehouse"]["passed"])
            self.assertTrue(report["passed"])

    def test_unusable_csv_with_healthy_database(self):
        run(self.db, self.inputs)
        bad = self.root / "bad.csv"
        header = ",".join(FIELDS["kpi"])
        for content, missing_count in (("", 8), (header + "\n", 0), ("timestamp,tower_id\nfoo,1\n", 6),
                                       (header + ",latency\n", 0)):
            with self.subTest(content=content):
                bad.write_text(content, encoding="utf-8")
                report = self.cli_report(bad, 1, "--db", self.db)
                self.assertEqual(len(report["missing_required_columns"]), missing_count)
                self.assertEqual(report["csv"]["valid_rows"], 0)
                self.assertFalse(report["csv"]["passed"])
                self.assertFalse(report["warehouse"]["file_loaded"])
                self.assertTrue(report["warehouse"]["passed"])
                self.assertFalse(report["passed"])
                diagnostic = self.cli_report(bad, 0)
                self.assertEqual(diagnostic["csv"], report["csv"])

    def test_joint_check_rejects_modified_gold_for_known_csv(self):
        run(self.db, self.inputs)
        with closing(sqlite3.connect(self.db)) as db, db:
            db.execute("UPDATE gold_enriched_hourly SET latency = latency + 1 WHERE weather = 'Clear'")
        report = self.cli_report(self.kpi, 1, "--db", self.db)
        self.assertTrue(report["csv"]["passed"])
        self.assertTrue(report["warehouse"]["file_loaded"])
        self.assertEqual(report["warehouse"]["join"]["original_rows_missing_or_changed"], 1)
        self.assertFalse(report["warehouse"]["passed"])
        self.assertFalse(report["passed"])


if __name__=="__main__":
    unittest.main()
