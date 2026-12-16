import csv
from contextlib import closing
import hashlib
import importlib.util
import math
import random
import sqlite3
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]

HAS_ANALYTICS = all(
    importlib.util.find_spec(name) is not None
    for name in ("numpy", "scipy", "matplotlib")
)

if HAS_ANALYTICS:
    import make_analytics as analytics


@unittest.skipUnless(HAS_ANALYTICS, "Analytics dependencies not installed")
class AnalyticsTest(unittest.TestCase):

    def test_perfect_correlation(self):
        n, r, p, lo, hi = analytics.pearson(
            [1, 2, 3, 4, 5],
            [2, 4, 6, 8, 10]
        )

        self.assertEqual(n, 5)
        self.assertAlmostEqual(r, 1)
        self.assertLessEqual(p, 0.05)
        self.assertAlmostEqual(lo, 1)
        self.assertAlmostEqual(hi, 1)

    def test_constant_series(self):
        n, r, p, lo, hi = analytics.pearson(
            [1, 1, 1, 1],
            [2, 3, 4, 5]
        )

        self.assertEqual(n, 4)
        self.assertTrue(math.isnan(r))
        self.assertTrue(math.isnan(p))

    def test_insufficient_observations(self):
        n, r, p, lo, hi = analytics.pearson(
            [1, 2, 3],
            [2, 3, 4]
        )

        self.assertEqual(n, 3)
        self.assertTrue(math.isnan(r))

    def test_missing_observations(self):
        n, r, p, lo, hi = analytics.pearson(
            [1, 2, None, 3, 4, 5],
            [2, 4, 6, 6, 8, 10]
        )

        self.assertEqual(n, 5)
        self.assertAlmostEqual(r, 1)

    def test_ci_by_day(self):
        mean, half, n = analytics.ci_by_day([
            ("2025-01-01", 10),
            ("2025-01-01", 20),
            ("2025-01-02", 25)
        ])

        self.assertEqual(n, 2)
        self.assertAlmostEqual(mean, 20)
        self.assertGreater(half, 0)

    def test_single_day_ci(self):
        mean, half, n = analytics.ci_by_day([
            ("2025-01-01", 100)
        ])

        self.assertEqual(n, 1)
        self.assertEqual(mean, 100)
        self.assertTrue(math.isnan(half))

    def test_multiple_comparison_correction(self):
        result = analytics.significant([
            0.001, 0.01, math.nan, 0.5
        ])

        self.assertEqual(
            result,
            [True, True, False, False]
        )

    def test_analytics_end_to_end(self):
        with tempfile.TemporaryDirectory() as tmp:
            tmp = Path(tmp)
            db = tmp / "test.sqlite"
            out = tmp / "reports"

            rng = random.Random(42)

            with closing(sqlite3.connect(db)) as conn:
                conn.executescript("""
                    CREATE TABLE gold_network_hourly (
                        timestamp TEXT,
                        day_type TEXT,
                        total_users INTEGER,
                        avg_download REAL,
                        avg_upload REAL,
                        avg_latency REAL,
                        congestion_share REAL,
                        temperature_2m REAL,
                        precipitation REAL,
                        wind_speed_10m REAL,
                        relative_humidity_2m REAL
                    );

                    CREATE TABLE gold_enriched_hourly (
                        timestamp TEXT,
                        tower_id TEXT,
                        users_connected INTEGER,
                        latency REAL,
                        congestion INTEGER
                    );
                """)

                for day in range(1, 7):
                    day_types = [
                        "workday", "weekend", "holiday"
                    ]

                    day_type = day_types[(day - 1) % 3]

                    for hour in range(24):
                        ts = f"2025-01-{day:02d}T{hour:02d}:00:00"

                        stations = []

                        for tower in range(1, 3):
                            users = rng.randint(100, 999)
                            latency = 10 + users * 0.18 + rng.random()

                            congestion = int(
                                users > 800 and latency > 150
                            )

                            stations.append((
                                users, latency, congestion
                            ))

                            conn.execute(
                                """
                                INSERT INTO gold_enriched_hourly
                                VALUES (?, ?, ?, ?, ?)
                                """,
                                (ts, str(tower), users,
                                 latency, congestion)
                            )

                        conn.execute(
                            """
                            INSERT INTO gold_network_hourly
                            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                            """,
                            (
                                ts,
                                day_type,
                                sum(r[0] for r in stations),
                                rng.uniform(10, 100),
                                rng.uniform(5, 50),
                                sum(r[1] for r in stations) / 2,
                                sum(r[2] for r in stations) / 2,
                                rng.uniform(-10, 5),
                                rng.random(),
                                rng.uniform(0, 10),
                                rng.uniform(40, 90)
                            )
                        )

                conn.commit()

            before = hashlib.sha256(db.read_bytes()).hexdigest()

            result = subprocess.run(
                [
                    sys.executable,
                    "-X", "utf8",
                    str(ROOT / "make_analytics.py"),
                    "--db", str(db),
                    "--out", str(out)
                ],
                cwd=ROOT,
                capture_output=True,
                text=True,
                encoding="utf-8",
                timeout=60
            )

            self.assertEqual(
                result.returncode, 0, result.stderr
            )

            after = hashlib.sha256(db.read_bytes()).hexdigest()

            self.assertEqual(before, after)

            with (out / "correlations.csv").open(
                encoding="utf-8"
            ) as f:
                rows = list(csv.DictReader(f))

            self.assertEqual(len(rows), 30)

            pair = next(
                r for r in rows
                if r["pair"] == "total_users ~ avg_latency"
            )

            self.assertGreater(float(pair["p"]), 0)
            self.assertLess(float(pair["p"]), 1e-8)

            for name in (
                "fig_correlations.png",
                "fig_comparisons.png",
                "fig_daily.png",
                "fig_congestion_rule.png"
            ):
                self.assertTrue(
                    (out / name).read_bytes().startswith(
                        b"\x89PNG\r\n\x1a\n"
                    )
                )


class AnalyticsSQLTest(unittest.TestCase):

    def test_latency_bins(self):
        sql = (ROOT / "sql" / "analytics.sql").read_text(
            encoding="utf-8"
        )

        statement = ""
        query = None

        for line in sql.splitlines():
            statement += line + "\n"

            if sqlite3.complete_statement(statement):
                if "latency_bin" in statement:
                    query = statement
                    break
                statement = ""

        self.assertIsNotNone(query)

        with closing(sqlite3.connect(":memory:")) as conn:
            conn.execute("""
                CREATE TABLE gold_enriched_hourly (
                    timestamp TEXT,
                    latency REAL,
                    congestion INTEGER
                )
            """)

            values = [10.5, 49.9, 50.1, 99.9, 100.1, 150.1]

            for value in values:
                conn.execute(
                    "INSERT INTO gold_enriched_hourly VALUES (?, ?, ?)",
                    (
                        "2025-01-01T00:00:00",
                        value,
                        int(value > 150)
                    )
                )

            rows = conn.execute(query).fetchall()

        self.assertEqual(
            [(r[0], r[1]) for r in rows],
            [(0, 2), (50, 2), (100, 1), (150, 1)]
        )


if __name__ == "__main__":
    unittest.main()
