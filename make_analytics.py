"""Графики для отчёта: корреляции, правило перегрузки, сравнения, дневная динамика.
ставить: python -m pip install -r requirements-analytics.txt
запуск:  python make_analytics.py --db output/v4/telecom.sqlite --out reports
"""

import argparse
import csv
import math
import sqlite3
from contextlib import closing
from datetime import date, timedelta
from pathlib import Path

import numpy as np
import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
from scipy import stats

# 31.01 — один час, в сравнения не берём
DAY_CUTOFF = "2025-01-31"
KPI = ["total_users", "avg_download", "avg_upload", "avg_latency", "congestion_share"]
WEATHER = ["temperature_2m", "precipitation", "wind_speed_10m", "relative_humidity_2m"]

# цвет только там, где есть сигнал; нули — одним спокойным цветом
BLUE, RED, GRAY, LIGHT = "#4c72b0", "#c44e52", "#999999", "#eeeeee"


def rows(db, sql):
    with closing(sqlite3.connect(db.resolve().as_uri() + "?mode=ro", uri=True)) as c:
        c.row_factory = sqlite3.Row
        return [dict(r) for r in c.execute(sql)]


def load_network(db):
    r = rows(
        db,
        f"""
        select substr(timestamp,1,10) day, substr(timestamp,12,2) hour, day_type,
               total_users, avg_download, avg_upload, avg_latency, congestion_share,
               temperature_2m, precipitation, wind_speed_10m, relative_humidity_2m
        from gold_network_hourly
        where substr(timestamp,1,10) < '{DAY_CUTOFF}'""",
    )
    for x in r:
        x["total_users"] = int(x["total_users"])
    return r


def load_stations(db):
    return rows(
        db,
        f"""
        select substr(timestamp,1,10) day, tower_id,
               users_connected users, latency, congestion
        from gold_enriched_hourly
        where substr(timestamp,1,10) < '{DAY_CUTOFF}'""",
    )


def pearson(x, y):
    x = np.asarray(x, dtype=float)
    y = np.asarray(y, dtype=float)

    mask = np.isfinite(x) & np.isfinite(y)
    x, y = x[mask], y[mask]

    n = len(x)

    if n < 4 or np.ptp(x) == 0 or np.ptp(y) == 0:
        return n, math.nan, math.nan, math.nan, math.nan

    r, p = map(float, stats.pearsonr(x, y))

    if abs(r) >= 1:
        return n, r, p, r, r

    z = math.atanh(r)
    se = 1 / math.sqrt(n - 3)

    return n, r, p, math.tanh(z - 1.96 * se), math.tanh(z + 1.96 * se)


def ci_by_day(pairs):
    g = {}

    for d, v in pairs:
        if v is not None and np.isfinite(v):
            g.setdefault(d, []).append(v)

    per = np.array([np.mean(g[d]) for d in sorted(g)])
    n = len(per)

    if n == 0:
        return math.nan, math.nan, 0

    m = float(per.mean())

    if n == 1:
        return m, math.nan, n

    half = stats.t.ppf(0.975, n - 1) * np.std(per, ddof=1) / math.sqrt(n)

    return m, float(half), n


def significant(pvals, q=0.05):
    p = list(pvals)
    valid = sorted(v for v in p if math.isfinite(v) and 0 <= v <= 1)

    cut = -1.0

    for rank, v in enumerate(valid, 1):
        if v <= q * rank / len(p):
            cut = v

    return [math.isfinite(v) and 0 <= v <= cut for v in p]


def corr_table(net):
    out = []

    def add(kind, a, b):
        n, r, p, lo, hi = pearson([x[a] for x in net], [x[b] for x in net])

        out.append(
            dict(kind=kind, pair=f"{a} ~ {b}", n=n, r=r, p=p, ci_low=lo, ci_high=hi)
        )

    for w in WEATHER:
        for k in KPI:
            add("weather", k, w)

    for i, a in enumerate(KPI):
        for b in KPI[i + 1 :]:
            add("kpi", a, b)

    for row, sig in zip(out, significant([x["p"] for x in out])):
        row["significant"] = sig

    return out


def fig_correlations(table, out):
    fig, axes = plt.subplots(1, 2, figsize=(13, 6), sharex=True)

    for ax, kind, title in (
        (axes[0], "weather", "Погода и KPI"),
        (axes[1], "kpi", "Связи между KPI"),
    ):
        rr = sorted(
            [x for x in table if x["kind"] == kind],
            key=lambda x: -abs(x["r"]) if math.isfinite(x["r"]) else math.inf,
        )

        ax.axvline(0, color=GRAY, lw=0.8)

        for i, x in enumerate(rr):
            if not math.isfinite(x["r"]):
                continue

            color = RED if x["significant"] else BLUE

            err = [[max(0, x["r"] - x["ci_low"])], [max(0, x["ci_high"] - x["r"])]]

            ax.errorbar([x["r"]], [i], xerr=err, fmt="o", ms=4, capsize=3, color=color)

        ax.set_yticks(
            range(len(rr)),
            [
                x["pair"] if math.isfinite(x["r"]) else x["pair"] + " (нет оценки)"
                for x in rr
            ],
            fontsize=8,
        )

        ax.invert_yaxis()
        ax.set_xlabel("Коэффициент Пирсона r, 95% ДИ")

        count = sum(x["significant"] for x in rr)
        ax.set_title(f"{title} ({count} из {len(rr)})", fontsize=10)

    fig.suptitle("Красным — связи, прошедшие поправку Бенджамина–Хохберга")

    fig.tight_layout(rect=(0, 0, 1, 0.94))
    fig.savefig(out / "fig_correlations.png", dpi=150)
    plt.close(fig)


def fig_congestion_rule(st, out):
    u = np.array([x["users"] for x in st], float)
    lat = np.array([x["latency"] for x in st], float)
    cong = np.array([x["congestion"] for x in st], int)
    mism = int((((u > 800) & (lat > 150)) != (cong == 1)).sum())
    fig, ax = plt.subplots(figsize=(7, 5))
    ax.scatter(
        u[cong == 0],
        lat[cong == 0],
        s=6,
        alpha=0.25,
        color=GRAY,
        label="congestion = 0",
    )
    ax.scatter(
        u[cong == 1], lat[cong == 1], s=10, alpha=0.8, color=RED, label="congestion = 1"
    )
    ax.axvline(800, ls="--", lw=1, color=GRAY)
    ax.axhline(150, ls="--", lw=1, color=GRAY)
    ax.set_xlabel("Число подключений к станции")
    ax.set_ylabel("Задержка (ед. исходного CSV)")
    ax.set_title(
        f"congestion = (users > 800) и (latency > 150)\nрасхождений с фактом: {mism} из {len(u)}"
    )
    ax.legend(fontsize=8, loc="lower right")
    fig.tight_layout()
    fig.savefig(out / "fig_congestion_rule.png", dpi=150)
    plt.close(fig)


def fig_comparisons(net, st, out):
    def panel(ax, labels, triples, overall, xlabel, title):
        for i, (m, h, n) in enumerate(triples):
            if math.isfinite(m):
                ax.errorbar(
                    m,
                    i,
                    xerr=h if math.isfinite(h) else None,
                    fmt="o",
                    ms=5,
                    capsize=4,
                    color=BLUE,
                )
        ax.axvline(overall, ls="--", lw=1, color=GRAY)
        ax.set_yticks(range(len(labels)), labels, fontsize=8)
        ax.set_xlabel(xlabel, fontsize=9)
        ax.set_title(title, fontsize=10)

    fig, axes = plt.subplots(1, 3, figsize=(11, 4.2))
    towers = sorted({x["tower_id"] for x in st}, key=int)
    panel(
        axes[0],
        [f"станция {t}" for t in towers],
        [
            ci_by_day([(x["day"], x["users"]) for x in st if x["tower_id"] == t])
            for t in towers
        ],
        np.mean([x["users"] for x in st]),
        "подключений на станцию за час",
        "станции",
    )
    types = ["workday", "weekend", "holiday"]
    panel(
        axes[1],
        ["Рабочие", "Выходные", "Праздники"],
        [
            ci_by_day([(x["day"], x["total_users"]) for x in net if x["day_type"] == t])
            for t in types
        ],
        np.mean([x["total_users"] for x in net]),
        "подключений по сети за час",
        "тип дня",
    )
    hours = [f"{h:02d}" for h in range(24)]
    panel(
        axes[2],
        hours,
        [
            ci_by_day([(x["day"], x["total_users"]) for x in net if x["hour"] == h])
            for h in hours
        ],
        np.mean([x["total_users"] for x in net]),
        "подключений по сети за час",
        "час суток",
    )
    limits = [axes[1].get_xlim(), axes[2].get_xlim()]
    common = (min(a[0] for a in limits), max(a[1] for a in limits))

    for ax in axes[1:]:
        ax.set_xlim(common)

    fig.suptitle("Средняя нагрузка и 95% ДИ; пунктир — общее среднее", fontsize=10)
    fig.tight_layout(rect=(0, 0, 1, 0.94))
    fig.savefig(out / "fig_comparisons.png", dpi=150)
    plt.close(fig)


def fig_daily(net, out):
    days = sorted({x["day"] for x in net})
    means = [np.mean([x["total_users"] for x in net if x["day"] == d]) for d in days]
    types = {d: next(x["day_type"] for x in net if x["day"] == d) for d in days}
    xs = [date.fromisoformat(d) for d in days]
    fig, ax = plt.subplots(figsize=(10, 3.6))
    for d, x in zip(days, xs):
        if types[d] == "weekend":
            ax.axvspan(x, x + timedelta(days=1), color="#dddddd", alpha=0.6)
        elif types[d] == "holiday":
            ax.axvspan(x, x + timedelta(days=1), color="#f2d7d7", alpha=0.6)
    ax.plot(xs, means, marker="o", ms=3, color=BLUE)
    ax.axhline(np.mean(means), ls="--", lw=1, color=GRAY)
    ax.set_ylabel("Среднее число подключений по сети за час")
    ax.set_title(
        f"Динамика среднечасовой нагрузки по дням\n"
        f"серый фон — выходные, розовый — праздники; пунктир — среднее ({np.mean(means):.0f})",
        fontsize=10,
    )
    fig.autofmt_xdate()
    fig.tight_layout()
    fig.savefig(out / "fig_daily.png", dpi=150)
    plt.close(fig)


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--db", type=Path, default=Path("output/v4/telecom.sqlite"))
    p.add_argument("--out", type=Path, default=Path("reports"))
    a = p.parse_args()
    a.out.mkdir(parents=True, exist_ok=True)

    net = load_network(a.db)
    st = load_stations(a.db)
    if not net or not st:
        p.error("В указанном периоде нет данных для анализа")

    table = corr_table(net)
    with (a.out / "correlations.csv").open("w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=list(table[0]), lineterminator="\n")
        w.writeheader()
        for r in table:
            w.writerow(
                {
                    k: (
                        (
                            ""
                            if not math.isfinite(v)
                            else format(v, ".8g") if k == "p" else round(v, 4)
                        )
                        if isinstance(v, float)
                        else v
                    )
                    for k, v in r.items()
                }
            )

    fig_correlations(table, a.out)
    fig_congestion_rule(st, a.out)
    fig_comparisons(net, st, a.out)
    fig_daily(net, a.out)
    print(f"дней: {len({x['day'] for x in net})}, станко-часов: {len(st)}")
    print(
        "значимых после поправки:",
        sum(x["significant"] for x in table),
        "из",
        len(table),
    )


if __name__ == "__main__":
    main()
