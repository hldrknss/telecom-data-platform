# графики и корреляции для отчёта по аналитике
# поставить: python -m pip install matplotlib
# запуск:   python make_analytics.py --db output/v4/telecom.sqlite --out reports
import argparse
import csv
import math
import sqlite3
import statistics
from contextlib import closing
from datetime import date, timedelta
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

KPI = ["total_users", "avg_download", "avg_upload", "avg_latency", "congestion_share"]
WEATHER = ["temperature_2m", "precipitation", "wind_speed_10m", "relative_humidity_2m"]


def ro(db):
    return sqlite3.connect(db.resolve().as_uri() + "?mode=ro", uri=True)


def load(db):
    with closing(ro(db)) as c:
        c.row_factory = sqlite3.Row
        rows = [dict(r) for r in c.execute("select * from gold_network_hourly order by timestamp")]
    for r in rows:
        # total_users может прийти десятичным текстом, если сумма переполнила int64
        r["total_users"] = int(r["total_users"])
        r["hour"] = r["timestamp"][11:13]
        r["day"] = r["timestamp"][:10]
    return rows


def deseason(vals, hours):
    # вычитаем среднее по каждому часу суток, чтобы снять суточный ход
    g = {}
    for v, h in zip(vals, hours):
        g.setdefault(h, []).append(v)
    mu = {h: statistics.mean(v) for h, v in g.items()}
    return [v - mu[h] for v, h in zip(vals, hours)]


def mean_ci(vals):
    m = statistics.mean(vals)
    if len(vals) < 2:
        return m, 0.0
    return m, 1.96 * statistics.stdev(vals) / math.sqrt(len(vals))


def corr_table(rows, out):
    full = [r for r in rows if r["day"] < "2025-01-31"]  # 31.01 — один час, не берём
    hrs = [r["hour"] for r in full]
    table = []
    for k in KPI:
        for w in WEATHER:
            x = [r[w] for r in full]
            y = [r[k] for r in full]
            table.append({
                "kpi": k,
                "weather": w,
                "n": len(full),
                "pearson": statistics.correlation(x, y),
                "spearman": statistics.correlation(x, y, method="ranked"),
                "pearson_deseason": statistics.correlation(deseason(x, hrs), deseason(y, hrs)),
            })
    with (out / "correlations.csv").open("w", newline="", encoding="utf-8") as f:
        wr = csv.DictWriter(f, fieldnames=list(table[0]))
        wr.writeheader()
        for r in table:
            wr.writerow({k: (round(v, 4) if isinstance(v, float) else v) for k, v in r.items()})
    return table


def chart_corr_heatmap(table, out):
    mat = []
    for k in KPI:
        mat.append([next(t["pearson"] for t in table
                         if t["kpi"] == k and t["weather"] == w) for w in WEATHER])
    fig, ax = plt.subplots(figsize=(7, 4))
    im = ax.imshow(mat, cmap="RdBu_r", vmin=-0.1, vmax=0.1)
    ax.set_xticks(range(len(WEATHER)), labels=WEATHER, rotation=20, ha="right")
    ax.set_yticks(range(len(KPI)), labels=KPI)
    for i in range(len(KPI)):
        for j in range(len(WEATHER)):
            ax.text(j, i, f"{mat[i][j]:.3f}", ha="center", va="center", fontsize=8)
    fig.colorbar(im, ax=ax)
    ax.set_title("Пирсон: KPI x погода")
    fig.tight_layout()
    fig.savefig(out / "corr_heatmap.png", dpi=150)
    plt.close(fig)


def chart_temp_bins(rows, out):
    full = [r for r in rows if r["day"] < "2025-01-31"]
    overall = statistics.mean(r["total_users"] for r in full)
    edges = [-10, -5, 0, 5, 10]
    labels, ms, es = [], [], []
    for a, b in zip(edges[:-1], edges[1:]):
        vals = [r["total_users"] for r in full if a <= r["temperature_2m"] < b]
        if not vals:
            continue
        m, e = mean_ci(vals)
        labels.append(f"[{a},{b})\nn={len(vals)}")
        ms.append(m)
        es.append(e)
    fig, ax = plt.subplots(figsize=(7, 4))
    ax.errorbar(range(len(labels)), ms, yerr=es, marker="o", capsize=4, color="C0")
    ax.axhline(overall, ls="--", color="grey", alpha=.7, label=f"общее среднее ({overall:.0f})")
    ax.set_xticks(range(len(labels)), labels=labels)
    ax.set_xlabel("температура, °C")
    ax.set_ylabel("сумма подключений за час")
    ax.set_title("Нагрузка по бинам температуры")
    ax.legend(fontsize=9)
    fig.tight_layout()
    fig.savefig(out / "temp_bins_ci.png", dpi=150)
    plt.close(fig)


def chart_daytype(rows, out):
    full = [r for r in rows if r["day"] < "2025-01-31"]
    overall = statistics.mean(r["total_users"] for r in full)
    labels, ms, es = [], [], []
    for t in ["workday", "weekend", "holiday"]:
        vals = [r["total_users"] for r in full if r["day_type"] == t]
        m, e = mean_ci(vals)
        labels.append(f"{t}\nn={len(vals)}")
        ms.append(m)
        es.append(e)
    fig, ax = plt.subplots(figsize=(7, 4))
    ax.errorbar(range(len(labels)), ms, yerr=es, marker="o", capsize=4, ls="", color="C0")
    ax.axhline(overall, ls="--", color="grey", alpha=.7, label=f"общее среднее ({overall:.0f})")
    ax.set_xticks(range(len(labels)), labels=labels)
    ax.set_ylabel("сумма подключений за час")
    ax.set_title("Нагрузка по типу дня")
    ax.legend(fontsize=9)
    fig.tight_layout()
    fig.savefig(out / "daytype_ci.png", dpi=150)
    plt.close(fig)


def chart_tower_hour(db, out):
    with closing(ro(db)) as c:
        rows = c.execute("""select tower_id, substr(timestamp,12,2) h, avg(users_connected) v
                            from gold_enriched_hourly
                            where substr(timestamp,1,10) < '2025-01-31'
                            group by tower_id, h""").fetchall()
    towers = sorted({r[0] for r in rows}, key=int)
    ti = {t: i for i, t in enumerate(towers)}
    mat = [[0.0] * 24 for _ in towers]
    for t, h, v in rows:
        mat[ti[t]][int(h)] = v
    fig, ax = plt.subplots(figsize=(10, 3.2))
    im = ax.imshow(mat, aspect="auto", cmap="viridis")
    ax.set_xticks(range(24))
    ax.set_yticks(range(len(towers)), labels=towers)
    ax.set_xlabel("час (МСК)")
    ax.set_ylabel("tower_id")
    ax.set_title("средние подключения: станция x час")
    fig.colorbar(im, ax=ax, label="среднее users_connected")
    fig.tight_layout()
    fig.savefig(out / "tower_hour_heatmap.png", dpi=150)
    plt.close(fig)


def chart_daily(rows, out):
    acc = {}
    for r in rows:
        acc.setdefault(r["day"], []).append(r)
    days = sorted(acc)
    xs = [date.fromisoformat(d) for d in days]
    ys = [statistics.mean(r["total_users"] for r in acc[d]) for d in days]

    # 31.01 в выборке один час, поэтому линию обрываем и рисуем его отдельной точкой
    last_y = ys[-1]
    ys[-1] = math.nan
    overall = statistics.mean(ys[:-1])

    fig, ax = plt.subplots(figsize=(11, 4))
    ax.plot(xs, ys, marker="o", ms=3, color="C0", label="среднее за день")
    ax.scatter([xs[-1]], [last_y], color="orange", zorder=5, label="31.01 (1 час)")
    ax.axhline(overall, ls="--", color="grey", alpha=.7, label=f"среднее за месяц ({overall:.0f})")
    ax.axvspan(date(2025, 1, 1), date(2025, 1, 9), color="red", alpha=.12, label="праздники")
    weekend_done = False
    for d in days[:-1]:
        if acc[d][0]["day_type"] == "weekend":
            dt = date.fromisoformat(d)
            if not weekend_done:
                ax.axvspan(dt, dt + timedelta(days=1), color="grey", alpha=.15, label="выходные")
                weekend_done = True
            else:
                ax.axvspan(dt, dt + timedelta(days=1), color="grey", alpha=.15)
    ax.set_ylabel("сумма подключений по 5 станциям")
    ax.set_title("Динамика нагрузки по дням (январь 2025)")
    ax.legend(loc="upper right", fontsize=9)
    fig.autofmt_xdate()
    fig.tight_layout()
    fig.savefig(out / "network_daily.png", dpi=150)
    plt.close(fig)


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--db", type=Path, default=Path("output/v4/telecom.sqlite"))
    p.add_argument("--out", type=Path, default=Path("reports"))
    a = p.parse_args()
    a.out.mkdir(parents=True, exist_ok=True)
    rows = load(a.db)
    table = corr_table(rows, a.out)
    chart_corr_heatmap(table, a.out)
    chart_temp_bins(rows, a.out)
    chart_daytype(rows, a.out)
    chart_tower_hour(a.db, a.out)
    chart_daily(rows, a.out)


if __name__ == "__main__":
    main()