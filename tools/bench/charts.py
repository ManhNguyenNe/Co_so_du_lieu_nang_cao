"""
Ve bieu do chuong 3 tu ket qua thuc nghiem.
  Dau vao : /opt/pipeline/tools/bench/out/*.json|csv  va  out/host/* (file ket qua tu may host)
  Dau ra  : /opt/pipeline/tools/bench/out/charts/*.png
"""
import glob, json, os, re, warnings
warnings.filterwarnings("ignore")
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd

OUT = "/opt/pipeline/tools/bench/out"
HOST = f"{OUT}/host"
CH = f"{OUT}/charts"
os.makedirs(CH, exist_ok=True)
plt.rcParams.update({"font.family": "DejaVu Sans", "font.size": 10.5, "axes.grid": True, "grid.linestyle": ":",
                     "grid.alpha": .6, "axes.spines.top": False, "axes.spines.right": False, "figure.dpi": 150})
C = {"blue": "#2B7BB9", "orange": "#F39C12", "red": "#C0392B", "green": "#27AE60", "gray": "#7F8C8D",
     "purple": "#6C5CE7", "navy": "#1F3A5F"}
J = lambda n: json.load(open(f"{OUT}/{n}.json"))


def save(fig, name):
    fig.tight_layout()
    fig.savefig(f"{CH}/{name}.png", dpi=150)
    plt.close(fig)
    print("chart", name)


def stats(label):
    f = f"{HOST}/stats_{label}.csv"
    if not os.path.exists(f):
        return pd.DataFrame()
    s = pd.read_csv(f)
    s["cpu"] = s["cpu"].str.rstrip("%").astype(float)
    def mib(x):
        v = x.split("/")[0].strip()
        n = float(re.findall(r"[\d.]+", v)[0])
        return n * 1024 if "GiB" in v else n / 1024 if "KiB" in v else n
    s["mem"] = s["mem"].map(mib)
    return s


# ---------------------------------------------------------------- 1. do tre tung chang (baseline)
b = J("latency_baseline")
stages = [("stage1_commit_to_kafka_s", "Chặng 1\n(PG → Kafka)"), ("stage2_kafka_to_bronze_s", "Chặng 2\n(Kafka → Bronze)"),
          ("stage3_bronze_to_silver_s", "Chặng 3\n(Bronze → Silver)"), ("e2e_commit_to_silver_s", "Toàn trình\n(Commit → Silver)")]
fig, ax = plt.subplots(figsize=(9, 4.2))
x = np.arange(len(stages)); w = .26
for i, (p, col, lab) in enumerate([("p50", C["blue"], "P50 (trung vị)"), ("p95", C["orange"], "P95"), ("p99", C["red"], "P99")]):
    v = [b[k][p] for k, _ in stages]
    bars = ax.bar(x + (i - 1) * w, v, w, color=col, label=lab)
    for r, val in zip(bars, v):
        ax.text(r.get_x() + r.get_width() / 2, val + .4, f"{val:.1f}", ha="center", fontsize=8)
ax.set_xticks(x, [s for _, s in stages]); ax.set_ylabel("Thời gian trễ (giây)"); ax.legend(loc="upper left")
save(fig, "fig_latency_stages")

# ---------------------------------------------------------------- 2. CDF commit -> Silver theo muc tai
fig, ax = plt.subplots(figsize=(9, 4.2))
for lab, name, col in [("5 GD/giây", "load5", C["green"]), ("15 GD/giây", "baseline", C["blue"]), ("30 GD/giây", "load30", C["red"])]:
    d = pd.read_csv(f"{OUT}/latency_{name}.csv")["e2e_silver"].dropna().sort_values()
    ax.plot(d.values, np.linspace(0, 100, len(d)), color=col, lw=2, label=f"{lab} (P50 {d.median():.1f}s, P95 {d.quantile(.95):.1f}s)")
ax.axvline(30, color=C["gray"], ls="--", lw=1); ax.text(30.5, 5, "chu kỳ micro-batch 30s", color=C["gray"], fontsize=8.5)
ax.set_xlabel("Độ trễ commit PostgreSQL → Silver (giây)"); ax.set_ylabel("Tỷ lệ sự kiện tích lũy (%)"); ax.legend(loc="upper left")
save(fig, "fig_latency_cdf_load")

# ---------------------------------------------------------------- 3. tai nguyen container theo muc tai
rows = []
for lab, name in [("5 GD/s", "load5"), ("15 GD/s", "baseline"), ("30 GD/s", "load30")]:
    s = stats(name)
    if s.empty:
        continue
    g = s.groupby("name").agg(cpu=("cpu", "mean"), cpu_max=("cpu", "max"), mem=("mem", "mean"))
    g["load"] = lab
    rows.append(g.reset_index())
res = pd.concat(rows)
res.to_csv(f"{CH}/resource_by_load.csv", index=False)
fig, (a1, a2) = plt.subplots(1, 2, figsize=(10, 4))
names = ["kafka", "debezium", "spark", "airflow"]; loads = res["load"].unique(); w = .26
for i, ld in enumerate(loads):
    r = res[res["load"] == ld].set_index("name").reindex(names)
    a1.bar(np.arange(4) + (i - 1) * w, r["cpu"], w, label=ld, color=[C["green"], C["blue"], C["red"]][i])
    a2.bar(np.arange(4) + (i - 1) * w, r["mem"] / 1024, w, label=ld, color=[C["green"], C["blue"], C["red"]][i])
a1.set_xticks(range(4), names); a1.set_ylabel("CPU trung bình (% của 1 lõi)"); a1.legend()
a2.set_xticks(range(4), names); a2.set_ylabel("RAM trung bình (GiB)")
save(fig, "fig_resource_load")

# ---------------------------------------------------------------- 4. do tre commit -> Gold (baseline)
if "e2e_commit_to_gold_s" in b and b["e2e_commit_to_gold_s"].get("n"):
    g = pd.read_csv(f"{OUT}/latency_baseline.csv")["e2e_gold"].dropna() / 60
    fig, ax = plt.subplots(figsize=(9, 4))
    ax.hist(g, bins=30, color=C["purple"], alpha=.85)
    ax.axvline(10, color=C["red"], ls="--"); ax.text(10.1, ax.get_ylim()[1] * .9, "độ trễ watermark = 10 phút", color=C["red"], fontsize=9)
    ax.axvline(g.median(), color=C["navy"], ls=":"); ax.text(g.median() + .1, ax.get_ylim()[1] * .75, f"P50 = {g.median():.1f} phút", color=C["navy"], fontsize=9)
    ax.set_xlabel("Độ trễ commit → Gold đã đối soát và công bố (phút)"); ax.set_ylabel("Số giao dịch")
    save(fig, "fig_latency_gold")

# ---------------------------------------------------------------- 5. RTO theo thanh phan
if os.path.exists(f"{OUT}/rto.csv"):        # do tools/bench/rto.py tinh tu do tre tung su kien
    rto = pd.read_csv(f"{OUT}/rto.csv")
    fig, ax = plt.subplots(figsize=(9, 4))
    names = {"spark": "Spark Streaming", "debezium": "Debezium Connect", "kafka": "Kafka broker", "airflow": "Airflow (điều phối)"}
    comps = [names[c] for c in rto["comp"]]
    down = rto["down_s"].astype(float); total = rto["rto_s"].astype(float)
    ax.barh(comps, down, color=C["gray"], label="Thành phần bị dừng (giả lập 45 giây)")
    ax.barh(comps, total - down, left=down, color=C["orange"], label="Khởi động lại + xử lý dữ liệu tồn đọng")
    for i, t in enumerate(total):
        ax.text(t + 4, i, f"RTO = {t:.0f}s", va="center", fontsize=9)
    ax.invert_yaxis(); ax.set_xlabel("Thời gian (giây) tính từ lúc sự cố xảy ra")
    ax.legend(loc="upper center", bbox_to_anchor=(.5, -.18), ncol=2, fontsize=8.5, frameon=False)
    ax.set_xlim(0, total.max() * 1.2)
    save(fig, "fig_rto")

# ---------------------------------------------------------------- 6. do tre trong luc Spark bi kill
if os.path.exists(f"{OUT}/latency_int_spark.csv"):
    d = pd.read_csv(f"{OUT}/latency_int_spark.csv", parse_dates=["commit"]).dropna(subset=["e2e_silver"])
    d = d.sort_values("commit"); t0 = d["commit"].min()
    fig, ax = plt.subplots(figsize=(9, 4))
    ax.scatter((d["commit"] - t0).dt.total_seconds(), d["e2e_silver"], s=3, color=C["blue"], alpha=.5)
    ax.set_xlabel("Thời điểm commit kể từ đầu kịch bản (giây)"); ax.set_ylabel("Độ trễ commit → Silver (giây)")
    # Moc pha lay tu docker logs -t spark (cua so bat dau 17:39:20 UTC):
    #  kill 17:40:20 (+60) | start 17:41:07 (+107) | "Streaming started" 17:41:21 (+121)
    #  bao tri OPTIMIZE+VACUUM 84,2s xong 17:42:47 (+207) | batch ton dong 17:43:02 (+222)
    top = d["e2e_silver"].max()
    for a, b_, col, txt in ((60, 107, C["red"], "Spark bị dừng\n(45s)"), (107, 121, C["gray"], "JVM\nkhởi động"),
                            (121, 207, C["orange"], "Bảo trì OPTIMIZE+VACUUM\nở lô đầu sau khởi động (84s)"),
                            (207, 222, C["green"], "Xử lý\ntồn đọng")):
        ax.axvspan(a, b_, color=col, alpha=.15)
        ax.text((a + b_) / 2, top * 1.02, txt, color=col, fontsize=7.5, ha="center", va="bottom")
    ax.set_ylim(0, top * 1.22)
    save(fig, "fig_spark_kill_timeline")

# ---------------------------------------------------------------- 7. trung lap + den tre
if os.path.exists(f"{OUT}/dup_counts.json"):
    dc = J("dup_counts")
    src = {"Sập Debezium\n(gửi lại)": 318, "Sập Kafka\n(gửi lại)": 1966, "Phát lại đợt A\n(400 bản tin)": 400,
           "Phát lại đợt B\n(200 bản tin trễ)": 200}
    fig, (a1, a2) = plt.subplots(1, 2, figsize=(10, 4), gridspec_kw={"width_ratios": [1.6, 1]})
    bars = a1.bar(list(src), list(src.values()), color=[C["blue"], C["blue"], C["orange"], C["orange"]])
    for r in bars:
        a1.text(r.get_x() + r.get_width() / 2, r.get_height() + 25, f"{int(r.get_height())}", ha="center", fontsize=9)
    a1.set_ylabel("Số bản tin trùng (khóa + LSN) ở Bronze"); a1.tick_params(axis="x", labelsize=8.5)
    tot = dc["bronze_transactions_dup"] + dc["bronze_ledger_entries_dup"] + dc["bronze_accounts_dup"]
    a2.bar(["Bronze\n(bản tin trùng)", "Silver\n(khóa trùng)"],
           [tot, dc["silver_fact_transfer_dupkeys"] + dc["silver_fact_ledger_entry_dupkeys"] + dc["silver_dim_account_dupkeys"]],
           color=[C["gray"], C["green"]])
    a2.text(0, tot + 25, f"{tot}", ha="center", fontsize=9); a2.text(1, 25, "0", ha="center", fontsize=10, color=C["green"])
    a2.set_ylim(0, tot * 1.15)
    save(fig, "fig_duplicates")

# ---------------------------------------------------------------- 8. sai lech: thoi gian phat hien / khoi phuc
if os.path.exists(f"{HOST}/faults.jsonl"):
    F = [json.loads(l) for l in open(f"{HOST}/faults.jsonl")]
    df = pd.DataFrame([{"label": f["label"], "mode": f["mode"], "n": f["n"],
                        "detect": f["t_detect"] - f["t_inject"], "repair": f["t_repair_end"] - f["t_repair_start"],
                        "approve_recheck": f["t_closed"] - f["t_repair_end"],
                        "gap": f["t_repair_start"] - f["t_detect"],
                        "status": f["detect"]["status"], "injected": f["detect"].get("injected"),
                        "detected": f["detect"].get("detected"), "diff_types": f["detect"]["diff_types"],
                        "src": f["detect"]["src"], "silver": f["detect"]["silver"],
                        "src_amount": f["detect"]["src_amount"], "silver_amount": f["detect"]["silver_amount"],
                        "final": f["final"]["status"], "breaker_final": f["final"]["breaker"],
                        "gold_before": f["gold_before"], "gold_open": f["gold_during_open"], "gold_after": f["gold_after"]}
                       for f in F])
    df["mttr"] = df["gap"] + df["repair"] + df["approve_recheck"]     # tu luc phat hien -> CLOSED
    df["total"] = df["detect"] + df["mttr"]                            # tu luc tiem loi -> CLOSED
    df.to_csv(f"{CH}/faults.csv", index=False)
    fig, ax = plt.subplots(figsize=(9.5, 4.4))
    lbl = [f"{r.label.split('_')[0].upper()}\n{r.mode}" for r in df.itertuples()]
    ax.bar(lbl, df["detect"], color=C["red"], label="Phát hiện (tiêm lỗi → đối soát FAIL)")
    ax.bar(lbl, df["gap"] + df["repair"], bottom=df["detect"], color=C["orange"], label="Khôi phục Silver từ Bronze")
    ax.bar(lbl, df["approve_recheck"], bottom=df["detect"] + df["gap"] + df["repair"], color=C["green"], label="Duyệt HALF_OPEN + đối soát lại → CLOSED")
    ax.set_ylabel("Thời gian (giây)"); ax.legend(fontsize=8.5, loc="upper left"); plt.xticks(fontsize=8.5)
    save(fig, "fig_fault_mttr")

# ---------------------------------------------------------------- 9. danh doi trigger
tr = []
for T in (10, 30, 60):
    try:
        l = J(f"latency_trig{T}")
    except FileNotFoundError:
        continue
    s = stats(f"trig{T}")
    sp = s[s["name"] == "spark"]
    tr.append({"T": T, "p50": l["e2e_commit_to_silver_s"]["p50"], "p95": l["e2e_commit_to_silver_s"]["p95"],
               "spark_cpu": sp["cpu"].mean(), "spark_mem": sp["mem"].mean()})
win = {}
if os.path.exists(f"{HOST}/windows.txt"):
    for line in open(f"{HOST}/windows.txt"):
        m = re.search(r"^(trig\d+).*silver_commits=(\d+) bronze_commits=(\d+)", line)
        if m:
            win[int(m.group(1)[4:])] = (int(m.group(2)), int(m.group(3)))
tr = pd.DataFrame(tr)
if not tr.empty:
    tr["silver_commits_per_min"] = tr["T"].map(lambda t: win.get(t, (np.nan,))[0] / 3.0)
    tr.to_csv(f"{CH}/tradeoff_trigger.csv", index=False)
    fig, (a1, a2) = plt.subplots(1, 2, figsize=(10, 4)); x = np.arange(len(tr)); w = .36
    labels = [f"Trigger {t}s" for t in tr["T"]]
    for off, col, lab in ((-w / 2, C["blue"], "p50"), (w / 2, C["orange"], "p95")):
        bars = a1.bar(x + off, tr[lab], w, color=col, label=f"Độ trễ {lab.upper()}")
        for r in bars:
            a1.text(r.get_x() + r.get_width() / 2, r.get_height() + .8, f"{r.get_height():.1f}", ha="center", fontsize=8.5)
    a1.set_xticks(x, labels); a1.set_ylabel("Độ trễ commit → Silver (giây)"); a1.legend(fontsize=8.5)
    bars = a2.bar(x - w / 2, tr["spark_cpu"], w, color=C["red"], label="CPU Spark trung bình (%)")
    for r in bars:
        a2.text(r.get_x() + r.get_width() / 2, r.get_height() + 4, f"{r.get_height():.0f}%", ha="center", fontsize=8.5)
    a3 = a2.twinx(); a3.grid(False); a3.spines["right"].set_visible(True)
    bars = a3.bar(x + w / 2, tr["silver_commits_per_min"], w, color=C["purple"], label="Commit Delta Silver/phút")
    for r in bars:
        a3.text(r.get_x() + r.get_width() / 2, r.get_height() + .1, f"{r.get_height():.1f}", ha="center", fontsize=8.5)
    a2.set_xticks(x, labels); a2.set_ylabel("CPU Spark trung bình (% của 1 lõi)"); a3.set_ylabel("Số commit Delta Silver mỗi phút")
    h1, l1 = a2.get_legend_handles_labels(); h2, l2 = a3.get_legend_handles_labels()
    a2.legend(h1 + h2, l1 + l2, fontsize=8.5, loc="upper right")
    save(fig, "fig_tradeoff_trigger")
print("done")
