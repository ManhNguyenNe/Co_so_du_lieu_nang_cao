"""
Tinh RTO tu do tre tung su kien (latency_int_<comp>.csv) va moc kill/start (out/host/interrupt.txt).
  RTO du lieu  = (thoi diem su kien bi anh huong cuoi cung vao Silver) - thoi diem kill
  su kien bi anh huong = e2e commit->Silver > P99 cua baseline
"""
import json, re, sys
import pandas as pd

OUT = "/opt/pipeline/tools/bench/out"
p99 = json.load(open(f"{OUT}/latency_baseline.json"))["e2e_commit_to_silver_s"]["p99"]
rows = []
for line in open(f"{OUT}/host/interrupt.txt"):
    comp = line.split()[0].replace("int_", "")
    kv = dict(re.findall(r"(\w+)=([^\s\[]+)", line))
    row = {"comp": comp, "down_s": int(kv["down"])}
    if comp == "airflow":
        row.update(rto_s=int(kv["rto_total"]), healthy_after_start_s=int(kv["healthy_after_start"]),
                   affected_events=0, max_latency_s=None, lost=0, note="Gold cong bo lai sau lan chay theo lich ke tiep")
        rows.append(row); continue
    kill, start = pd.Timestamp(int(kv["kill"]), unit="s", tz="UTC"), pd.Timestamp(int(kv["start"]), unit="s", tz="UTC")
    d = pd.read_csv(f"{OUT}/latency_int_{comp}.csv", parse_dates=["commit"]).dropna(subset=["e2e_silver"])
    d["silver_at"] = d["commit"] + pd.to_timedelta(d["e2e_silver"], unit="s")
    aff = d[d["e2e_silver"] > p99]
    last = aff["silver_at"].max() if not aff.empty else kill
    row.update(rto_s=round((last - kill).total_seconds(), 1), catchup_after_start_s=round((last - start).total_seconds(), 1),
               affected_events=int(len(aff)), max_latency_s=round(float(d["e2e_silver"].max()), 1),
               bronze_dup_events=int(kv.get("bronze_dup_events", 0)))
    rows.append(row)
df = pd.DataFrame(rows)
df.to_csv(f"{OUT}/rto.csv", index=False)
print(df.to_string(index=False))
