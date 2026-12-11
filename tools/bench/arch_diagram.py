"""Ve lai so do kien truc (Hinh 3.1) - ban gon: bo cac dong phu chi tiet ky thuat.
Dau ra: /opt/pipeline/tools/bench/out/charts/fig_architecture_clean.png
"""
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.patches import FancyBboxPatch, FancyArrowPatch

W, H = 2048, 1290
fig = plt.figure(figsize=(W / 150, H / 150), dpi=150)
ax = fig.add_axes([0, 0, 1, 1]); ax.set_xlim(0, W); ax.set_ylim(H, 0); ax.axis("off")

GRAY = ("#F1EFE8", "#5F5E5A"); TEAL = ("#E1F5EE", "#0F6E56"); PURP = ("#EEEDFE", "#534AB7")
TXT, SUB = "#1F2328", "#3D4148"


def box(x0, y0, x1, y1, col, title, subs=(), fs=15):
    ax.add_patch(FancyBboxPatch((x0, y0), x1 - x0, y1 - y0, boxstyle="round,pad=0,rounding_size=14",
                                fc=col[0], ec=col[1], lw=2.6, zorder=2))
    cy = (y0 + y1) / 2
    if not subs:
        ax.text((x0 + x1) / 2, cy, title, ha="center", va="center", fontsize=fs, weight="bold", color=TXT, zorder=3)
        return
    gap = 27
    top = cy - (len(subs) * gap) / 2 - 6
    ax.text((x0 + x1) / 2, top, title, ha="center", va="center", fontsize=fs, weight="bold", color=TXT, zorder=3)
    for i, s_ in enumerate(subs):
        ax.text((x0 + x1) / 2, top + 42 + i * gap, s_, ha="center", va="center", fontsize=11.5, color=SUB, zorder=3)


def zone(x0, y0, x1, y1, color, label, lx, ly, lc=None):
    ax.add_patch(FancyBboxPatch((x0, y0), x1 - x0, y1 - y0, boxstyle="round,pad=0,rounding_size=24",
                                fc="none", ec=color, lw=2.8, ls=(0, (6, 5)), zorder=1))
    ax.text(lx, ly, label, ha="left", va="center", fontsize=15, weight="bold", color=lc or color, zorder=3)


def arrow(p0, p1, color="#4B5563", ls="-", lw=2.4, rad=0.0):
    ax.add_patch(FancyArrowPatch(p0, p1, arrowstyle="-|>", mutation_scale=22, color=color, lw=lw, ls=ls,
                                 connectionstyle=f"arc3,rad={rad}", zorder=1.5, shrinkA=0, shrinkB=0))


# vung
zone(48, 30, 2008, 300, "#5F5E5A", "MÁY CHÍNH (OLTP)", 75, 65)
zone(48, 338, 2008, 1255, "#185FA5", "DOCKER", 75, 1220)
zone(667, 692, 1388, 1208, "#0F6E56", "Delta Lake", 695, 726)

# may chinh
box(140, 115, 768, 262, GRAY, "PostgreSQL 16+ (bank_source)", fs=16)
box(1503, 115, 1946, 262, GRAY, "DBeaver / psql", fs=16)

# luong du lieu
box(139, 384, 582, 547, TEAL, "Debezium 3.7.1", fs=16)
box(139, 615, 582, 778, TEAL, "Kafka 4.4 (KRaft)", fs=16)
box(139, 846, 582, 1009, TEAL, "Spark 3.4.1 + Delta 2.4", fs=16)
box(712, 800, 908, 947, TEAL, "Bronze", ["sự kiện CDC"])
box(945, 800, 1141, 947, TEAL, "Silver", ["bản sạch"])
box(1178, 800, 1358, 947, TEAL, "Gold", ["chỉ tiêu"])
box(712, 1062, 1358, 1193, GRAY, "_control", ["watermark · quarantine · late_records · recon_runs",
                                              "recon_diffs · circuit_breaker · publish_pointer"])

# luong kiem soat
box(1472, 384, 1962, 578, PURP, "Airflow 3.4 (standalone)", ["DAG bank_reconcile_publish (5 phút)",
                                                               "DAG circuit_breaker_control (thủ công)"], fs=16)
box(1472, 646, 1962, 824, PURP, "Engine đối soát 3 tầng", fs=16)
box(1472, 877, 1962, 1040, PURP, "Circuit breaker", ["OPEN → chặn Gold", "HALF_OPEN cần phê duyệt"], fs=16)
box(1472, 1092, 1962, 1224, GRAY, "Báo cáo / BI", ["đọc Gold qua publish_pointer"], fs=16)

# mui ten luong du lieu
arrow((361, 264), (361, 380)); ax.text(385, 318, "đọc WAL", fontsize=11.5, color=SUB, va="center")
arrow((361, 549), (361, 611)); arrow((361, 780), (361, 842))
arrow((584, 925), (706, 878))
arrow((910, 873), (941, 873)); arrow((1143, 873), (1174, 873), color="#7F77DD")
# luong kiem soat
arrow((1717, 580), (1717, 642), color="#534AB7"); arrow((1717, 826), (1717, 873), color="#534AB7")
arrow((1470, 655), (774, 242), color="#534AB7", ls=(0, (6, 5)), lw=2.0)
ax.text(1300, 362, "đối soát đọc nguồn (cdc_user)", fontsize=11.5, color="#534AB7", ha="center", va="center")
arrow((1470, 737), (1155, 797), color="#534AB7", ls=(0, (6, 5)), lw=2.0)
arrow((1470, 955), (1362, 903), color="#534AB7")
arrow((1360, 1128), (1466, 1158), color="#5F5E5A")
# khoi phuc tu Bronze
arrow((812, 950), (1040, 952), color="#D85A30", ls=(0, (5, 4)), lw=2.0, rad=0.55)
ax.text(733, 1040, "repair_from_bronze", fontsize=11.5, color="#D85A30", va="center")

fig.savefig("/opt/pipeline/tools/bench/out/charts/fig_architecture_clean.png", dpi=150, facecolor="white")
print("saved")
