// Ve so do kien truc (Hinh 3.1, ban gon) dang SVG; xuat PNG bang Chrome headless.
//   node arch_diagram.js <out.svg>
const fs = require("fs");
const W = 2048, H = 1290;
const GRAY = ["#F1EFE8", "#5F5E5A"], TEAL = ["#E1F5EE", "#0F6E56"], PURP = ["#EEEDFE", "#534AB7"];
const TXT = "#1F2328", SUB = "#3D4148";
const out = [];
const esc = (s) => s.replace(/&/g, "&amp;").replace(/</g, "&lt;");
const text = (x, y, s, o = {}) => out.push(`<text x="${x}" y="${y}" font-size="${o.size || 23}" font-weight="${o.bold ? 700 : 400}" fill="${o.color || SUB}" text-anchor="${o.anchor || "middle"}" dominant-baseline="central">${esc(s)}</text>`);

function box(x0, y0, x1, y1, col, title, subs = [], size = 31) {
  out.push(`<rect x="${x0}" y="${y0}" width="${x1 - x0}" height="${y1 - y0}" rx="14" fill="${col[0]}" stroke="${col[1]}" stroke-width="4"/>`);
  const cx = (x0 + x1) / 2, cy = (y0 + y1) / 2;
  if (!subs.length) return text(cx, cy, title, { size, bold: true, color: TXT });
  const top = cy - (subs.length * 27) / 2 - 8;
  text(cx, top, title, { size, bold: true, color: TXT });
  subs.forEach((s, i) => text(cx, top + 44 + i * 28, s, { size: 22 }));
}
function zone(x0, y0, x1, y1, color, label, lx, ly) {
  out.push(`<rect x="${x0}" y="${y0}" width="${x1 - x0}" height="${y1 - y0}" rx="24" fill="none" stroke="${color}" stroke-width="4.5" stroke-dasharray="14 11"/>`);
  text(lx, ly, label, { size: 29, bold: true, color, anchor: "start" });
}
let mid = 0;
function arrow(x0, y0, x1, y1, color = "#4B5563", dash = false, curve = 0, w = 4) {
  mid += 1;
  out.push(`<marker id="m${mid}" viewBox="0 0 10 10" refX="9" refY="5" markerWidth="5" markerHeight="5" orient="auto"><path d="M0 0L10 5L0 10z" fill="${color}"/></marker>`);
  const d = curve ? `M${x0} ${y0} Q${(x0 + x1) / 2} ${Math.max(y0, y1) + curve} ${x1} ${y1}` : `M${x0} ${y0} L${x1} ${y1}`;
  out.push(`<path d="${d}" fill="none" stroke="${color}" stroke-width="${w}" ${dash ? 'stroke-dasharray="12 9"' : ""} marker-end="url(#m${mid})"/>`);
}

zone(48, 30, 2008, 300, "#5F5E5A", "MÁY CHÍNH (OLTP)", 75, 68);
zone(48, 338, 2008, 1255, "#185FA5", "DOCKER", 75, 1220);
zone(667, 692, 1388, 1208, "#0F6E56", "Delta Lake", 695, 728);

box(140, 115, 768, 262, GRAY, "PostgreSQL 16+ (bank_source)");
box(1503, 115, 1946, 262, GRAY, "DBeaver / psql");
box(139, 384, 582, 547, TEAL, "Debezium 3.7.1");
box(139, 615, 582, 778, TEAL, "Kafka 4.4 (KRaft)");
box(139, 846, 582, 1009, TEAL, "Spark 3.4.1 + Delta 2.4");
box(712, 800, 908, 947, TEAL, "Bronze", ["sự kiện CDC"], 28);
box(945, 800, 1141, 947, TEAL, "Silver", ["bản sạch"], 28);
box(1178, 800, 1358, 947, TEAL, "Gold", ["chỉ tiêu"], 28);
box(712, 1062, 1358, 1193, GRAY, "_control", ["watermark · quarantine · late_records · recon_runs", "recon_diffs · circuit_breaker · publish_pointer"], 28);
box(1472, 384, 1962, 578, PURP, "Airflow 3.4 (standalone)", ["DAG bank_reconcile_publish (5 phút)", "DAG circuit_breaker_control (thủ công)"]);
box(1472, 646, 1962, 824, PURP, "Engine đối soát 3 tầng");
box(1472, 877, 1962, 1040, PURP, "Circuit breaker", ["OPEN → chặn Gold", "HALF_OPEN cần phê duyệt"]);
box(1472, 1092, 1962, 1224, GRAY, "Báo cáo / BI", ["đọc Gold qua publish_pointer"]);

arrow(361, 264, 361, 378); text(385, 318, "đọc WAL", { anchor: "start", size: 22 });
arrow(361, 549, 361, 609); arrow(361, 780, 361, 840);
arrow(584, 925, 704, 879);
arrow(910, 873, 939, 873); arrow(1143, 873, 1172, 873, "#7F77DD");
arrow(1717, 580, 1717, 640, "#534AB7"); arrow(1717, 826, 1717, 871, "#534AB7");
arrow(1470, 655, 778, 244, "#534AB7", true, 0, 3);
text(1300, 362, "đối soát đọc nguồn (cdc_user)", { color: "#534AB7", size: 22 });
arrow(1470, 737, 1158, 797, "#534AB7", true, 0, 3);
arrow(1470, 955, 1364, 904, "#534AB7");
arrow(1360, 1128, 1464, 1158, "#5F5E5A");
arrow(812, 951, 1040, 953, "#D85A30", true, 120, 3);
text(733, 1040, "repair_from_bronze", { color: "#D85A30", anchor: "start", size: 22 });

const svg = `<svg xmlns="http://www.w3.org/2000/svg" width="${W}" height="${H}" viewBox="0 0 ${W} ${H}" font-family="Segoe UI, Arial, sans-serif">
<rect width="${W}" height="${H}" fill="#FFFFFF"/>
${out.join("\n")}
</svg>`;
fs.writeFileSync(process.argv[2] || "arch.svg", svg, "utf8");
console.log("svg ok");
