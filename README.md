# Pipeline CDC: PostgreSQL → Debezium → Kafka → Spark → Delta Lake (Bronze/Silver/Gold) + Airflow

Dựng theo tài liệu `Huong_dan_dung_pipeline_CDC.docx`. Mọi mật khẩu nằm trong `.env` (không commit file này).

| Thành phần | Image / phiên bản | Cổng |
|---|---|---|
| PostgreSQL (máy chính) | 18.7, DB `bank_source` | 5432 |
| Kafka (KRaft) | `apache/kafka:4.4.0` | 9092 |
| Debezium Connect | `quay.io/debezium/connect:3.7.1.Final` | 8083 |
| Spark + Delta | `bitnamilegacy/spark:3.4.1` + Delta 2.4.0 | 4040 |
| Airflow (standalone) | `apache/airflow:3.4.0` | 8080 |

Airflow UI: http://localhost:8080. Tài khoản lấy từ `AIRFLOW_ADMIN_USER` / `AIRFLOW_ADMIN_PASSWORD` trong `.env`.

Tạo `.env` từ mẫu rồi điền mật khẩu: `copy .env.example .env` (file `.env` không được commit).

## Dựng từ đầu

1. Điền `PG_SUPERUSER_PASSWORD` trong `.env`, rồi chạy bằng PowerShell **Run as Administrator**:
   `powershell -ExecutionPolicy Bypass -File scripts\setup_postgres.ps1`
   (bật `wal_level=logical`, thêm dải Docker vào `pg_hba.conf`, khởi động lại dịch vụ, chạy `sql/01_source_setup.sql` với mật khẩu từ `.env`).
2. `docker compose up -d`
3. Đăng ký connector:
   `docker exec debezium curl -s -X POST -H 'Content-Type: application/json' --data '@/opt/pipeline/debezium/bank-connector.json' http://localhost:8083/connectors`
4. Sinh dữ liệu: `docker exec airflow python /opt/pipeline/tools/generator.py --accounts 200 --tps 10 --duration 60`
5. Bật DAG: `docker exec airflow airflow dags unpause bank_reconcile_publish` và `... unpause circuit_breaker_control`

Gold chỉ có số sau khoảng 10 phút (độ trễ watermark `WATERMARK_DELAY_MINUTES`). Đây là hành vi đúng thiết kế.

## Vận hành

| Việc | Lệnh |
|---|---|
| Trạng thái tổng thể | `docker exec airflow python /opt/pipeline/tools/status.py` |
| Trạng thái connector | `docker exec debezium curl -s http://localhost:8083/connectors/bank-source/status` |
| Log Spark | `docker logs --tail 20 spark` |
| Đối soát ngay | `docker exec airflow airflow dags trigger bank_reconcile_publish` |
| Đối soát toàn bộ | `docker exec airflow bash -c 'IFS=; airflow dags trigger bank_reconcile_publish --conf $(cat /opt/pipeline/tools/full_reconcile.json)'` |

## Xem dữ liệu Delta Lake và báo cáo Gold

Delta Lake nằm trong Docker volume `delta-data` (`/data/delta` trong container), không có trên ổ đĩa Windows.
Dùng `tools/view_delta.py` (chạy trong container airflow):

| Việc | Lệnh |
|---|---|
| Liệt kê mọi bảng (version, số dòng, số file parquet) | `docker exec airflow python /opt/pipeline/tools/view_delta.py list` |
| Xem nội dung bảng | `docker exec airflow python /opt/pipeline/tools/view_delta.py show silver/fact_transfer --rows 20` |
| Báo cáo Gold (phiên bản đã duyệt) | `docker exec airflow python /opt/pipeline/tools/view_delta.py show gold/transfer_daily` |
| Lọc / chọn cột | `... show silver/fact_transfer --where "status = 'FAILED'" --cols transaction_id,amount,status` |
| Các file .parquet của bảng | `... files silver/fact_transfer` |
| Lịch sử phiên bản (time travel) | `... history gold/transfer_daily`, rồi `... show gold/transfer_daily --version 1` |

Xuất CSV ra `exports\<thời gian>\` (UTF-8 BOM, mở thẳng bằng Excel hoặc DBeaver):
`.\scripts\export_reports.ps1` (Gold), `.\scripts\export_reports.ps1 silver`, `.\scripts\export_reports.ps1 all`.

Gold luôn đọc theo `_control/publish_pointer`, tức phiên bản đã qua đối soát. `--latest` xem bản mới nhất chưa duyệt.

## Kiểm thử Circuit Breaker

1. `docker exec -u root airflow /home/airflow/.local/bin/python /opt/pipeline/tools/inject_fault.py --rows 5`
2. Đối soát toàn bộ (lệnh trên) → FAIL, breaker OPEN.
3. `docker exec airflow python /opt/pipeline/tools/request_repair.py`
4. `docker exec spark bash /opt/pipeline/spark/repair.sh`
5. Sửa `approved_by`/`reason` trong `tools/breaker_half_open.json`, rồi
   `docker exec airflow bash -c 'IFS=; airflow dags trigger circuit_breaker_control --conf $(cat /opt/pipeline/tools/breaker_half_open.json)'`
6. Đối soát toàn bộ lại → PASS, breaker CLOSED, Gold công bố phiên bản mới.

Trong Git Bash, đặt `MSYS_NO_PATHCONV=1` trước các lệnh `docker exec` có đường dẫn `/opt/...`.

## Thực nghiệm chương 3 (đo đạc + tiêm lỗi)

Báo cáo: `bao_cao/Chuong_3_Thuc_nghiem_va_danh_gia.docx`, hình trong `bao_cao/hinh/`.
Chạy lại toàn bộ (Git Bash, từ thư mục project; mất khoảng 1,5 giờ):

| Script | Kịch bản |
|---|---|
| `experiments/01_load.sh` | Baseline 15 GD/s × 5 phút, tải 5 và 30 GD/s, đo độ trễ từng chặng + tài nguyên |
| `experiments/02_trigger.sh` | Đánh đổi chu kỳ micro-batch 10/30/60 giây (dùng `experiments/compose.trigger.yml`) |
| `experiments/03_interrupt.sh`, `03b_airflow.sh` | docker kill Spark/Debezium/Kafka/Airflow, đo RTO |
| `experiments/04_dup.sh` | Phát lại bản tin trùng vào Kafka |
| `experiments/05_late.sh` | Dữ liệu đến trễ 3 phút và 16 phút |
| `experiments/06_faults.sh` | 10 vòng tiêm sai lệch vào Silver → phát hiện → khôi phục → CLOSED |

Công cụ đo nằm ở `tools/bench/` (latency, snapshot, fault, replay, rto, charts). Kết quả thô ở `tools/bench/out/` và `experiments/results/`.
Vẽ biểu đồ cần matplotlib trong container airflow: `docker exec airflow python -m pip install matplotlib` (mất khi tạo lại container).

## Gỡ bỏ (đúng thứ tự)

1. `docker exec debezium curl -s -X DELETE http://localhost:8083/connectors/bank-source`
2. `docker compose down -v`
3. Trên PostgreSQL: `SELECT pg_drop_replication_slot('bank_cdc_slot');`, nếu không slot sẽ giữ WAL tới 10 GB.
