"""
DAG dieu phoi: doi soat -> circuit breaker -> dung Gold -> cong bo.

  plan_run        : lay watermark (cutoff) va xac dinh pham vi ngay can doi soat
  reconcile       : doi soat 3 tang nguon <-> Silver (giao dich, so cai, tai khoan)
  update_breaker  : FAIL -> OPEN ; PASS + HALF_OPEN -> CLOSED
  breaker_gate    : OPEN -> bo qua build_gold, publish (giu phien ban Gold cu)
  build_gold      : tinh lai Gold cho cac ngay trong pham vi (ghi de theo phan vung)
  publish         : ghi publish_pointer (phien ban Gold da duoc duyet)

Chay doi soat toan bo: Trigger DAG w/ config {"full": true}
"""
from datetime import datetime, timedelta

from airflow.sdk import dag, task, get_current_context


@dag(
    dag_id="bank_reconcile_publish",
    schedule="*/5 * * * *",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 1, "retry_delay": timedelta(seconds=30)},
    tags=["cdc", "reconcile"],
    doc_md=__doc__,
)
def bank_reconcile_publish():

    @task
    def maintenance():
        """Chay truoc plan_run (tuan tu) de khong ghi dong thoi voi buoc dung Gold."""
        from pipeline_lib import recon
        print(recon.maintain_tables())

    @task.short_circuit(ignore_downstream_trigger_rules=True)
    def plan_run():
        from pipeline_lib import recon
        conf = (get_current_context()["dag_run"].conf or {})
        p = recon.plan(full=bool(conf.get("full", False)))
        print(p)
        return False if p["skip"] else p

    @task
    def reconcile(p: dict):
        from pipeline_lib import recon
        result = recon.reconcile(p)
        print(result)
        return result

    @task
    def update_breaker(result: dict):
        from pipeline_lib import recon
        state = recon.apply_breaker(result)
        print(f"Circuit breaker: {state}")
        return state

    @task.short_circuit(ignore_downstream_trigger_rules=True)
    def breaker_gate(state: str):
        if state != "CLOSED":
            print(f"Circuit breaker {state}: KHONG dung Gold, giu phien ban da cong bo truoc do")
            return False
        return True

    @task
    def build_gold(p: dict):
        from pipeline_lib import recon
        v = recon.build_gold(p)
        print(v)
        return v

    @task
    def publish(p: dict, result: dict, versions: dict):
        from pipeline_lib import recon
        recon.publish(p, result["run_id"], versions)
        print(f"Da cong bo Gold: {versions} cutoff={p['cutoff']}")

    m = maintenance()
    p = plan_run()
    m >> p
    result = reconcile(p)
    state = update_breaker(result)
    gate = breaker_gate(state)
    versions = build_gold(p)
    gate >> versions
    publish(p, result, versions)


bank_reconcile_publish()
