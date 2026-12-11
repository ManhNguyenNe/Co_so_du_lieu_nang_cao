"""
DAG thu cong de nguoi van hanh dieu khien Circuit Breaker.

  HALF_OPEN : sau khi da xu ly sai lech -> lan doi soat ke tiep dat se tu dong CLOSED
  OPEN      : ngat thu cong (vi du khi biet nguon dang co su co)
Bat buoc nhap nguoi phe duyet va ly do (luu vao _control/circuit_breaker de kiem toan).
"""
from datetime import datetime

from airflow.sdk import dag, task, Param, get_current_context


@dag(
    dag_id="circuit_breaker_control",
    schedule=None,
    start_date=datetime(2026, 1, 1),
    catchup=False,
    tags=["cdc", "ops"],
    doc_md=__doc__,
    params={
        "action": Param("HALF_OPEN", enum=["HALF_OPEN", "OPEN"]),
        "approved_by": Param("", type="string", minLength=1),
        "reason": Param("", type="string", minLength=5),
    },
)
def circuit_breaker_control():

    @task
    def change_state():
        from pipeline_lib import recon
        params = get_current_context()["params"]
        before = recon.breaker_state()
        if params["action"] == "HALF_OPEN" and before != "OPEN":
            raise ValueError(f"Chi chuyen HALF_OPEN khi dang OPEN (hien tai: {before})")
        recon.set_breaker(params["action"], params["reason"], changed_by=params["approved_by"])
        print(f"Circuit breaker: {before} -> {params['action']} (boi {params['approved_by']})")

    change_state()


circuit_breaker_control()
