from datetime import datetime, timedelta
from airflow import DAG
from airflow.providers.ssh.operators.ssh import SSHOperator

REPO_DIR = "/dataops/repo"

default_args = {
    "owner": "dataops",
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
}

with DAG(
    dag_id="clean_transactions_dataops_dag",
    default_args=default_args,
    description="Pull latest main branch and run clean_transactions.py on spark_client",
    start_date=datetime(2026, 12, 1),
    schedule=None,
    catchup=False,
    tags=["dataops", "pyspark", "ssh"],
) as dag:
    run_clean_transactions = SSHOperator(
        task_id="run_clean_transactions_on_spark_client",
        ssh_conn_id="spark_client",
        command=(
            f"set -e && "
            f"cd {REPO_DIR} && "
            f"git fetch origin main && "
            f"git checkout main && "
            f"git reset --hard origin/main && "
            f"spark-submit scripts/clean_transactions.py"
        ),
        cmd_timeout=600,
    )