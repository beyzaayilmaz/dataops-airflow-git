from datetime import datetime, timedelta

from airflow import DAG
from airflow.providers.ssh.operators.ssh import SSHOperator

REPO_DIR = "/dataops/repo"
# File inside spark_client that stores the last processed commit of main.
# It lives in the .git folder because ssh_train can write there, and git ignores
# unknown files in .git (they survive "git reset --hard").
LAST_COMMIT_FILE = f"{REPO_DIR}/.git/last_processed_commit"
# If main has no new commit, the command exits with this code and the task is marked "skipped"
NO_NEW_COMMIT_EXIT_CODE = 99

default_args = {
    "owner": "dataops",
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
}

# Every change merged into main triggers the pipeline automatically within 5 minutes:
#   1. The DAG runs every 5 minutes and checks origin/main inside spark_client.
#   2. If the commit differs from the last processed one, it updates the code and runs the PySpark job.
#   3. If there is no new commit, the task is skipped and no unnecessary load is done.
with DAG(
    dag_id="clean_transactions_dataops_dag",
    default_args=default_args,
    description="Run clean_transactions.py on spark_client when a new commit is merged into main",
    start_date=datetime(2026, 12, 1),
    schedule="*/5 * * * *",
    catchup=False,
    max_active_runs=1,
    tags=["dataops", "pyspark", "ssh", "cicd"],
) as dag:
    run_clean_transactions = SSHOperator(
        task_id="run_clean_transactions_on_spark_client",
        ssh_conn_id="spark_client",
        command=(
            "set -e\n"
            f"cd {REPO_DIR}\n"
            "git fetch origin main\n"
            "NEW_COMMIT=$(git rev-parse origin/main)\n"
            f"LAST_COMMIT=$(cat {LAST_COMMIT_FILE} 2>/dev/null || echo none)\n"
            'if [ "$NEW_COMMIT" = "$LAST_COMMIT" ]; then\n'
            '  echo "No new commit on main ($NEW_COMMIT), skipping."\n'
            f"  exit {NO_NEW_COMMIT_EXIT_CODE}\n"
            "fi\n"
            'echo "New commit found: $LAST_COMMIT -> $NEW_COMMIT"\n'
            "git checkout main\n"
            "git reset --hard origin/main\n"
            "spark-submit scripts/clean_transactions.py\n"
            f'echo "$NEW_COMMIT" > {LAST_COMMIT_FILE}\n'
        ),
        skip_on_exit_code=NO_NEW_COMMIT_EXIT_CODE,
        cmd_timeout=600,
    )