# Git-Driven DataOps Pipeline: Airflow 3 + PySpark + PostgreSQL

> Week 14 project of the Data Engineering Bootcamp (Veri Bilimi Okulu).

This project builds a DataOps pipeline that cleans a dirty dataset stored in object storage (RustFS) with PySpark, loads it into PostgreSQL, and runs automatically whenever a change is merged into the `main` branch on GitHub.

## Architecture

```
[dev branch] --(Pull Request & Merge)--> [main branch (GitHub)]
                                               │
              ┌────────────────────────────────┴────────────────────────────────┐
              ▼ GitDagBundle (every 30 s)                                       ▼ SSHOperator: git fetch/reset + spark-submit
[Airflow: dag-processor / scheduler] ───────SSH───────▶ [spark_client: PySpark]
                                                              │
                                     ┌────────────────────────┴────────────────────────┐
                                     ▼ Read                                            ▼ Full load
                       [RustFS: dataops-bronze/raw/]          [PostgreSQL: traindb.public.clean_data_transactions]
```

| Component | Role |
|---|---|
| GitHub (`dev` → PR → `main`) | Single source of truth for the code and the DAG |
| Airflow GitDagBundle | Reads the DAG files from the `dags/` folder of the `main` branch |
| Airflow DAG + SSHOperator | Pulls the latest code inside `spark_client` and runs the PySpark job |
| spark_client | Execution environment of the PySpark application |
| RustFS | S3-compatible object storage holding the raw data |
| PostgreSQL | `traindb` database where the clean data is written |

Repository structure:

```
dataops-airflow-git/
├── dags/
│   └── clean_transactions_dag.py
└── scripts/
    └── clean_transactions.py
```

### Dataset Upload:

`dirty_store_transactions.csv` was uploaded to the RustFS `dataops-bronze` bucket as the object `raw/dirty_store_transactions.csv`.

![rustfs](images/rustfs.png)

### Create a GitHub Repository:

The `dataops-airflow-git` repository was created for the project. All development was done on the `dev` branch.

![create_github_repo](images/create_github_repo.png)

### Data Cleaning:

The raw data has 37,853 rows and 9 columns: `STORE_ID, STORE_LOCATION, PRODUCT_CATEGORY, PRODUCT_ID, MRP, CP, DISCOUNT, SP, Date`.

Data quality issues found:

| Issue | Example | Column |
|---|---|---|
| Trailing special characters | `New York(`, `New York+`, `New York!` | `STORE_LOCATION` |
| Letters/symbols at the end of a numeric ID | `72619323C`, `52503356^` | `PRODUCT_ID` |
| Amounts stored as text with a `$` sign | `$31`, `$20.77` | `MRP, CP, DISCOUNT, SP` |
| Date stored as text | `2019-11-26` | `Date` |
| Duplicate records | 31,912 of the 37,853 rows are duplicates | All columns |

Cleaning steps:

1. **Empty/meaningless values:** Leading and trailing whitespace is trimmed in string columns; `""`, `null`, `none`, `nan` and `na` are converted to real `null` values.
2. **Fully empty rows** are dropped.
3. **Format and type conversion:** Trailing symbols in the location and letters in the ID are removed, the `$` sign is stripped from amounts before casting them to numbers, and the date is cast to the `date` type.
4. **Missing value handling:** A row is dropped if any critical field (`STORE_ID, PRODUCT_ID, Date, MRP, CP, SP`) is missing; missing `STORE_LOCATION` and `PRODUCT_CATEGORY` values are filled with `"Unknown"`, and missing `DISCOUNT` values with `0.0`.
5. **Duplicate records** are removed. This step runs after cleaning, because rows such as `New York(` and `New York+` only turn out to be the same record once they have been cleaned.
6. A **`cleaned_at`** timestamp is added.

Row counts per step (also written to the task log):

| Step | Rows |
|---|---|
| Raw data | 37,853 |
| After dropping fully empty rows | 37,853 |
| After dropping rows with missing critical fields | 37,853 |
| After removing duplicates | **5,941** |

The dataset has no missing values, so steps 2 and 4 did not drop any rows; they are kept in the code to handle missing values in future files.

`scripts/clean_transactions.py`:

```python
import os
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import FloatType, IntegerType


def build_spark_session() -> SparkSession:
    rustfs_endpoint = os.getenv("RUSTFS_ENDPOINT", "http://rustfs:9000")
    rustfs_access_key = os.getenv("RUSTFS_ACCESS_KEY", "dataops")
    rustfs_secret_key = os.getenv("RUSTFS_SECRET_KEY", "Ankara06")

    return (
        SparkSession.builder.appName("DataOpsCleanTransactions")
        .config("spark.hadoop.fs.s3a.endpoint", rustfs_endpoint)
        .config("spark.hadoop.fs.s3a.access.key", rustfs_access_key)
        .config("spark.hadoop.fs.s3a.secret.key", rustfs_secret_key)
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config(
            "spark.hadoop.fs.s3a.aws.credentials.provider",
            "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider",
        )
        .getOrCreate()
    )


def log_step(name: str, df) -> None:
    """Writes the row count after each step to the Airflow task log."""
    print(f"[clean_transactions] {name}: {df.count()} rows")


def normalize_empty_strings(df):
    null_tokens = ["", "null", "none", "nan", "na"]
    for field in df.schema.fields:
        if field.dataType.simpleString() == "string":
            trimmed = F.trim(F.col(field.name))
            df = df.withColumn(
                field.name,
                F.when(
                    trimmed.isNull() | F.lower(trimmed).isin(null_tokens),
                    None,
                ).otherwise(trimmed),
            )
    return df


def clean_transactions(df):
    # 1. Trim whitespace and convert empty/meaningless strings to null
    df = normalize_empty_strings(df)

    # 2. Drop rows where every column is null
    df = df.dropna(how="all")
    log_step("After dropping fully empty rows", df)

    # 3. Column-level cleaning and type casting
    df_transformed = (
        df.withColumn(
            "STORE_LOCATION",
            F.regexp_replace(F.col("STORE_LOCATION"), "[^a-zA-Z0-9 ]+$", ""),
        )
        .withColumn(
            "PRODUCT_ID",
            F.regexp_replace(F.col("PRODUCT_ID"), "[^0-9]", "").cast(IntegerType()),
        )
        .withColumn(
            "MRP",
            F.regexp_replace(F.col("MRP"), "[\\$]", "").cast(FloatType()),
        )
        .withColumn(
            "CP",
            F.regexp_replace(F.col("CP"), "[\\$]", "").cast(FloatType()),
        )
        .withColumn(
            "DISCOUNT",
            F.regexp_replace(F.col("DISCOUNT"), "[\\$]", "").cast(FloatType()),
        )
        .withColumn(
            "SP",
            F.regexp_replace(F.col("SP"), "[\\$]", "").cast(FloatType()),
        )
        .withColumn(
            "Date",
            F.to_date(F.col("Date"), "yyyy-MM-dd"),
        )
    )

    # 4. Missing value handling: drop rows missing a critical field, fill the others with defaults
    critical_cols = [c for c in ["STORE_ID", "PRODUCT_ID", "Date", "MRP", "CP", "SP"] if c in df_transformed.columns]
    df_transformed = df_transformed.dropna(subset=critical_cols)
    log_step("After dropping rows with missing critical fields", df_transformed)

    fill_defaults = {}
    if "STORE_LOCATION" in df_transformed.columns:
        fill_defaults["STORE_LOCATION"] = "Unknown"
    if "PRODUCT_CATEGORY" in df_transformed.columns:
        fill_defaults["PRODUCT_CATEGORY"] = "Unknown"
    if "DISCOUNT" in df_transformed.columns:
        fill_defaults["DISCOUNT"] = 0.0

    if fill_defaults:
        df_transformed = df_transformed.fillna(fill_defaults)

    # 5. Remove duplicate records.
    #    This runs AFTER cleaning: rows such as "New York(" and "New York+"
    #    only turn out to be the same record once they have been cleaned.
    df_transformed = df_transformed.dropDuplicates()
    log_step("After removing duplicates", df_transformed)

    # 6. Load timestamp
    df_transformed = df_transformed.withColumn("cleaned_at", F.current_timestamp())
    return df_transformed


def write_to_postgres(df) -> None:
    pg_url = os.getenv("PG_JDBC_URL", "jdbc:postgresql://postgres:5432/traindb")
    pg_table = os.getenv("PG_TARGET_TABLE", "public.clean_data_transactions")
    pg_user = os.getenv("PG_USER", "airflow")
    pg_password = os.getenv("PG_PASSWORD", "airflow")

    (
        df.write.format("jdbc")
        .option("url", pg_url)
        .option("dbtable", pg_table)
        .option("user", pg_user)
        .option("password", pg_password)
        .option("driver", "org.postgresql.Driver")
        .mode("overwrite")
        .save()
    )


def main() -> None:
    input_path = os.getenv(
        "BRONZE_INPUT_PATH",
        "s3a://dataops-bronze/raw/dirty_store_transactions.csv",
    )
    spark = build_spark_session()
    try:
        raw_df = (
            spark.read.option("header", "true")
            .option("inferSchema", "false")
            .csv(input_path)
        ).cache()
        log_step("Ham veri", raw_df)

        cleaned_df = clean_transactions(raw_df)
        write_to_postgres(cleaned_df)
        print("[clean_transactions] Full load to PostgreSQL completed.")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
```

### Code Execution Environment

The PySpark application does not run in the Airflow containers but in the `spark_client` container. Airflow connects to `spark_client` as the `ssh_train` user with `SSHOperator` and runs `spark-submit` there.

### Airflow - DAG

`dags/clean_transactions_dag.py`:

```python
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
```

### Airflow - Connection

The `spark_client` connection is of type SSH (Host: `spark_client`, user: `ssh_train`, Extra: `{"no_host_key_check": true}`). For GitDagBundle, a `github_conn` (GIT) connection was defined with the repository URL, the GitHub username and a GitHub Personal Access Token.

![airlow_conn](images/airlow_conn.png)

### Branch Management:

Changes were pushed to the `dev` branch, and a `dev` → `main` Pull Request was opened on GitHub, reviewed and merged.

![git](images/git.png)

![github](images/github.png)

![github2](images/github2.png)

![github3](images/github3.png)

### Trigger Airflow Workflows:

Every change merged into the `main` branch triggers the pipeline automatically:

1. The DAG runs every 5 minutes and fetches the latest commit of `main` inside `spark_client` with `git fetch origin main`.
2. This commit is compared with the last processed commit (stored in `/dataops/repo/.git/last_processed_commit`).
3. **If there is a new commit**, the code is updated with `git reset --hard origin/main`, the PySpark job runs, and the processed commit is saved.
4. **If there is no new commit**, the command exits with code `99`; thanks to `skip_on_exit_code=99`, the task is marked **skipped** instead of failed, and no unnecessary load is done.

As a result, the pipeline does not need to be triggered manually after a merge; the change goes live within 5 minutes.

### Automation of Code Deployment:

The code and DAG files are never copied into the containers manually:

- **DAG files:** Airflow GitDagBundle checks the `dags/` folder of the `main` branch every 30 seconds and loads it automatically.
- **PySpark application:** Every time the DAG runs, the repository inside `spark_client` is synced to the `main` branch, and then `scripts/clean_transactions.py` is executed.

![airflow_dag_trigger](images/airflow_dag_trigger.png)

### Continuous Integration and Deployment:

- **CI:** Git and GitDagBundle. Development happens on the `dev` branch and reaches `main` through a PR; Airflow reads DAGs only from the `main` branch.
- **CD:** Airflow. A new commit on `main` is detected by the scheduled DAG, and the workflow runs with the new code.

### Data Sink

The clean data is written to the `clean_data_transactions` table in the `public` schema of the `traindb` database in PostgreSQL. Since the data is small, each run performs a **full load** (`mode("overwrite")`): the table is recreated with the latest clean data every time.

### DB Control

```sql
\c traindb
SELECT COUNT(*), MAX(cleaned_at) FROM public.clean_data_transactions;   -- 5941
SELECT "STORE_LOCATION", COUNT(*) FROM public.clean_data_transactions GROUP BY 1 ORDER BY 1;
SELECT * FROM public.clean_data_transactions LIMIT 5;
```

| STORE_LOCATION | Rows |
|---|---|
| Denver | 1,091 |
| Houston | 1,055 |
| Miami | 1,209 |
| New York | 1,152 |
| Washington | 1,434 |
| **Total** | **5,941** |

![postgres](images/postgres.png)
