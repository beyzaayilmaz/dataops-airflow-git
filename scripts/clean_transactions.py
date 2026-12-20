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