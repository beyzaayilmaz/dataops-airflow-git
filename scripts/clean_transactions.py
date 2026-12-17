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


def clean_transactions(df):
    df_transformed = (
        df.withColumn(
            "STORE_LOCATION",
            F.regexp_replace(F.col("STORE_LOCATION"), "[^a-zA-Z0-9]+$", ""),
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
        .withColumn("cleaned_at", F.current_timestamp())
    )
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
        )
        cleaned_df = clean_transactions(raw_df)
        write_to_postgres(cleaned_df)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()