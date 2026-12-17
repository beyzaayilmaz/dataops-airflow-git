import os
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import *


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


def clean_currency_col(df, col_name: str):
    if col_name not in df.columns:
        return df
    cleaned = F.regexp_replace(F.trim(F.col(col_name).cast("string")), r"[^0-9.\-]", "")
    return df.withColumn(
        col_name,
        F.when(cleaned.rlike(r"^-?\d+(\.\d+)?$"), cleaned.cast(DoubleType())).otherwise(None),
    )


def clean_transactions(df):
    # 1. Tüm string kolonlarda baştaki/sondaki boşlukları temizle ve boş/anlamsız değerleri null yap
    for field in df.schema.fields:
        if field.dataType.simpleString() == "string":
            trimmed = F.trim(F.col(field.name))
            df = df.withColumn(
                field.name,
                F.when(
                    trimmed.isNull()
                    | (trimmed == "")
                    | F.lower(trimmed).isin("null", "none", "nan", "na"),
                    None,
                ).otherwise(trimmed),
            )

    # 2. Tamamen boş satırları ve birebir mükerrerleri kaldır
    df = df.dropna(how="all").dropDuplicates()

    # 3. STORE_ID & STORE_LOCATION temizliği (sonundaki özel/fazla karakterleri ayıkla)
    if "STORE_ID" in df.columns:
        df = df.withColumn("STORE_ID", F.regexp_replace(F.col("STORE_ID"), r"[^A-Za-z0-9]", ""))

    if "STORE_LOCATION" in df.columns:
        # Örneğin "New York(" veya "New York!" gibi sonda kalan sembolleri temizle
        df = df.withColumn(
            "STORE_LOCATION",
            F.trim(F.regexp_replace(F.col("STORE_LOCATION"), r"[^A-Za-z\s\-]+$", "")),
        )

    # 4. PRODUCT_CATEGORY ve PRODUCT_ID temizliği
    if "PRODUCT_CATEGORY" in df.columns:
        df = df.withColumn(
            "PRODUCT_CATEGORY",
            F.trim(F.regexp_replace(F.col("PRODUCT_CATEGORY"), r"[^A-Za-z0-9\s&/-]", "")),
        )

    if "PRODUCT_ID" in df.columns:
        # Satırlarda sondaki harf/sembol (ör: 72619323C, 52503356^) görüldüğü için
        # sayısal ID kısmını koruyup sondaki ek karakterleri temizleyelim (gerekirse tam ID'yi ayrıca tutabilirsiniz)
        df = df.withColumn(
            "PRODUCT_ID",
            F.regexp_replace(F.col("PRODUCT_ID"), r"[^0-9]", ""),
        )

    # 5. Tutar kolonları ($ işaretini kaldırıp DoubleType'a çevir)
    for price_col in ["MRP", "CP", "DISCOUNT", "SP"]:
        df = clean_currency_col(df, price_col)

    # Temel tutar mantık kontrolleri (negatif veya boş tutarları ele)
    for required_num in ["MRP", "CP", "SP"]:
        if required_num in df.columns:
            df = df.filter(F.col(required_num).isNotNull() & (F.col(required_num) >= 0))

    if "DISCOUNT" in df.columns:
        df = df.filter(F.col("DISCOUNT").isNull() | (F.col("DISCOUNT") >= 0))

    # 6. Date kolonunu standart tarihe çevir
    if "Date" in df.columns:
        df = df.withColumn(
            "Date",
            F.coalesce(
                F.to_date(F.col("Date"), "yyyy-MM-dd"),
                F.to_date(F.col("Date"), "dd/MM/yyyy"),
                F.to_date(F.col("Date"), "MM/dd/yyyy"),
            ),
        ).filter(F.col("Date").isNotNull())

    df = df.withColumn("cleaned_at", F.current_timestamp())
    return df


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