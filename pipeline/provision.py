from pyspark.sql import Column, DataFrame
from pyspark.sql.functions import (
    col,
    current_date,
    datediff,
    floor,
    lit,
    to_date,
    when,
    xxhash64,
)
from pyspark.sql.types import StringType
from spark_util import get_logger, read_delta, write_delta

logger = get_logger("gold")


def compute_surrogate_key(key_col: Column) -> Column:
    return xxhash64(key_col)


def get_column_or_null(df: DataFrame, col_name: str):
    if col_name in df.columns:
        return col(col_name)
    return lit(None).cast(StringType())


def provision_dim_customers(customers_df: DataFrame) -> DataFrame:
    output_columns = [
        "customer_sk",
        "customer_id",
        "gender",
        "province",
        "income_band",
        "segment",
        "risk_score",
        "kyc_status",
        "age_band",
    ]

    return (
        customers_df.withColumn(
            "customer_sk", compute_surrogate_key(col("customer_id"))
        )
        .withColumn("age", floor(datediff(current_date(), col("dob")) / 365.25))
        .withColumn(
            "age_band",
            when(col("age") >= 65, "65+")
            .when(col("age") >= 56, "56-65")
            .when(col("age") >= 46, "46-55")
            .when(col("age") >= 36, "36-45")
            .when(col("age") >= 26, "26-35")
            .when(col("age") >= 18, "18-25")
            .otherwise(lit(None)),
        )
        .select(*output_columns)
    )


def provision_dim_accounts(accounts_df: DataFrame) -> DataFrame:
    output_columns = [
        "account_sk",
        "account_id",
        "customer_id",
        "account_type",
        "account_status",
        "open_date",
        "product_tier",
        "digital_channel",
        "credit_limit",
        "current_balance",
        "last_activity_date",
    ]

    return (
        accounts_df.withColumn("account_sk", compute_surrogate_key(col("account_id")))
        .withColumnRenamed("customer_ref", "customer_id")
        .select(*output_columns)
    )


def provision_fact_transactions(
    transactions_df: DataFrame, dim_accounts_df: DataFrame, dim_customers_df: DataFrame
) -> DataFrame:
    # resolve account_sk and customer_id via dim_accounts
    df = transactions_df.join(
        dim_accounts_df.select("account_id", "account_sk", "customer_id"),
        on="account_id",
        how="inner",
    )

    # resolve customer_sk via dim_customers
    df = df.join(
        dim_customers_df.select("customer_id", "customer_sk"),
        on="customer_id",
        how="inner",
    )

    # surrogate key
    df = df.withColumn("transaction_sk", compute_surrogate_key(col("transaction_id")))

    # transaction_date derived from timestamp
    df = df.withColumn("transaction_date", to_date(col("transaction_timestamp")))

    # dq_flag null for stage 1 clean data
    df = df.withColumn("dq_flag", lit(None).cast(StringType()))

    # select final 15 fields in spec order
    df = df.select(
        "transaction_sk",
        "transaction_id",
        "account_sk",
        "customer_sk",
        "transaction_date",
        "transaction_timestamp",
        "transaction_type",
        "merchant_category",
        get_column_or_null(df, "merchant_subcategory").alias("merchant_subcategory"),
        "amount",
        "currency",
        "channel",
        col("location.province").alias("province"),
        "dq_flag",
        "ingestion_timestamp",
    )

    return df


def run_provisioning(config, spark_session):
    logger.info("Starting gold provisioning")
    silver_path = config["output"]["silver_path"]
    gold_path = config["output"]["gold_path"]
    accounts_path = f"{silver_path}/accounts"
    customers_path = f"{silver_path}/customers"
    transactions_path = f"{silver_path}/transactions"

    customers_df = read_delta(customers_path, spark_session)
    customers_df = provision_dim_customers(customers_df)
    write_delta(customers_df, f"{gold_path}/dim_customers/")
    logger.info("Dim customers provisioned and written to gold")

    accounts_df = read_delta(accounts_path, spark_session)
    accounts_df = provision_dim_accounts(accounts_df)
    write_delta(accounts_df, f"{gold_path}/dim_accounts/")
    logger.info("Dim accounts provisioned and written to gold")

    transactions_df = read_delta(transactions_path, spark_session)
    transactions_df = provision_fact_transactions(
        transactions_df, accounts_df, customers_df
    )
    write_delta(transactions_df, f"{gold_path}/fact_transactions/")
    logger.info("Fact transactions provisioned and written to gold")
    logger.info("Gold provisioning completed")
