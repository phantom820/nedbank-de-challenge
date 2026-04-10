from pyspark.sql import Column, DataFrame
from pyspark.sql.functions import (
    col,
    concat_ws,
    lower,
    split,
    to_date,
    to_timestamp,
    trim,
)
from pyspark.sql.types import DecimalType
from spark_util import get_logger, read_delta, write_delta

logger = get_logger("silver")


def clean_primary_key(key_col: Column) -> Column:
    return lower(trim(key_col))


def check_accounts_to_customers_referential_integrity(
    accounts_df: DataFrame, customers_df: DataFrame
) -> DataFrame:
    valid_customers = customers_df.select("customer_id")
    return accounts_df.join(
        valid_customers,
        accounts_df["customer_ref"] == valid_customers["customer_id"],
        "inner",
    ).drop("customer_id")


def transform_accounts(accounts_df: DataFrame) -> DataFrame:
    return (
        accounts_df.withColumn("account_id", clean_primary_key(col("account_id")))
        .dropDuplicates(["account_id"])
        .withColumn("open_date", to_date(col("open_date"), "yyyy-MM-dd"))
        .withColumn(
            "last_activity_date", to_date(col("last_activity_date"), "yyyy-MM-dd")
        )
        .withColumn("credit_limit", col("credit_limit").cast(DecimalType(18, 2)))
        .withColumn("current_balance", col("current_balance").cast(DecimalType(18, 2)))
    )


def transform_customers(customers_df: DataFrame) -> DataFrame:
    return (
        customers_df.withColumn("customer_id", clean_primary_key(col("customer_id")))
        .dropDuplicates(["customer_id"])
        .withColumn("dob", to_date(col("dob"), "yyyy-MM-dd"))
        .withColumn("product_flags", split(col("product_flags"), "\\|"))
    )


def transform_transactions(transactions_df: DataFrame) -> DataFrame:
    return (
        transactions_df.withColumn(
            "transaction_id", clean_primary_key(col("transaction_id"))
        )
        .dropDuplicates(["transaction_id"])
        .withColumn(
            "transaction_timestamp",
            to_timestamp(
                concat_ws(" ", col("transaction_date"), col("transaction_time")),
                "yyyy-MM-dd HH:mm:ss",
            ),
        )
        .withColumn("amount", col("amount").cast(DecimalType(18, 2)))
        .drop("transaction_date", "transaction_time")
    )


def run_transformation(config, spark_session):
    logger.info("Starting silver processing")
    bronze_path = config["output"]["bronze_path"]
    silver_path = config["output"]["silver_path"]
    accounts_path = f"{bronze_path}/accounts"
    customers_path = f"{bronze_path}/customers"
    transactions_path = f"{bronze_path}/transactions"

    customers_df = read_delta(customers_path, spark_session)
    customers_df = transform_customers(customers_df)
    write_delta(customers_df, f"{silver_path}/customers/")
    logger.info("Customers transformed and written to silver")

    accounts_df = read_delta(accounts_path, spark_session)
    accounts_df = transform_accounts(accounts_df)
    accounts_df = check_accounts_to_customers_referential_integrity(
        accounts_df, customers_df
    )
    write_delta(accounts_df, f"{silver_path}/accounts/")
    logger.info("Accounts transformed and written to silver")

    transactions_df = read_delta(transactions_path, spark_session)
    transactions_df = transform_transactions(transactions_df)
    write_delta(transactions_df, f"{silver_path}/transactions/")
    logger.info("Transactions transformed and written to silver")
    logger.info("Silver processing completed")
