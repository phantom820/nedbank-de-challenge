from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import col, current_timestamp
from schema_util import (
    get_accounts_schema,
    get_customers_schema,
    get_transactions_schema,
)
from spark_util import get_logger, write_delta

logger = get_logger("bronze")


def add_ingestion_timestamp(df: DataFrame) -> DataFrame:
    return df.withColumn("ingestion_timestamp", current_timestamp())


def run_ingestion(config, spark_session: SparkSession):
    logger.info("Starting ingestion")
    accounts_data_input_path = config["input"]["accounts_path"]
    customers_data_input_path = config["input"]["customers_path"]
    transactions_data_input_path = config["input"]["transactions_path"]
    bronze_path = config["output"]["bronze_path"]

    accounts_df = spark_session.read.csv(
        accounts_data_input_path, header=True, schema=get_accounts_schema()
    )
    accounts_df = add_ingestion_timestamp(accounts_df)
    write_delta(accounts_df, f"{bronze_path}/accounts/")
    logger.info("Accounts written to bronze")

    transactions_df = spark_session.read.json(
        transactions_data_input_path, schema=get_transactions_schema()
    )
    transactions_df = add_ingestion_timestamp(transactions_df)
    write_delta(transactions_df, f"{bronze_path}/transactions/")
    logger.info("Transactions written to bronze")

    customers_df = spark_session.read.csv(
        customers_data_input_path, header=True, schema=get_customers_schema()
    )
    customers_df = add_ingestion_timestamp(customers_df)
    write_delta(customers_df, f"{bronze_path}/customers/")
    logger.info("Customers written to bronze")
    logger.info("Ingestion completed")
