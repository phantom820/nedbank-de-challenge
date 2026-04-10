import logging
import sys

from pyspark.sql import DataFrame, SparkSession


def get_spark_session(app_name: str = "App", master: str = "local[2]") -> SparkSession:
    return (
        SparkSession.builder
        .appName(app_name)
        .master(master)
        .config("spark.driver.host", "localhost")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
        .config("spark.hadoop.fs.defaultFS", "file:///")
        .config("spark.sql.parquet.compression.codec", "none")
        .getOrCreate()
    )

def get_logger(name: str) -> logging.Logger:
    logger = logging.getLogger(name)
    
    if not logger.handlers:
        handler = logging.StreamHandler(sys.stdout)
        handler.setFormatter(logging.Formatter(
            "%(asctime)s | %(levelname)-8s | %(name)s | %(message)s",
            datefmt="%Y-%m-%d %H:%M:%S"
        ))
        logger.addHandler(handler)
        logger.setLevel(logging.INFO)
    
    return logger
    
def write_delta(df: DataFrame, path: str, mode: str = "overwrite") -> None:
    (
        df.write
        .format("delta")
        .mode(mode)
        .save(path)
    )
    
def read_delta(path: str, spark_session: SparkSession) -> DataFrame:
    return spark_session.read.format("delta").load(path)
