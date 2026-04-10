"""
Pipeline entry point.

Orchestrates the three medallion architecture stages in order:
  1. Ingest  — reads raw source files into Bronze layer Delta tables
  2. Transform — cleans and conforms Bronze into Silver layer Delta tables
  3. Provision — joins and aggregates Silver into Gold layer Delta tables

The scoring system invokes this file directly:
  docker run ... python pipeline/run_all.py

Do not add interactive prompts, argument parsing that blocks execution,
or any code that reads from stdin. The container has no TTY attached.
"""

# from pipeline.ingest import run_ingestion
# from pipeline.transform import run_transformation
# from pipeline.provision import run_provisioning

from config_util import load_pipeline_config
from ingest import run_ingestion
from provision import run_provisioning
from spark_util import get_spark_session
from transform import run_transformation

if __name__ == "__main__":
    config = load_pipeline_config()
    spark_session = get_spark_session()
    run_ingestion(config, spark_session)
    run_transformation(config, spark_session)
    run_provisioning(config, spark_session)
