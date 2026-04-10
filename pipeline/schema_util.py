import json

from pyspark.sql.types import (
    BooleanType,
    DecimalType,
    IntegerType,
    StringType,
    StructField,
    StructType,
)

SCHEMA_VERSION = "v1"
SCHEMA_BASE_PATH = f"./pipeline/schema/{SCHEMA_VERSION}"

TYPE_MAP = {
    "string": StringType(),
    "integer": IntegerType(),
    "boolean": BooleanType(),
}


def get_decimal_type(field: dict):
    return DecimalType(field.get("precision", 12), field.get("scale", 2))


def parse_field(field: dict) -> StructField:
    if field["type"] == "struct":
        dtype = StructType([parse_field(f) for f in field["fields"]])
    elif field["type"] == "decimal":
        dtype = get_decimal_type(field)
    else:
        dtype = TYPE_MAP[field["type"]]
    return StructField(field["name"], dtype, field["nullable"])


def load_schema(path: str) -> StructType:
    with open(path) as f:
        config = json.load(f)
    return StructType([parse_field(f) for f in config["fields"]])


def get_customers_schema():
    return load_schema(f"{SCHEMA_BASE_PATH}/customers.json")


def get_accounts_schema():
    return load_schema(f"{SCHEMA_BASE_PATH}/accounts.json")


def get_transactions_schema():
    return load_schema(f"{SCHEMA_BASE_PATH}/transactions.json")
