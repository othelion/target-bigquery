"""Table options and hashing for stream schemas that carry Decimal values (as tap-xero's do)."""

import copy
import json
from decimal import Decimal

from target_bigquery.core import BigQueryTable, IngestionStrategy

SCHEMA = {
    "type": "object",
    "properties": {
        "amount": {"type": ["null", "number"], "multipleOf": Decimal("0.01")},
        "rate": {"type": "number", "minimum": Decimal("0"), "maximum": Decimal("100.5")},
        "count": {"type": "integer", "maximum": Decimal("10")},
    },
}


def make_table(jsonschema):
    return BigQueryTable(
        name="invoices",
        dataset="analytics",
        project="project",
        jsonschema=jsonschema,
        ingestion_strategy=IngestionStrategy.DENORMALIZED,
    )


def test_description_writes_decimal_as_numbers():
    description = make_table(SCHEMA).default_table_options()["description"]
    schema_text = description.split("Stream Schema\n", 1)[1].split("\nBigQuery Ingestion", 1)[0]
    props = json.loads(schema_text)["properties"]
    assert props["amount"]["multipleOf"] == 0.01
    assert props["rate"] == {"type": "number", "minimum": 0, "maximum": 100.5}
    assert isinstance(props["count"]["maximum"], int)


def test_hash_accepts_decimal_and_matches_for_equal_schemas():
    assert hash(make_table(SCHEMA)) == hash(make_table(copy.deepcopy(SCHEMA)))


def test_schema_is_not_changed():
    make_table(SCHEMA).default_table_options()
    assert SCHEMA["properties"]["rate"]["maximum"] == Decimal("100.5")
