"""Record serialization with the standard library's json (orjson is no longer used)."""

import datetime
import decimal
import importlib
import json
import pkgutil
import sys
import uuid
from pathlib import Path

import pytest
from google.cloud.bigquery import SchemaField

import target_bigquery
from target_bigquery.batch_job import BigQueryBatchJobSink
from target_bigquery.gcs_stage import BigQueryGcsStagingSink
from target_bigquery.serialize import dumps
from target_bigquery.storage_write import serialize_json_fields

# Each case: an input record, and what the previous serializer (orjson) wrote for it.
FIXTURE = Path(__file__).parent / "fixtures" / "serialize_previous.jsonl"
PREVIOUS = [json.loads(line) for line in FIXTURE.read_text().splitlines()]


@pytest.mark.parametrize("case", PREVIOUS, ids=[f"case{i}" for i in range(len(PREVIOUS))])
def test_same_output_as_before(case):
    record = json.loads(case["input"])
    got = dumps(record)
    if "floats" in record:
        # Float text can differ in exponent form (1.5e-07 against 1.5e-7); the value can't.
        assert json.loads(got) == json.loads(case["previous"])
    else:
        assert got == case["previous"].encode("utf-8")


def test_compact_utf8_and_newline():
    assert dumps({"a": [1, "é"], "b": None}) == '{"a":[1,"é"],"b":null}'.encode()
    assert dumps({"a": 1}, newline=True) == b'{"a":1}\n'


@pytest.mark.parametrize(
    "value",
    [
        decimal.Decimal("1.5"),
        datetime.datetime(2026, 1, 1, tzinfo=datetime.timezone.utc),
        datetime.date(2026, 1, 1),
        uuid.UUID(int=1),
        b"bytes",
        {1, 2},
        object(),
    ],
    ids=lambda v: type(v).__name__,
)
def test_refuses_types_outside_plain_json(value):
    with pytest.raises(TypeError, match=type(value).__name__):
        dumps({"v": value})


@pytest.mark.parametrize("value", [float("nan"), float("inf"), float("-inf")])
def test_refuses_non_finite_floats(value):
    with pytest.raises(ValueError):
        dumps({"v": value})


@pytest.mark.parametrize("value", [2**64, -(2**63) - 1])
def test_refuses_ints_outside_64_bits(value):
    with pytest.raises(ValueError, match="64-bit"):
        dumps({"v": [value]})


def test_writes_ints_at_the_64_bit_limits():
    assert dumps([2**64 - 1, -(2**63), True]) == b"[18446744073709551615,-9223372036854775808,true]"


@pytest.mark.parametrize("key", [1, 1.5, None, True])
def test_refuses_non_string_keys(key):
    with pytest.raises(TypeError, match="key"):
        dumps({"outer": {key: 1}})


def test_refuses_a_cycle_but_writes_a_shared_value():
    shared = {"a": 1}
    assert dumps({"x": shared, "y": [shared]}) == b'{"x":{"a":1},"y":[{"a":1}]}'
    loop = []
    loop.append(loop)
    with pytest.raises(ValueError, match="Circular"):
        dumps({"v": loop})


class _Buffer:
    def __init__(self):
        self.parts = []

    def write(self, data):
        self.parts.append(bytes(data))


@pytest.mark.parametrize("sink_cls", [BigQueryBatchJobSink, BigQueryGcsStagingSink])
def test_buffered_sinks_write_one_json_line_per_record(sink_cls):
    sink = object.__new__(sink_cls)
    sink.buffer = _Buffer()
    record = {"data": {"id": 1, "amount": decimal.Decimal("2.50"), "lines": [{"a": "x"}]}, "n": 1}
    sink_cls.process_record(sink, record, {})
    assert sink.buffer.parts == [b'{"data":{"id":1,"amount":2.5,"lines":[{"a":"x"}]},"n":1}\n']


@pytest.mark.parametrize("sink_cls", [BigQueryBatchJobSink, BigQueryGcsStagingSink])
def test_buffered_sinks_refuse_non_finite_floats(sink_cls):
    sink = object.__new__(sink_cls)
    sink.buffer = _Buffer()
    with pytest.raises(ValueError):
        sink_cls.process_record(sink, {"v": float("nan")}, {})
    assert sink.buffer.parts == []


def test_denormalized_json_columns_are_compact_strings():
    schema = [SchemaField("doc", "JSON"), SchemaField("docs", "JSON", mode="REPEATED")]
    out = serialize_json_fields(
        {"doc": {"b": [1, 2], "a": "é"}, "docs": [{"x": decimal.Decimal("3")}, None]}, schema
    )
    assert out["doc"] == '{"b":[1,2],"a":"é"}'
    assert out["docs"] == ['{"x":3}', "null"]


def test_no_module_imports_orjson():
    for mod in pkgutil.walk_packages(target_bigquery.__path__, "target_bigquery."):
        if ".tests" not in mod.name:
            importlib.import_module(mod.name)
    assert "orjson" not in sys.modules
