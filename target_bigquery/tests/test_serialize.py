"""Tests for record serialization with the standard library's json (orjson is no longer used)."""
import datetime
import decimal
import json
import sys
from pathlib import Path

import pytest

from target_bigquery.batch_job import BigQueryBatchJobSink
from target_bigquery.gcs_stage import BigQueryGcsStagingSink
from target_bigquery.serialize import dumps
from target_bigquery.storage_write import (
    BigQueryStorageWriteDenormalizedSink,
    BigQueryStorageWriteSink,
)
from target_bigquery.streaming_insert import BigQueryStreamingInsertSink
from target_bigquery.target import TargetBigQuery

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
    assert dumps({"a": [1, "é"], "b": None}) == '{"a":[1,"é"],"b":null}'.encode("utf-8")
    assert dumps({"a": 1}, newline=True) == b'{"a":1}\n'


@pytest.mark.parametrize(
    "value",
    [
        decimal.Decimal("1.5"),
        datetime.datetime(2026, 1, 1, tzinfo=datetime.timezone.utc),
        datetime.date(2026, 1, 1),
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


class _Buffer:
    def __init__(self):
        self.parts = []

    def write(self, data):
        self.parts.append(bytes(data))


@pytest.mark.parametrize("sink_cls", [BigQueryBatchJobSink, BigQueryGcsStagingSink])
def test_buffered_sinks_write_one_json_line_per_record(sink_cls):
    sink = object.__new__(sink_cls)
    sink.buffer = _Buffer()
    record = {"data": {"id": 1, "lines": [{"a": "x"}]}, "_sdc_sequence": 1}
    sink_cls.process_record(sink, record, {})
    assert sink.buffer.parts == [b'{"data":{"id":1,"lines":[{"a":"x"}]},"_sdc_sequence":1}\n']


@pytest.mark.parametrize("sink_cls", [BigQueryStorageWriteSink, BigQueryStreamingInsertSink])
def test_json_column_sinks_serialize_the_data_column(sink_cls):
    sink = object.__new__(sink_cls)
    out = sink_cls.preprocess_record(
        sink, {"id": 1, "nested": {"a": [1, 2]}, "_sdc_sequence": 7}, {}
    )
    assert out["data"] == '{"id":1,"nested":{"a":[1,2]}}'
    assert out["_sdc_sequence"] == 7


def test_denormalized_storage_write_dispatch():
    # storage_write_api with denormalized as the string "true" (as set from an env var)
    # selects the denormalized sink. Its preprocess_record comes from Denormalized and
    # never builds a JSON string.
    target = TargetBigQuery(
        config={
            "project": "p",
            "dataset": "d",
            "method": "storage_write_api",
            "denormalized": "true",
        },
        validate_config=False,
    )
    sink_cls = target.get_sink_class("any")
    assert sink_cls is BigQueryStorageWriteDenormalizedSink
    owner = next(c for c in sink_cls.__mro__ if "preprocess_record" in c.__dict__)
    assert owner.__name__ == "Denormalized"


def test_orjson_not_imported():
    assert "orjson" not in sys.modules
