import json
from datetime import datetime

import pytest

from src.transformations.streaming import (
    EventContract,
    classify_events,
    load_event_contract,
    select_quarantined_events,
    select_valid_events,
    start_event_queries,
)

KAFKA_SCHEMA = "value binary, topic string, partition int, offset long, timestamp timestamp"
CONTRACT = EventContract(
    required=("order_id", "customer_id", "order_status", "event_timestamp", "order_value"), version=3
)
VALID = {
    "order_id": "O1",
    "customer_id": "C1",
    "order_status": "delivered",
    "event_timestamp": "2026-01-01T10:00:00.123456",
    "order_value": 70.5,
}


def without(field):
    return {key: value for key, value in VALID.items() if key != field}


def kafka_df(spark, payloads):
    """Mismas columnas que entrega el source de Kafka. Acepta dicts, texto crudo o None."""
    rows = []
    for offset, payload in enumerate(payloads):
        text = json.dumps(payload) if isinstance(payload, dict) else payload
        value = None if text is None else bytearray(text, "utf-8")
        rows.append((value, "olist_events", 0, offset, datetime(2026, 1, 1, 10, 0)))
    return spark.createDataFrame(rows, KAFKA_SCHEMA)


class FakeGlue:
    def __init__(self, error=None):
        self.calls = 0
        self.error = error

    def get_schema_version(self, **_):
        self.calls += 1
        if self.error:
            raise self.error
        return {"SchemaDefinition": json.dumps({"required": list(CONTRACT.required)}), "VersionNumber": 3}


def test_contract_is_read_from_registry():
    glue = FakeGlue()
    assert load_event_contract(client=glue) == CONTRACT
    assert glue.calls == 1


def test_registry_failure_stops_the_job():
    with pytest.raises(ConnectionError):
        load_event_contract(client=FakeGlue(error=ConnectionError("throttled")))


def test_valid_event_keeps_the_raw_schema(spark):
    result = select_valid_events(classify_events(kafka_df(spark, [VALID]), CONTRACT))
    assert result.columns == ["order_id", "customer_id", "order_status", "event_timestamp", "order_value"]
    row = result.collect()[0]
    assert (row.order_id, row.order_value) == ("O1", 70.5)
    assert row.event_timestamp == datetime(2026, 1, 1, 10, 0, 0, 123456)


@pytest.mark.parametrize("payload, reason", [
    (None, "empty_payload"),
    ("{not json", "invalid_json"),
    ("[1, 2]", "invalid_json"),
    ("", "invalid_json"),
    (without("customer_id"), "missing_fields:customer_id"),
    ("{}", "missing_fields:order_id,customer_id,order_status,event_timestamp,order_value"),
    ({**VALID, "order_id": None}, "null_or_invalid_type:order_id"),
    ({**VALID, "order_value": "abc"}, "null_or_invalid_type:order_value"),
    ({**VALID, "event_timestamp": "ayer"}, "null_or_invalid_type:event_timestamp"),
])
def test_rejected_event_has_a_reason(spark, payload, reason):
    classified = classify_events(kafka_df(spark, [payload]), CONTRACT)
    assert select_valid_events(classified).count() == 0
    assert classified.collect()[0].error_reason == reason


def test_new_optional_field_is_accepted(spark):
    classified = classify_events(kafka_df(spark, [{**VALID, "coupon": "X"}]), CONTRACT)
    assert select_valid_events(classified).count() == 1


def test_quarantine_keeps_what_is_needed_to_replay(spark):
    classified = classify_events(kafka_df(spark, [VALID, "{not json"]), CONTRACT)
    row = select_quarantined_events(classified, CONTRACT).collect()[0]
    assert (row.payload, row.topic, row.partition, row.offset) == ("{not json", "olist_events", 0, 1)
    assert row.contract_version == 3


def test_stream_writes_every_event_exactly_once(spark, tmp_path):
    """Corre las dos queries reales con un source de archivos, y las reinicia con el mismo checkpoint."""
    source, output, quarantine = (str(tmp_path / name) for name in ("source", "raw", "quarantine"))

    def run_stream():
        stream = spark.readStream.schema(KAFKA_SCHEMA).parquet(source)
        queries = start_event_queries(
            stream, CONTRACT, output, quarantine, str(tmp_path / "checkpoint"), trigger={"availableNow": True}
        )
        for query in queries:
            query.awaitTermination()

    def counts():
        return spark.read.parquet(output).count(), spark.read.parquet(quarantine).count()

    kafka_df(spark, [VALID, without("order_id"), "{not json"]).write.parquet(source)
    run_stream()
    assert counts() == (1, 2)

    run_stream()  # Reinicio sin datos nuevos: no duplica
    assert counts() == (1, 2)

    kafka_df(spark, [VALID, None]).write.mode("append").parquet(source)
    run_stream()
    assert counts() == (2, 3)
