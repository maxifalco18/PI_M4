"""
Transformaciones de la capa Speed (streaming).

El contrato de eventos se lee una sola vez de AWS Glue Schema Registry, al arrancar el job.
Los eventos que no lo cumplen van a cuarentena con el motivo y las coordenadas de Kafka,
así se pueden revisar y reprocesar.
"""
import json
from dataclasses import dataclass
from typing import Tuple

from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, StringType, StructField, StructType, TimestampType

EVENT_SCHEMA = StructType([
    StructField("order_id", StringType(), True),
    StructField("customer_id", StringType(), True),
    StructField("order_status", StringType(), True),
    StructField("event_timestamp", TimestampType(), True),
    StructField("order_value", DoubleType(), True),
])


@dataclass(frozen=True)
class EventContract:
    """Campos obligatorios de un evento y versión del esquema de donde salieron."""
    required: Tuple[str, ...]
    version: int


def load_event_contract(client=None, registry_name="olist-registry", schema_name="olist-events",
                        region_name="us-east-1"):
    """
    Lee la última versión del esquema en Glue Schema Registry.

    No captura errores a propósito: si el registro no responde, el job tiene que fallar al arrancar
    y no descartar eventos válidos. Para tomar una versión nueva del esquema hay que reiniciarlo.
    """
    if client is None:
        import boto3  # Import local: los tests corren sin AWS ni boto3
        client = boto3.client("glue", region_name=region_name)

    response = client.get_schema_version(
        SchemaId={"RegistryName": registry_name, "SchemaName": schema_name},
        SchemaVersionNumber={"LatestVersion": True},
    )
    definition = json.loads(response["SchemaDefinition"])
    return EventContract(required=tuple(definition["required"]), version=response["VersionNumber"])


def classify_events(df_kafka, contract):
    """
    Parsea cada mensaje de Kafka y agrega `error_reason` (null si cumple el contrato).

    Usa funciones nativas de Spark: sin UDFs de Python ni llamadas a AWS por evento.
    """
    df = df_kafka \
        .withColumn("payload", F.col("value").cast("string")) \
        .withColumn("keys", F.expr("json_object_keys(payload)")) \
        .withColumn("data", F.from_json("payload", EVENT_SCHEMA))

    required = F.array(*[F.lit(name) for name in contract.required]).cast("array<string>")
    missing = F.array_except(required, F.col("keys"))

    # Campo obligatorio presente pero nulo, o con un tipo que no se puede convertir
    typed = [name for name in contract.required if name in EVENT_SCHEMA.fieldNames()]
    bad_values = F.concat_ws(",", *[F.when(F.col(f"data.{name}").isNull(), F.lit(name)) for name in typed])

    return df.withColumn(
        "error_reason",
        F.when(F.col("payload").isNull(), F.lit("empty_payload"))
        .when(F.col("keys").isNull(), F.lit("invalid_json"))
        .when(F.size(missing) > 0, F.concat(F.lit("missing_fields:"), F.concat_ws(",", missing)))
        .when(bad_values != "", F.concat(F.lit("null_or_invalid_type:"), bad_values))
    )


def select_valid_events(df_classified):
    """Eventos que cumplen el contrato, con las mismas columnas que ya consume `processed_streaming_job`."""
    return df_classified.filter(F.col("error_reason").isNull()).select("data.*")


def select_quarantined_events(df_classified, contract):
    """Eventos rechazados: mensaje original, motivo y ubicación exacta en Kafka para reprocesarlos."""
    return df_classified.filter(F.col("error_reason").isNotNull()).select(
        "payload",
        "error_reason",
        F.lit(contract.version).alias("contract_version"),
        "topic",
        "partition",
        "offset",
        F.col("timestamp").alias("kafka_timestamp"),
        F.current_timestamp().alias("quarantined_at"),
        F.current_date().alias("quarantine_date"),
    )


def start_event_queries(df_kafka, contract, output_path, quarantine_path, checkpoint_path, trigger=None):
    """
    Arranca dos queries sobre el mismo topic: válidos a `output_path` y rechazados a `quarantine_path`.

    Son dos queries (y no un foreachBatch) para mantener la garantía exactly-once del sink de archivos.
    El costo es leer el topic dos veces. Los válidos conservan el checkpoint original.
    """
    trigger = trigger or {"processingTime": "0 seconds"}
    classified = classify_events(df_kafka, contract)

    valid_query = select_valid_events(classified) \
        .withWatermark("event_timestamp", "2 hours") \
        .writeStream \
        .queryName("valid_events") \
        .outputMode("append") \
        .format("parquet") \
        .option("path", output_path) \
        .option("checkpointLocation", checkpoint_path) \
        .trigger(**trigger) \
        .start()

    quarantine_query = select_quarantined_events(classified, contract) \
        .writeStream \
        .queryName("quarantined_events") \
        .outputMode("append") \
        .format("parquet") \
        .partitionBy("quarantine_date") \
        .option("path", quarantine_path) \
        .option("checkpointLocation", checkpoint_path.rstrip("/") + "-quarantine") \
        .trigger(**trigger) \
        .start()

    return valid_query, quarantine_query


def transform_speed_layer(df):
    """
    Transformaciones específicas de la capa Speed (Processed-Streaming).
    Limpia y filtra eventos entrantes.
    """
    return df.filter("order_value > 0 AND order_status IS NOT NULL")
