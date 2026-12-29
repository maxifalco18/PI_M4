import sys
import os

# Ensure the root directory is in the path
current_dir = os.path.dirname(os.path.abspath(__file__))
parent_dir = os.path.dirname(current_dir)
if parent_dir not in sys.path:
    sys.path.insert(0, parent_dir)

from pyspark.sql import SparkSession
from src.transformations.streaming import load_event_contract, start_event_queries

TOPIC = "olist_events"

if len(sys.argv) < 5:
    print("Usage: kafka_to_raw_streaming.py <bootstrap_servers> <s3_output_path> <checkpoint_path> <s3_quarantine_path>")
    sys.exit(1)

kafka_bootstrap_servers, s3_output_path, checkpoint_path, s3_quarantine_path = sys.argv[1:5]

# 1. Contrato de eventos: se lee una vez. Si el registro no responde, el job no arranca.
contract = load_event_contract()
print(f"Contrato olist-events v{contract.version}, campos obligatorios: {', '.join(contract.required)}")

spark = SparkSession.builder \
    .appName("OlistKafkaIngestionRaw") \
    .getOrCreate()

# 2. Lectura nativa desde Kafka
df_kafka = spark \
    .readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", kafka_bootstrap_servers) \
    .option("subscribe", TOPIC) \
    .option("startingOffsets", "latest") \
    .option("failOnDataLoss", "false") \
    .load()

# 3. Eventos válidos a raw-streaming y rechazados a cuarentena, ambos en Parquet
start_event_queries(df_kafka, contract, s3_output_path, s3_quarantine_path, checkpoint_path)

# Si cae cualquiera de las dos queries, termina el job completo para no seguir a medias
spark.streams.awaitAnyTermination()
