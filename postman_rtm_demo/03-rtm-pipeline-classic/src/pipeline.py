# Databricks notebook source
# Postman RTM demo — classic-compute pipeline
#
# One Real-Time Mode stream:
#
#   Kafka rtm-events
#     -> parse + event_time from client_ts
#     -> watermark(10s) + dropDuplicatesWithinWatermark(event_id)
#     -> native Lakebase sink (format "postgresql", DBR 18.3+)
#        upsert into public.events_dedup ON CONFLICT (event_id)
#
# The sink is idempotent, which covers RTM's at-least-once semantics:
# the same row may be written twice on restart; the final state is the same.

from pyspark.sql import functions as F
from pyspark.sql.types import (IntegerType, LongType, StringType, StructField,
                               StructType)

# ---- parameters ----------------------------------------------------------
def w(name, default):
    dbutils.widgets.text(name, default)
    return dbutils.widgets.get(name)

BOOTSTRAP    = w("bootstrap_servers", "ec2-44-250-168-56.us-west-2.compute.amazonaws.com:9093")
TOPIC_IN     = w("topic_in", "rtm-events")
CKPT_ROOT    = w("checkpoint_root", "/Volumes/aravinth_classic_catalog/postman_rtm/checkpoints")
TRUSTSTORE   = w("truststore", "/Volumes/aravinth_classic_catalog/postman_rtm/certs/broker-cert.pem")
SECRET_SCOPE = w("secret_scope", "postman_rtm_demo")
SECRET_KEY   = w("secret_key", "kafka_admin_password")
LB_ENDPOINT  = w("lakebase_endpoint", "postman-rtm-demo.production")
LB_TABLE     = w("lakebase_table", "public.events_dedup")

KAFKA_PW = dbutils.secrets.get(scope=SECRET_SCOPE, key=SECRET_KEY)

# Databricks shades the Kafka client — the LoginModule class needs the
# kafkashaded. prefix or the connector throws "No LoginModule found".
JAAS = ('kafkashaded.org.apache.kafka.common.security.scram.ScramLoginModule required '
        f'username="admin" password="{KAFKA_PW}";')

EVENT_SCHEMA = StructType([
    StructField("schema_version", IntegerType()),
    StructField("run_id",         StringType()),
    StructField("player_id",      StringType()),
    StructField("session_id",     StringType()),
    StructField("event_id",       StringType()),
    StructField("event_type",     StringType()),
    StructField("object_id",      StringType()),
    StructField("player_seq",     LongType()),
    StructField("client_ts",      StringType()),   # epoch millis as string
])

deduped = (spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", BOOTSTRAP)
    .option("subscribe", TOPIC_IN)
    .option("startingOffsets", "latest")
    .option("kafka.security.protocol", "SASL_SSL")
    .option("kafka.sasl.mechanism", "SCRAM-SHA-256")
    .option("kafka.sasl.jaas.config", JAAS)
    .option("kafka.ssl.truststore.location", TRUSTSTORE)
    .option("kafka.ssl.truststore.type", "PEM")
    .option("kafka.fetch.max.wait.ms", "50")   # low-latency reads (default 500 ms)
    .load()
    .select(F.from_json(F.col("value").cast("string"), EVENT_SCHEMA).alias("d"))
    .select("d.*")
    .withColumn("event_time", (F.col("client_ts").cast("double") / 1000).cast("timestamp"))
    .withWatermark("event_time", "10 seconds")
    .dropDuplicatesWithinWatermark(["event_id"])   # one shuffle stage, RTM-supported
)

# Native Lakebase sink: workspace-managed auth, upserts via the table's
# PRIMARY KEY (event_id), batchinterval kept low for demo latency.
# Checkpoint v2: v1 was corrupted by concurrent streams; do not reuse.
query = (deduped
    .writeStream
    .format("postgresql")
    .outputMode("update")                    # RTM requires update mode
    .option("endpoint", LB_ENDPOINT)         # project.branch -> primary RW endpoint
    .option("dbtable", LB_TABLE)
    .option("batchinterval", "100 milliseconds")
    .option("checkpointLocation", f"{CKPT_ROOT}/rtm_lakebase_v2")
    .trigger(realTime="1 minute")            # RTM long-batch interval
    .start()
)

print("stream started:", query.id, "| spark", spark.version, flush=True)

# keep the cell alive — stopping/cancelling the cell stops the stream
query.awaitTermination()
