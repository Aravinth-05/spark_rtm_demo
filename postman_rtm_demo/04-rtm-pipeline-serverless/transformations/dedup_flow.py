"""Postman RTM demo — serverless dedup flow (SDP on RTM).

One real-time flow: read rtm-events (SASL_SSL), parse the 9-field event JSON,
dedup on event_id, write survivors to the clean topic on the 05 broker.
The 06 writer app lands the clean topic in Lakebase.

NOTE: uses dropDuplicates(event_id) — the only dedup SDP-RTM supports without
transformWithState. State is UNBOUNDED: reset between heavy demo days with a
full-refresh update. A transformWithState TTL variant was attempted
(2026-12-17) and crash-looped on the timer API — revisit separately.
"""

from pyspark import pipelines as dp
from pyspark.sql import functions as F
from pyspark.sql import types as T
from pyspark.dbutils import DBUtils

SECRET_SCOPE = "postman_rtm_demo"
SINK_NAME = "postman_rtm_clean_sink"
FLOW_NAME = "postman_rtm_dedup_flow"

EVENT_SCHEMA = T.StructType([
    T.StructField("schema_version", T.IntegerType()),
    T.StructField("run_id",         T.StringType()),
    T.StructField("player_id",      T.StringType()),
    T.StructField("session_id",     T.StringType()),
    T.StructField("event_id",       T.StringType()),
    T.StructField("event_type",     T.StringType()),
    T.StructField("object_id",      T.StringType()),
    T.StructField("player_seq",     T.LongType()),
    T.StructField("client_ts",      T.StringType()),
])


def _secret(key):
    return DBUtils(spark).secrets.get(scope=SECRET_SCOPE, key=key)  # noqa: F821


def _kafka_options(role):
    if role == "sink":
        bootstrap = spark.conf.get("postman_rtm.sink_bootstrap")  # noqa: F821
        pw_key, ca_key = "serverless_kafka_admin_password", "serverless_broker_ca_pem"
    else:
        bootstrap = spark.conf.get("postman_rtm.kafka_bootstrap")  # noqa: F821
        pw_key, ca_key = "kafka_admin_password", "broker_ca_pem"
    return {
        "kafka.bootstrap.servers": bootstrap,
        "kafka.security.protocol": "SASL_SSL",
        "kafka.sasl.mechanism": "SCRAM-SHA-256",
        "kafka.sasl.jaas.config": (
            "kafkashaded.org.apache.kafka.common.security.scram.ScramLoginModule required "
            f'username="admin" password="{_secret(pw_key)}";'
        ),
        "kafka.ssl.truststore.type": "PEM",
        "kafka.ssl.truststore.certificates": _secret(ca_key),
        "kafka.ssl.endpoint.identification.algorithm": "https",
    }


dp.create_sink(
    name=SINK_NAME,
    format="kafka",
    options={**_kafka_options("sink"), "topic": spark.conf.get("postman_rtm.sink_topic")},  # noqa: F821
)


@dp.update_flow(
    name=FLOW_NAME,
    target=SINK_NAME,
    spark_conf={
        "pipelines.trigger": "RealTime",
        "pipelines.trigger.interval": "5 minutes",
        "spark.sql.shuffle.partitions": "6",
    },
)
def postman_rtm_dedup_flow():
    events = (
        spark.readStream.format("kafka")  # noqa: F821
        .options(**_kafka_options("source"))
        .option("subscribe", spark.conf.get("postman_rtm.source_topic"))  # noqa: F821
        .option("kafka.group.id", "postman-rtm-serverless-src")
        .option("startingOffsets", "latest")
        .option("kafka.fetch.max.wait.ms", "50")
        .load()
        .select(F.from_json(F.col("value").cast("string"), EVENT_SCHEMA).alias("d"),
                # source broker append time (ms) — lets the writer compute pure
                # RTM pipeline latency: clean-append(05) minus src_append_ms
                F.unix_millis(F.col("timestamp")).alias("src_append_ms"))
        .select("d.*", "src_append_ms")
        .withColumn("event_time", (F.col("client_ts").cast("double") / 1000).cast("timestamp"))
        .dropDuplicates(["event_id"])
    )
    return events.select(
        F.concat(F.col("run_id"), F.lit(":"), F.col("session_id")).alias("key"),
        F.to_json(F.struct(*events.columns)).alias("value"),
    )
