# Databricks notebook source
# Pipeline : nimbus_growth_360
# Catalog / schema come from pipeline configuration keys `catalog` and `schema`.
# Raw parquet lives in /Volumes/{catalog}/{schema}/raw_data/{dataset}/
#
# Table DAG
#   silver  : note_slide_flags  silver_events  silver_conv  silver_flags  silver_experiment_outcomes
#   gold    : gold_segment_position  gold_open_sliding  gold_experiment_outcomes  gold_action_recommendations
#
# mv_segment_conv is a Databricks Metric View defined separately (not a DLT table).

import dlt
from datetime import datetime, timedelta
from pyspark.sql import functions as F
from pyspark.sql.window import Window

# ── Configuration ─────────────────────────────────────────────────────────────

catalog     = spark.conf.get("catalog", "aravinth_aug_ws_2_catalog")
schema_name = spark.conf.get("schema",  "dev_aravinth_kalaiselvan_nimbus")
VOLUME      = f"/Volumes/{catalog}/{schema_name}/raw_data"
REV         = 8.0          # per_conversion_revenue USD

_now          = datetime.now()
SNAPSHOT_DATE = (_now - timedelta(days=1)) .strftime("%Y-%m-%d")
CHANGE_ONSET  = (_now - timedelta(days=21)).strftime("%Y-%m-%d")

# ── Helpers ───────────────────────────────────────────────────────────────────

def _read_raw(dataset: str):
    """Batch-read one raw parquet dataset from the UC Volume."""
    return spark.read.parquet(f"{VOLUME}/{dataset}/")


# ─────────────────────────────────────────────────────────────────────────────
# SILVER
# ─────────────────────────────────────────────────────────────────────────────

@dlt.table(
    comment="ai_classify slide signal — one row per distinct PM note text (deduped, called once per string)",
)
def note_slide_flags():
    (
        _read_raw("conv_snapshots")
        .select("pm_note_text")
        .dropDuplicates(["pm_note_text"])
        .filter(F.col("pm_note_text").isNotNull())
        .createOrReplaceTempView("_nimbus_distinct_notes")
    )
    return spark.sql("""
        SELECT
            pm_note_text,
            CASE ai_classify(pm_note_text, ARRAY('sliding', 'at_risk', 'healthy'))
                WHEN 'sliding' THEN 1.0
                WHEN 'at_risk' THEN 0.6
                ELSE                0.1
            END AS slide_signal_score
        FROM _nimbus_distinct_notes
    """)


@dlt.table(
    comment="Per cohort × day conversion rollup from raw clickstream events",
    cluster_by=["event_date"],
)
@dlt.expect_or_drop("positive_sessions", "sessions > 0")
@dlt.expect("valid_conversion_rate",     "conversion_rate BETWEEN 0 AND 1")
def silver_events():
    events   = _read_raw("events")
    segments = _read_raw("segments")
    return (
        events
        .groupBy("segment_id", "event_date")
        .agg(
            F.count("session_id")                      .alias("sessions"),
            F.sum(F.col("converted").cast("long"))     .alias("conversions"),
            F.sum("revenue_usd")                       .alias("revenue_usd"),
        )
        .withColumn("conversion_rate", F.col("conversions") / F.col("sessions"))
        .join(
            segments.select("segment_id", "cohort", "platform", "region", "mau"),
            "segment_id", "left",
        )
    )


@dlt.table(
    comment="Daily conversion snapshots enriched with segment dims and slide-signal score",
    cluster_by=["snapshot_date"],
)
def silver_conv():
    snapshots = _read_raw("conv_snapshots")
    segments  = _read_raw("segments")
    notes     = dlt.read("note_slide_flags")
    return (
        snapshots
        .join(
            segments.select(
                "segment_id", "cohort", "platform", "region", "mau", "segment_summary",
            ),
            "segment_id", "left",
        )
        .join(notes, "pm_note_text", "left")
        .fillna({"slide_signal_score": 0.1})
    )


@dlt.table(comment="Current feature-flag state per segment × feature_area")
def silver_flags():
    return _read_raw("feature_flags")


@dlt.table(
    comment="18-month ship-outcome history — heuristic coefficient source and optional ML training table",
)
def silver_experiment_outcomes():
    outcomes = _read_raw("experiment_outcomes")
    segments = _read_raw("segments")
    return outcomes.join(
        segments.select("segment_id", "cohort", "platform"),
        "segment_id", "left",
    )


# ─────────────────────────────────────────────────────────────────────────────
# GOLD
# ─────────────────────────────────────────────────────────────────────────────

@dlt.table(
    comment=(
        "Coherence spine — one row per cohort: current conversion position, "
        "conv_band (sliding/watch/healthy), and annualised revenue at risk. "
        "Dashboard, Genie, and the app all read this table."
    ),
)
@dlt.expect("valid_conv_band",       "conv_band IN ('sliding', 'watch', 'healthy')")
@dlt.expect("non_negative_mau",      "mau >= 0")
@dlt.expect("valid_conversion_rate", "conversion_rate BETWEEN 0 AND 1")
def gold_segment_position():
    conv   = dlt.read("silver_conv")
    events = dlt.read("silver_events")

    # Window specs for picking snapshots per segment
    most_recent_w = Window.partitionBy("segment_id").orderBy(F.col("snapshot_date").desc())
    oldest_w      = Window.partitionBy("segment_id").orderBy(F.col("snapshot_date").asc())

    # Latest snapshot → current conversion_rate + dimensions
    current = (
        conv
        .withColumn("_rn", F.row_number().over(most_recent_w))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
        .select(
            "segment_id", "cohort", "platform", "region",
            "mau", "segment_summary",
            "conversion_rate",
            "slide_signal_score",
        )
    )

    # Oldest snapshot → baseline ("3 weeks ago" proxy)
    baseline = (
        conv
        .withColumn("_rn", F.row_number().over(oldest_w))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
        .select("segment_id", F.col("conversion_rate").alias("conversion_rate_3w_ago"))
    )

    # Session count since the checkout change (for the sessions column)
    sessions_agg = (
        events
        .filter(F.col("event_date") >= F.lit(CHANGE_ONSET))
        .groupBy("segment_id")
        .agg(F.sum("sessions").alias("sessions"))
    )

    return (
        current
        .join(baseline,      "segment_id", "left")
        .join(sessions_agg,  "segment_id", "left")
        .withColumn("sessions", F.coalesce(F.col("sessions"), F.lit(0)))
        # conversion_drop = baseline − current; floor at 0 (healthy cohorts may have improved)
        .withColumn(
            "conversion_drop",
            F.greatest(
                F.coalesce(F.col("conversion_rate_3w_ago"), F.col("conversion_rate"))
                    - F.col("conversion_rate"),
                F.lit(0.0),
            ),
        )
        .withColumn(
            "conv_band",
            F.when(
                (F.col("conversion_drop") >= 0.01) & (F.col("conversion_rate") < 0.032),
                F.lit("sliding"),
            )
            .when(F.col("conversion_drop") >= 0.005, F.lit("watch"))
            .otherwise(F.lit("healthy")),
        )
        # Annualised revenue at risk: mau × drop × $8/conversion × 12 months
        .withColumn(
            "conversion_at_risk_usd",
            F.when(
                F.col("conv_band").isin("sliding", "watch"),
                F.col("mau").cast("double")
                    * F.col("conversion_drop")
                    * F.lit(REV)
                    * F.lit(12.0),
            ).otherwise(F.lit(0.0)),
        )
    )


@dlt.table(
    comment=(
        "Sliding/watch cohorts enriched with matching-experiment context "
        "and a candidate neighbor flag. Scoring input for the action heuristic "
        "and the optional ML model."
    ),
)
@dlt.expect("has_segment_id", "segment_id IS NOT NULL")
def gold_open_sliding():
    sliding = (
        dlt.read("gold_segment_position")
        .filter(F.col("conv_band").isin("sliding", "watch"))
        .select(
            "segment_id", "cohort", "platform", "mau",
            "conversion_rate", "conversion_drop", "conversion_at_risk_usd",
        )
    )

    exps_raw = _read_raw("experiments")
    segs_raw = _read_raw("segments")
    flags    = dlt.read("silver_flags")

    # Best won checkout experiment per (cohort, platform) — highest observed_lift wins
    won_w = Window.partitionBy("tested_cohort", "tested_platform").orderBy(
        F.col("observed_lift").desc()
    )
    won_exps = (
        exps_raw
        .filter((F.col("won") == True) & (F.col("feature_area") == "checkout"))
        .withColumn("_rn", F.row_number().over(won_w))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
        .select(
            F.col("tested_cohort") .alias("cohort"),
            F.col("tested_platform").alias("platform"),
            F.col("experiment_id") .alias("matching_experiment_id"),
            F.col("observed_lift") .alias("matching_experiment_lift"),
        )
    )

    # Candidate neighbor flag: highest-rollout flag on the same platform
    neighbor_w = Window.partitionBy("platform").orderBy(F.col("rollout_pct").desc())
    neighbor_flags = (
        flags
        .join(segs_raw.select("segment_id", "platform"), "segment_id", "left")
        .withColumn("_rn", F.row_number().over(neighbor_w))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
        .select("platform", F.col("flag_key").alias("neighbor_flag_key"))
    )

    return (
        sliding
        .join(won_exps,       ["cohort", "platform"], "left")
        .join(neighbor_flags, "platform",             "left")
        .withColumn("has_matching_experiment", F.col("matching_experiment_id").isNotNull())
        .withColumn(
            "matching_experiment_lift",
            F.coalesce(F.col("matching_experiment_lift"), F.lit(0.0)),
        )
        .select(
            "segment_id", "cohort", "platform", "mau",
            "conversion_rate", "conversion_drop", "conversion_at_risk_usd",
            "has_matching_experiment", "matching_experiment_id",
            "matching_experiment_lift", "neighbor_flag_key",
        )
    )


@dlt.table(
    comment="Ship history one row per action — heuristic coefficient source and optional ML training table",
)
def gold_experiment_outcomes():
    return dlt.read("silver_experiment_outcomes").select(
        "outcome_id", "segment_id", "cohort", "platform",
        "action_type", "had_matching_experiment", "conversion_at_action",
        "ship_cost_usd", "conversion_lift", "users_recovered", "initiated_date",
    )


@dlt.table(
    comment=(
        "Ranked feature action per sliding cohort — heuristic net-value ranking. "
        "ship_proven_variant wins when a matching won experiment exists (the hero case); "
        "rollout_existing_flag wins on no-match cohorts; ship_alt_variant is the fallback."
    ),
)
@dlt.expect(
    "hero_is_ship_proven",
    "segment_id != 'SEG-0000214' OR recommended_action = 'ship_proven_variant'",
)
def gold_action_recommendations():
    sliding = dlt.read("gold_open_sliding")

    _rev12 = REV * 12.0   # $8 × 12 months

    return (
        sliding
        # ── Lift estimates per action ──────────────────────────────────────
        .withColumn(
            "_lift_proven",
            F.when(
                F.col("has_matching_experiment"),
                F.col("matching_experiment_lift") * F.lit(0.7),
            ).otherwise(F.lit(0.003)),
        )
        # ── Net value = lift × mau × $8 × 12 − cost ───────────────────────
        .withColumn(
            "_net_proven",
            F.col("_lift_proven") * F.col("mau") * F.lit(_rev12) - F.lit(5000.0),
        )
        .withColumn(
            "_net_flag",
            F.lit(0.006) * F.col("mau") * F.lit(_rev12) - F.lit(500.0),
        )
        .withColumn(
            "_net_alt",
            F.lit(0.004) * F.col("mau") * F.lit(_rev12) - F.lit(5000.0),
        )
        # ── Recommended action = argmax net value ─────────────────────────
        .withColumn(
            "recommended_action",
            F.when(
                (F.col("_net_proven") >= F.col("_net_flag"))
                    & (F.col("_net_proven") >= F.col("_net_alt")),
                F.lit("ship_proven_variant"),
            )
            .when(F.col("_net_flag") >= F.col("_net_alt"), F.lit("rollout_existing_flag"))
            .otherwise(F.lit("ship_alt_variant")),
        )
        .withColumn(
            "predicted_conversion_lift",
            F.when(
                F.col("recommended_action") == "ship_proven_variant",
                F.col("_lift_proven"),
            )
            .when(F.col("recommended_action") == "rollout_existing_flag", F.lit(0.006))
            .otherwise(F.lit(0.004)),
        )
        .withColumn(
            "predicted_net_value_usd",
            F.when(
                F.col("recommended_action") == "ship_proven_variant",
                F.col("_net_proven"),
            )
            .when(F.col("recommended_action") == "rollout_existing_flag", F.col("_net_flag"))
            .otherwise(F.col("_net_alt")),
        )
        # ── Full ranking (JSON) ────────────────────────────────────────────
        .withColumn(
            "action_ranking",
            F.to_json(
                F.array(
                    F.struct(
                        F.lit("ship_proven_variant")  .alias("actionType"),
                        F.col("_lift_proven")         .alias("predictedConversionLift"),
                        F.col("_net_proven")          .alias("predictedNetValueUsd"),
                        F.lit(5000.0)                 .alias("shipCostUsd"),
                    ),
                    F.struct(
                        F.lit("rollout_existing_flag").alias("actionType"),
                        F.lit(0.006)                  .alias("predictedConversionLift"),
                        F.col("_net_flag")            .alias("predictedNetValueUsd"),
                        F.lit(500.0)                  .alias("shipCostUsd"),
                    ),
                    F.struct(
                        F.lit("ship_alt_variant")     .alias("actionType"),
                        F.lit(0.004)                  .alias("predictedConversionLift"),
                        F.col("_net_alt")             .alias("predictedNetValueUsd"),
                        F.lit(5000.0)                 .alias("shipCostUsd"),
                    ),
                )
            ),
        )
        .withColumn("scored_at", F.current_timestamp())
        .select(
            "segment_id",
            "recommended_action",
            "predicted_conversion_lift",
            "predicted_net_value_usd",
            "action_ranking",
            "scored_at",
        )
    )
