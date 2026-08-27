-- Query against the synced Unity Catalog table (gold_segment_position → app.segment_position)
SELECT segment_id, cohort, platform, conv_band,
       ROUND(conversion_rate::numeric, 4)    AS conversion_rate,
       ROUND(conversion_drop::numeric, 4)    AS conversion_drop,
       mau,
       ROUND(conversion_at_risk_usd::numeric,2) AS conversion_at_risk_usd
FROM app.segment_position
WHERE conv_band = 'sliding'
ORDER BY conversion_at_risk_usd DESC
LIMIT 10;
