-- Core business question: sliding segments with proven fix + revenue at risk
SELECT
  sp.segment_id,
  sp.cohort,
  sp.platform,
  ROUND(sp.conversion_rate::numeric, 4)        AS conversion_rate,
  ROUND(sp.conversion_drop::numeric, 4)        AS conversion_drop,
  sp.mau,
  ROUND(sp.conversion_at_risk_usd::numeric, 2) AS conversion_at_risk_usd,
  os.has_matching_experiment,
  os.matching_experiment_id,
  ar.recommended_action,
  ROUND(ar.predicted_conversion_lift::numeric, 4) AS predicted_lift
FROM app.segment_position sp
JOIN app.open_sliding      os ON os.segment_id = sp.segment_id
JOIN app.action_recommendations ar ON ar.segment_id = sp.segment_id
WHERE sp.conv_band = 'sliding'
  AND os.has_matching_experiment = TRUE
ORDER BY sp.conversion_at_risk_usd DESC
LIMIT 10;
