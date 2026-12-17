



WITH data_quality AS (
    SELECT
        ingestion_date,
        COUNT(*) AS total_readings,
        COUNT(DISTINCT flight_id) AS active_aircraft,
        COUNT(DISTINCT DIV(UNIX_SECONDS(ingested_at), 900)) AS polls_received,
        COUNTIF(latitude IS NULL OR longitude IS NULL) AS missing_position,
        COUNTIF(on_ground AND velocity > 100) AS suspicious_readings
    FROM {{ ref('silver_telemetria') }}
    GROUP BY ingestion_date

)

SELECT
    ingestion_date,
    total_readings,
    active_aircraft,
    polls_received,
    suspicious_readings,
    (polls_received / 96 ) * 100 AS coverage_pct,
    (missing_position / total_readings) * 100 AS missing_position_pct
FROM data_quality
