-- One row per day: can the data from this day be trusted?
-- polls_received counts the 15-minute blocks (900 seconds) that received data.
-- A full day has 96 blocks (24 h x 4), so coverage_pct shows how much of the
-- day was captured. Days with low coverage should not be compared with full days.
-- missing_position_pct: share of readings without latitude or longitude.
-- suspicious_readings: aircraft reported on the ground at more than 100 m/s.
-- suspicious_pct: the same as a share of all readings, so days can be compared.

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
    ROUND((polls_received / 96) * 100, 2) AS coverage_pct,
    ROUND((missing_position / total_readings) * 100, 2) AS missing_position_pct,
    suspicious_readings,
    ROUND((suspicious_readings / total_readings) * 100, 3) AS suspicious_pct
FROM data_quality