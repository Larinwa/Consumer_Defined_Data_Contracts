
import duckdb

con = duckdb.connect()


# ============================================================
# 1. REGISTER RAW SOURCE DATASETS
# ============================================================

con.sql("""
    CREATE VIEW hvfhv_raw AS
    SELECT *
    FROM read_parquet('fhvhv_tripdata_2024-01.parquet')
""")

con.sql("""
    CREATE VIEW yellow_raw AS
    SELECT *
    FROM read_parquet('yellow_tripdata_2024-01.parquet')
""")


# ============================================================
# 2. REGISTER EXPERIMENTAL ELIGIBLE RECORDS
# ============================================================

# Apply the mandatory record eligibility predicates
# defined in the existing source contracts.
#
# These views are for profiling only.
# They do not override the original source verdicts.

con.sql("""
    CREATE VIEW hvfhv_eligible AS
    SELECT *
    FROM hvfhv_raw

    WHERE pickup_datetime IS NOT NULL
      AND dropoff_datetime IS NOT NULL
      AND dropoff_datetime > pickup_datetime

      AND trip_miles IS NOT NULL
      AND isfinite(trip_miles)
      AND trip_miles > 0
""")

con.sql("""
    CREATE VIEW yellow_eligible AS
    SELECT *
    FROM yellow_raw

    WHERE tpep_pickup_datetime IS NOT NULL
      AND tpep_dropoff_datetime IS NOT NULL
      AND tpep_dropoff_datetime > tpep_pickup_datetime

      AND trip_distance IS NOT NULL
      AND isfinite(trip_distance)
      AND trip_distance > 0
""")


# ============================================================
# 3. RECORD ELIGIBILITY AND RECONCILIATION
# ============================================================

print("\n1. RECORD ELIGIBILITY AND RECONCILIATION\n")

con.sql("""
    WITH counts AS (

        SELECT
            'hvfhv' AS source,
            (SELECT COUNT(*) FROM hvfhv_raw)
                AS raw_records,
            (SELECT COUNT(*) FROM hvfhv_eligible)
                AS eligible_records

        UNION ALL

        SELECT
            'yellow_taxi' AS source,
            (SELECT COUNT(*) FROM yellow_raw),
            (SELECT COUNT(*) FROM yellow_eligible)
    )

    SELECT
        source,
        raw_records,
        eligible_records,

        raw_records - eligible_records
            AS excluded_records,

        100.0 * eligible_records / raw_records
            AS eligible_pct

    FROM counts
""").show(max_width=200)


# ============================================================
# 4. CREATE TEMPORARY CANONICAL MEASUREMENTS
# ============================================================

con.sql("""
    CREATE VIEW canonical_measurements AS

    SELECT
        'hvfhv' AS source,

        CAST(trip_miles AS DOUBLE)
            AS trip_distance_miles,

        EPOCH(dropoff_datetime - pickup_datetime)
            / 60.0 AS trip_duration_minutes

    FROM hvfhv_eligible

    UNION ALL

    SELECT
        'yellow_taxi' AS source,

        CAST(trip_distance AS DOUBLE)
            AS trip_distance_miles,

        EPOCH(
            tpep_dropoff_datetime -
            tpep_pickup_datetime
        ) / 60.0 AS trip_duration_minutes

    FROM yellow_eligible
""")


# ============================================================
# 5. DERIVE AVERAGE TRIP SPEED
# ============================================================

con.sql("""
    CREATE VIEW trip_measurements AS

    SELECT
        *,

        60.0 * trip_distance_miles
            / trip_duration_minutes AS speed_mph

    FROM canonical_measurements
""")


# ============================================================
# 6. DISTANCE DISTRIBUTION
# ============================================================

print("\n2. DISTANCE DISTRIBUTION (MILES)\n")

con.sql("""
    SELECT
        source,
        COUNT(*) AS records,
        MIN(trip_distance_miles) AS minimum,
        MEDIAN(trip_distance_miles) AS median,
        AVG(trip_distance_miles) AS mean,

        QUANTILE_CONT(trip_distance_miles, 0.95)
            AS p95,

        QUANTILE_CONT(trip_distance_miles, 0.99)
            AS p99,

        MAX(trip_distance_miles) AS maximum

    FROM trip_measurements

    GROUP BY source
    ORDER BY source
""").show(max_width=200)


# ============================================================
# 7. DURATION DISTRIBUTION
# ============================================================

print("\n3. DURATION DISTRIBUTION (MINUTES)\n")

con.sql("""
    SELECT
        source,
        MIN(trip_duration_minutes) AS minimum,
        MEDIAN(trip_duration_minutes) AS median,
        AVG(trip_duration_minutes) AS mean,

        QUANTILE_CONT(trip_duration_minutes, 0.95)
            AS p95,

        QUANTILE_CONT(trip_duration_minutes, 0.99)
            AS p99,

        MAX(trip_duration_minutes) AS maximum,

        COUNT(*) FILTER (
            WHERE trip_duration_minutes >= 300
        ) AS durations_at_least_300_min

    FROM trip_measurements

    GROUP BY source
    ORDER BY source
""").show(max_width=200)


# ============================================================
# 8. SPEED DISTRIBUTION
# ============================================================

print("\n4. SPEED DISTRIBUTION (MPH)\n")

con.sql("""
    SELECT
        source,

        COUNT(*) FILTER (
            WHERE isfinite(speed_mph)
        ) AS finite_speed_records,

        COUNT(*) FILTER (
            WHERE NOT isfinite(speed_mph)
               OR speed_mph IS NULL
        ) AS invalid_speed_records,

        MIN(speed_mph) FILTER (
            WHERE isfinite(speed_mph)
        ) AS minimum,

        MEDIAN(speed_mph) FILTER (
            WHERE isfinite(speed_mph)
        ) AS median,

        AVG(speed_mph) FILTER (
            WHERE isfinite(speed_mph)
        ) AS mean,

        QUANTILE_CONT(speed_mph, 0.95) FILTER (
            WHERE isfinite(speed_mph)
        ) AS p95,

        QUANTILE_CONT(speed_mph, 0.98) FILTER (
            WHERE isfinite(speed_mph)
        ) AS p98,

        QUANTILE_CONT(speed_mph, 0.99) FILTER (
            WHERE isfinite(speed_mph)
        ) AS p99,

        QUANTILE_CONT(speed_mph, 0.999) FILTER (
            WHERE isfinite(speed_mph)
        ) AS p999,

        MAX(speed_mph) FILTER (
            WHERE isfinite(speed_mph)
        ) AS maximum

    FROM trip_measurements

    GROUP BY source
    ORDER BY source
""").show(max_width=300)


# ============================================================
# 9. SPEED THRESHOLD SENSITIVITY
# ============================================================

print("\n5. SPEED THRESHOLD SENSITIVITY\n")

speed_limits = [30, 45, 55, 65, 80]

expressions = ",\n".join(
    f"""
    100.0 * COUNT(*) FILTER (
        WHERE isfinite(speed_mph)
          AND speed_mph > 0
          AND speed_mph <= {limit}
    ) / COUNT(*) AS within_{limit}_mph_pct
    """
    for limit in speed_limits
)

con.sql(f"""
    SELECT
        source,
        COUNT(*) AS eligible_records,
        {expressions}

    FROM trip_measurements

    GROUP BY source
    ORDER BY source
""").show(max_width=300)


# ============================================================
# 10. CROSS-SOURCE MEDIAN COMPARISON
# ============================================================

print("\n6. CROSS-SOURCE MEDIAN COMPARISON\n")

con.sql("""
    WITH profiles AS (

        SELECT
            source,

            MEDIAN(trip_distance_miles)
                AS median_distance,

            MEDIAN(trip_duration_minutes)
                AS median_duration,

            MEDIAN(speed_mph) FILTER (
                WHERE isfinite(speed_mph)
            ) AS median_speed

        FROM trip_measurements
        GROUP BY source
    )

    SELECT
        h.median_distance AS hvfhv_distance,
        y.median_distance AS yellow_distance,

        h.median_distance /
            NULLIF(y.median_distance, 0)
            AS distance_ratio,

        h.median_duration AS hvfhv_duration,
        y.median_duration AS yellow_duration,

        h.median_duration /
            NULLIF(y.median_duration, 0)
            AS duration_ratio,

        h.median_speed AS hvfhv_speed,
        y.median_speed AS yellow_speed,

        h.median_speed /
            NULLIF(y.median_speed, 0)
            AS speed_ratio

    FROM profiles h
    CROSS JOIN profiles y

    WHERE h.source = 'hvfhv'
      AND y.source = 'yellow_taxi'
""").show(max_width=300)


# ============================================================
# 11. EXTREME SPEED OBSERVATIONS
# ============================================================

print("\n7. EXTREME SPEED OBSERVATIONS\n")

con.sql("""
    SELECT
        source,

        COUNT(*) FILTER (
            WHERE speed_mph > 45
        ) AS above_45_mph,

        COUNT(*) FILTER (
            WHERE speed_mph > 80
        ) AS above_80_mph,

        COUNT(*) FILTER (
            WHERE speed_mph > 100
        ) AS above_100_mph,

        COUNT(*) FILTER (
            WHERE speed_mph > 200
        ) AS above_200_mph,

        COUNT(*) FILTER (
            WHERE speed_mph > 1000
        ) AS above_1000_mph

    FROM trip_measurements

    GROUP BY source
    ORDER BY source
""").show(max_width=200)


con.close()

print("\nHARMONIZATION PROFILING COMPLETED")
