
import duckdb

con = duckdb.connect()

# Register the original source dataset
con.sql("""
    CREATE VIEW hvfhv_trip_events AS
    SELECT *
    FROM read_parquet('fhvhv_tripdata_2024-01.parquet')
""")

# Register the official location reference
con.sql("""
    CREATE VIEW zones AS
    SELECT *
    FROM read_csv_auto('taxi_zone_lookup.csv')
""")


# 1. Dataset population
print("\n1. DATASET POPULATION\n")

con.sql("""
    SELECT COUNT(*) AS total_records
    FROM hvfhv_trip_events
""").show()


# 2. Missing values
print("\n2. MISSING VALUES\n")

con.sql("""
    SELECT
        COUNT(*) - COUNT(request_datetime)
            AS missing_request,

        COUNT(*) - COUNT(pickup_datetime)
            AS missing_pickup,

        COUNT(*) - COUNT(dropoff_datetime)
            AS missing_dropoff,

        COUNT(*) - COUNT(PULocationID)
            AS missing_pickup_zone,

        COUNT(*) - COUNT(DOLocationID)
            AS missing_dropoff_zone,

        COUNT(*) - COUNT(trip_miles)
            AS missing_distance,

        COUNT(*) - COUNT(trip_time)
            AS missing_duration,

        COUNT(*) - COUNT(base_passenger_fare)
            AS missing_fare

    FROM hvfhv_trip_events
""").show(max_width=200)


# 3. Location validity
print("\n3. LOCATION VALIDITY\n")

con.sql("""
    SELECT
        COUNT(*) AS total_records,

        COUNT(*) FILTER (
            WHERE PULocationID IN (
                SELECT LocationID FROM zones
            )
        ) AS recognised_pickup,

        COUNT(*) FILTER (
            WHERE DOLocationID IN (
                SELECT LocationID FROM zones
            )
        ) AS recognised_dropoff,

        COUNT(*) FILTER (
            WHERE PULocationID IN (264, 265)
        ) AS special_pickup_codes,

        COUNT(*) FILTER (
            WHERE DOLocationID IN (264, 265)
        ) AS special_dropoff_codes,

        ROUND(
            100.0 * COUNT(*) FILTER (
                WHERE PULocationID IN (
                    SELECT LocationID FROM zones
                )
            ) / COUNT(*), 4
        ) AS pickup_validity_pct,

        ROUND(
            100.0 * COUNT(*) FILTER (
                WHERE DOLocationID IN (
                    SELECT LocationID FROM zones
                )
            ) / COUNT(*), 4
        ) AS dropoff_validity_pct

    FROM hvfhv_trip_events
""").show(max_width=200)


# 4. Distance validity
print("\n4. DISTANCE VALIDITY\n")

con.sql("""
    SELECT
        COUNT(*) FILTER (
            WHERE trip_miles = 0
        ) AS zero_distance,

        COUNT(*) FILTER (
            WHERE trip_miles < 0
        ) AS negative_distance,

        COUNT(*) FILTER (
            WHERE NOT isfinite(trip_miles)
        ) AS non_finite_distance,

        ROUND(
            100.0 * COUNT(*) FILTER (
                WHERE trip_miles IS NOT NULL
                  AND isfinite(trip_miles)
                  AND trip_miles > 0
            ) / COUNT(*), 4
        ) AS valid_distance_pct

    FROM hvfhv_trip_events
""").show(max_width=200)


# 5. Temporal validity
print("\n5. TEMPORAL VALIDITY\n")

con.sql("""
    SELECT
        COUNT(*) FILTER (
            WHERE pickup_datetime < request_datetime
        ) AS pickup_before_request,

        COUNT(*) FILTER (
            WHERE dropoff_datetime <= pickup_datetime
        ) AS non_positive_duration,

        ROUND(
            100.0 * COUNT(*) FILTER (
                WHERE pickup_datetime >= request_datetime
            ) / COUNT(*), 4
        ) AS request_ordering_pct,

        ROUND(
            100.0 * COUNT(*) FILTER (
                WHERE dropoff_datetime > pickup_datetime
            ) / COUNT(*), 4
        ) AS duration_validity_pct

    FROM hvfhv_trip_events
""").show(max_width=200)


# 6. Duration discrepancy distribution
print("\n6. DURATION DISCREPANCIES\n")

con.sql("""
    WITH duration_comparison AS (
        SELECT
            ABS(
                trip_time -
                EPOCH(dropoff_datetime - pickup_datetime)
            ) AS difference_seconds

        FROM hvfhv_trip_events

        WHERE trip_time > 0
          AND dropoff_datetime > pickup_datetime
    )

    SELECT
        COUNT(*) AS comparable_records,

        MIN(difference_seconds) AS minimum,

        MEDIAN(difference_seconds) AS median,

        AVG(difference_seconds) AS mean,

        QUANTILE_CONT(
            difference_seconds, 0.95
        ) AS percentile_95,

        QUANTILE_CONT(
            difference_seconds, 0.99
        ) AS percentile_99,

        MAX(difference_seconds) AS maximum

    FROM duration_comparison
""").show(max_width=200)


# 7. Duration tolerance sensitivity
print("\n7. DURATION TOLERANCE SENSITIVITY\n")

con.sql("""
    WITH duration_comparison AS (
        SELECT
            CASE
                WHEN trip_time > 0
                  AND dropoff_datetime > pickup_datetime
                THEN ABS(
                    trip_time -
                    EPOCH(dropoff_datetime - pickup_datetime)
                )
            END AS difference_seconds

        FROM hvfhv_trip_events
    )

    SELECT
        ROUND(
            100.0 * COUNT(*) FILTER (
                WHERE difference_seconds = 0
            ) / COUNT(*), 4
        ) AS exact_match_pct,

        ROUND(
            100.0 * COUNT(*) FILTER (
                WHERE difference_seconds <= 1
            ) / COUNT(*), 4
        ) AS within_1_sec_pct,

        ROUND(
            100.0 * COUNT(*) FILTER (
                WHERE difference_seconds <= 10
            ) / COUNT(*), 4
        ) AS within_10_sec_pct,

        ROUND(
            100.0 * COUNT(*) FILTER (
                WHERE difference_seconds <= 30
            ) / COUNT(*), 4
        ) AS within_30_sec_pct,

        ROUND(
            100.0 * COUNT(*) FILTER (
                WHERE difference_seconds <= 60
            ) / COUNT(*), 4
        ) AS within_60_sec_pct,

        ROUND(
            100.0 * COUNT(*) FILTER (
                WHERE difference_seconds <= 120
            ) / COUNT(*), 4
        ) AS within_120_sec_pct

    FROM duration_comparison
""").show(max_width=200)


# 8. Fare diagnostics
print("\n8. FARE DIAGNOSTICS\n")

con.sql("""
    SELECT
        COUNT(*) FILTER (
            WHERE base_passenger_fare < 0
        ) AS negative_fares,

        COUNT(*) FILTER (
            WHERE base_passenger_fare = 0
        ) AS zero_fares,

        COUNT(*) FILTER (
            WHERE NOT isfinite(base_passenger_fare)
        ) AS non_finite_fares,

        MIN(base_passenger_fare) AS minimum_fare,

        MAX(base_passenger_fare) AS maximum_fare

    FROM hvfhv_trip_events
""").show(max_width=200)

con.close()

print("\nDATA PROFILING COMPLETED")
