
import duckdb

con = duckdb.connect()

con.sql("""
    CREATE VIEW yellow_taxi_trip_events AS
    SELECT *
    FROM read_parquet('yellow_tripdata_2024-01.parquet')
""")

con.sql("""
    CREATE VIEW zones AS
    SELECT *
    FROM read_csv_auto('taxi_zone_lookup.csv')
""")


# 1. Actual dataset schema

print("\n1. YELLOW TAXI DATASET SCHEMA\n")

con.sql("""
    DESCRIBE SELECT *
    FROM yellow_taxi_trip_events
""").show(max_rows=50)


# 2. Dataset population

print("\n2. DATASET POPULATION\n")

con.sql("""
    SELECT COUNT(*) AS total_records
    FROM yellow_taxi_trip_events
""").show()


# 3. Missing values across contracted fields

print("\n3. MISSING VALUES\n")

fields = [
    "tpep_pickup_datetime",
    "tpep_dropoff_datetime",
    "PULocationID",
    "DOLocationID",
    "trip_distance",
    "payment_type",
    "fare_amount",
    "extra",
    "mta_tax",
    "tip_amount",
    "tolls_amount",
    "improvement_surcharge",
    "total_amount",
    "congestion_surcharge"
]

# Calculate missing values in a single query
expressions = ",\n".join(
    f'COUNT(*) - COUNT("{field}") AS "{field}"'
    for field in fields
)

query = f"""
    SELECT {expressions}
    FROM yellow_taxi_trip_events
"""

missing_counts = con.execute(query).fetchall()[0]

for field, missing in zip(fields, missing_counts):
    print(f"{field}: {missing:,}")


# 4. Location validity

print("\n4. LOCATION VALIDITY\n")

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

        100.0 * COUNT(*) FILTER (
            WHERE PULocationID IN (
                SELECT LocationID FROM zones
            )
        ) / COUNT(*) AS pickup_validity_pct,

        100.0 * COUNT(*) FILTER (
            WHERE DOLocationID IN (
                SELECT LocationID FROM zones
            )
        ) / COUNT(*) AS dropoff_validity_pct

    FROM yellow_taxi_trip_events
""").show(max_width=200)


# 5. Distance validity

print("\n5. DISTANCE VALIDITY\n")

con.sql("""
    SELECT
        COUNT(*) FILTER (
            WHERE trip_distance = 0
        ) AS zero_distance,

        COUNT(*) FILTER (
            WHERE trip_distance < 0
        ) AS negative_distance,

        COUNT(*) FILTER (
            WHERE NOT isfinite(trip_distance)
        ) AS non_finite_distance,

        100.0 * COUNT(*) FILTER (
            WHERE trip_distance IS NOT NULL
              AND isfinite(trip_distance)
              AND trip_distance > 0
        ) / COUNT(*) AS valid_distance_pct

    FROM yellow_taxi_trip_events
""").show(max_width=200)


# 6. Temporal validity

print("\n6. TEMPORAL VALIDITY\n")

con.sql("""
    SELECT
        COUNT(*) FILTER (
            WHERE tpep_dropoff_datetime
                < tpep_pickup_datetime
        ) AS dropoff_before_pickup,

        COUNT(*) FILTER (
            WHERE tpep_dropoff_datetime
                = tpep_pickup_datetime
        ) AS zero_duration,

        100.0 * COUNT(*) FILTER (
            WHERE tpep_pickup_datetime IS NOT NULL
              AND tpep_dropoff_datetime IS NOT NULL
              AND tpep_dropoff_datetime
                  > tpep_pickup_datetime
        ) / COUNT(*) AS duration_validity_pct

    FROM yellow_taxi_trip_events
""").show(max_width=200)


# 7. Duration distribution

print("\n7. DURATION DISTRIBUTION (MINUTES)\n")

con.sql("""
    WITH durations AS (
        SELECT
            EPOCH(
                tpep_dropoff_datetime -
                tpep_pickup_datetime
            ) / 60.0 AS duration_minutes

        FROM yellow_taxi_trip_events

        WHERE tpep_dropoff_datetime
            > tpep_pickup_datetime
    )

    SELECT
        COUNT(*) AS comparable_records,

        MIN(duration_minutes) AS minimum,

        MEDIAN(duration_minutes) AS median,

        AVG(duration_minutes) AS mean,

        QUANTILE_CONT(
            duration_minutes, 0.95
        ) AS percentile_95,

        QUANTILE_CONT(
            duration_minutes, 0.99
        ) AS percentile_99,

        MAX(duration_minutes) AS maximum,

        COUNT(*) FILTER (
            WHERE duration_minutes >= 300
        ) AS durations_at_least_300_min

    FROM durations
""").show(max_width=200)


# 8. Fare diagnostics

print("\n8. FARE DIAGNOSTICS\n")

con.sql("""
    SELECT
        COUNT(*) FILTER (
            WHERE fare_amount < 0
        ) AS negative_fares,

        COUNT(*) FILTER (
            WHERE fare_amount = 0
        ) AS zero_fares,

        COUNT(*) FILTER (
            WHERE NOT isfinite(fare_amount)
        ) AS non_finite_fares,

        MIN(fare_amount) AS minimum_fare,

        MAX(fare_amount) AS maximum_fare

    FROM yellow_taxi_trip_events
""").show(max_width=200)


# 9. Negative fares by payment type

print("\n9. NEGATIVE FARES BY PAYMENT TYPE\n")

con.sql("""
    SELECT
        payment_type,
        COUNT(*) AS negative_fare_records

    FROM yellow_taxi_trip_events

    WHERE fare_amount < 0

    GROUP BY payment_type

    ORDER BY negative_fare_records DESC
""").show(max_rows=50)


con.close()

print("\nYELLOW TAXI DATA PROFILING COMPLETED")
