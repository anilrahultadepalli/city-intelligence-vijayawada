# Databricks notebook source

# ============================================================
# CITY INTELLIGENCE - VIJAYAWADA
# CONSOLIDATED GOLD LAYER
# Independent Weather and Air Quality Data Products
# ============================================================

from pyspark.sql import functions as F
from pyspark.sql import types as T

from delta.tables import DeltaTable
from datetime import datetime

# ============================================================
# 1. CONFIGURATION
# ============================================================

STORAGE_ACCOUNT = "stcityintelvja01"

# Existing Silver locations
WEATHER_SILVER_PATH = "abfss://silver@stcityintelvja01.dfs.core.windows.net/weather/"

AIR_SILVER_PATH = "abfss://silver@stcityintelvja01.dfs.core.windows.net/air_quality/"

# Dedicated Gold container
GOLD_BASE_PATH = (
    f"abfss://gold@{STORAGE_ACCOUNT}.dfs.core.windows.net/"
    "city_intelligence/"
)

# Gold output locations
WEATHER_LOCATION_PATH = GOLD_BASE_PATH + "weather/dim_weather_location/"
WEATHER_DATETIME_PATH = GOLD_BASE_PATH + "weather/dim_weather_datetime/"
WEATHER_FACT_PATH = GOLD_BASE_PATH + "weather/fact_weather/"

AIR_LOCATION_PATH = GOLD_BASE_PATH + "air_quality/dim_air_quality_location/"
AIR_DATETIME_PATH = GOLD_BASE_PATH + "air_quality/dim_air_quality_datetime/"
AIR_DIM_PATH = GOLD_BASE_PATH + "air_quality/dim_air_quality/"
AIR_FACT_PATH = GOLD_BASE_PATH + "air_quality/fact_air_quality/"

CATALOG_NAME = "dbw_city_intelligence_vja"
SCHEMA_NAME = "gold"

# ============================================================
# 2. CREATE GOLD SCHEMA
# ============================================================

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG_NAME}.{SCHEMA_NAME}")

print("Gold schema is ready.")

# ============================================================
# 3. READ SILVER DELTA TABLES
# ============================================================

weather_source = (
    spark.read.format("delta")
    .load(WEATHER_SILVER_PATH)
)

air_source = (
    spark.read.format("delta")
    .load(AIR_SILVER_PATH)
)

print("Weather Silver records:", weather_source.count())
print("Air Quality Silver records:", air_source.count())

# ============================================================
# 4. VALIDATE REQUIRED COLUMNS
# ============================================================

weather_required = [
    "latitude",
    "longitude",
    "elevation",
    "observation_time",
    "temperature_2m",
    "relative_humidity_2m",
    "precipitation",
    "wind_speed_10m",
    "timezone",
    "ingestion_time"
]

air_required = [
    "latitude",
    "longitude",
    "elevation",
    "observation_time",
    "pm10",
    "pm2_5",
    "carbon_monoxide",
    "nitrogen_dioxide",
    "sulphur_dioxide",
    "ozone",
    "european_aqi",
    "us_aqi",
    "timezone",
    "ingestion_time"
]

missing_weather = set(weather_required) - set(weather_source.columns)
missing_air = set(air_required) - set(air_source.columns)

if missing_weather:
    raise Exception(f"Missing Weather columns: {missing_weather}")

if missing_air:
    raise Exception(f"Missing Air Quality columns: {missing_air}")

# ============================================================
# 5. PREPARE WEATHER DATA
# ============================================================

weather_df = (
    weather_source
    .withColumn(
        "observation_time",
        F.to_timestamp("observation_time")
    )
    .withColumn(
        "location_key",
        F.sha2(
            F.concat_ws(
                "|",
                F.col("latitude").cast("string"),
                F.col("longitude").cast("string")
            ),
            256
        )
    )
    .withColumn(
        "datetime_key",
        F.date_format(
            "observation_time", "yyyyMMddHH"
        ).cast("long")
    )
    .dropDuplicates([
        "latitude",
        "longitude",
        "observation_time"
    ])
)

# Validate weather records
weather_invalid = weather_df.filter(
    F.col("latitude").isNull() |
    F.col("longitude").isNull() |
    F.col("observation_time").isNull() |
    F.col("temperature_2m").isNull() |
    (F.col("relative_humidity_2m") < 0) |
    (F.col("relative_humidity_2m") > 100) |
    (F.col("precipitation") < 0) |
    (F.col("wind_speed_10m") < 0)
)

if weather_invalid.limit(1).count() > 0:
    raise Exception("Invalid Weather records detected.")

# ============================================================
# 6. PREPARE AIR QUALITY DATA
# ============================================================

air_df = (
    air_source
    .withColumn(
        "observation_time",
        F.to_timestamp("observation_time")
    )
    .withColumn(
        "location_key",
        F.sha2(
            F.concat_ws(
                "|",
                F.col("latitude").cast("string"),
                F.col("longitude").cast("string")
            ),
            256
        )
    )
    .withColumn(
        "datetime_key",
        F.date_format(
            "observation_time", "yyyyMMddHH"
        ).cast("long")
    )
    .dropDuplicates([
        "latitude",
        "longitude",
        "observation_time"
    ])
)

# Validate air quality records
pollutant_columns = [
    "pm10",
    "pm2_5",
    "carbon_monoxide",
    "nitrogen_dioxide",
    "sulphur_dioxide",
    "ozone"
]

air_invalid_condition = (
    F.col("latitude").isNull() |
    F.col("longitude").isNull() |
    F.col("observation_time").isNull() |
    F.col("us_aqi").isNull()
)

for column_name in pollutant_columns:
    air_invalid_condition = (
        air_invalid_condition |
        (F.col(column_name) < 0)
    )

air_invalid = air_df.filter(air_invalid_condition)

if air_invalid.limit(1).count() > 0:
    raise Exception("Invalid Air Quality records detected.")

# ============================================================
# 7. CREATE WEATHER LOCATION DIMENSION
# ============================================================

dim_weather_location = (
    weather_df
    .select(
        "location_key",
        "latitude",
        "longitude",
        "elevation",
        "timezone"
    )
    .distinct()
    .withColumn("city", F.lit("Vijayawada"))
    .withColumn("state", F.lit("Andhra Pradesh"))
    .withColumn("country", F.lit("India"))
    .select(
        "location_key",
        "city",
        "state",
        "country",
        "latitude",
        "longitude",
        "elevation",
        "timezone"
    )
)

# ============================================================
# 8. CREATE WEATHER DATETIME DIMENSION
# ============================================================

dim_weather_datetime = (
    weather_df
    .select(
        "datetime_key",
        "observation_time"
    )
    .distinct()
    .withColumn(
        "observation_date",
        F.to_date("observation_time")
    )
    .withColumn(
        "year",
        F.year("observation_time")
    )
    .withColumn(
        "month",
        F.month("observation_time")
    )
    .withColumn(
        "day",
        F.dayofmonth("observation_time")
    )
    .withColumn(
        "hour",
        F.hour("observation_time")
    )
    .withColumn(
        "day_of_week",
        F.date_format("observation_time", "EEEE")
    )
)

# ============================================================
# 9. CREATE WEATHER FACT TABLE
# ============================================================

fact_weather = weather_df.select(
    "location_key",
    "datetime_key",
    "observation_time",
    "latitude",
    "longitude",
    "temperature_2m",
    "relative_humidity_2m",
    "precipitation",
    "wind_speed_10m",
    "ingestion_time"
)

# ============================================================
# 10. CREATE AIR QUALITY LOCATION DIMENSION
# ============================================================

dim_air_quality_location = (
    air_df
    .select(
        "location_key",
        "latitude",
        "longitude",
        "elevation",
        "timezone"
    )
    .distinct()
    .withColumn("city", F.lit("Vijayawada"))
    .withColumn("state", F.lit("Andhra Pradesh"))
    .withColumn("country", F.lit("India"))
    .select(
        "location_key",
        "city",
        "state",
        "country",
        "latitude",
        "longitude",
        "elevation",
        "timezone"
    )
)

# ============================================================
# 11. CREATE AIR QUALITY DATETIME DIMENSION
# ============================================================

dim_air_quality_datetime = (
    air_df
    .select(
        "datetime_key",
        "observation_time"
    )
    .distinct()
    .withColumn(
        "observation_date",
        F.to_date("observation_time")
    )
    .withColumn(
        "year",
        F.year("observation_time")
    )
    .withColumn(
        "month",
        F.month("observation_time")
    )
    .withColumn(
        "day",
        F.dayofmonth("observation_time")
    )
    .withColumn(
        "hour",
        F.hour("observation_time")
    )
    .withColumn(
        "day_of_week",
        F.date_format("observation_time", "EEEE")
    )
)

# ============================================================
# 12. CREATE AIR QUALITY CATEGORY
# ============================================================

air_df = air_df.withColumn(
    "aqi_category",
    F.when(F.col("us_aqi").isNull(), "Unknown")
    .when(F.col("us_aqi") <= 50, "Good")
    .when(F.col("us_aqi") <= 100, "Moderate")
    .when(
        F.col("us_aqi") <= 150,
        "Unhealthy for Sensitive Groups"
    )
    .when(F.col("us_aqi") <= 200, "Unhealthy")
    .when(F.col("us_aqi") <= 300, "Very Unhealthy")
    .otherwise("Hazardous")
)

dim_air_quality = (
    air_df
    .select("aqi_category")
    .distinct()
    .withColumn(
        "aqi_category_key",
        F.sha2(F.col("aqi_category"), 256)
    )
    .select(
        "aqi_category_key",
        "aqi_category"
    )
)

# ============================================================
# 13. CREATE AIR QUALITY FACT TABLE
# ============================================================

fact_air_quality = (
    air_df
    .withColumn(
        "aqi_category_key",
        F.sha2(F.col("aqi_category"), 256)
    )
    .select(
        "location_key",
        "datetime_key",
        "aqi_category_key",
        "observation_time",
        "latitude",
        "longitude",
        "pm10",
        "pm2_5",
        "carbon_monoxide",
        "nitrogen_dioxide",
        "sulphur_dioxide",
        "ozone",
        "european_aqi",
        "us_aqi",
        "ingestion_time"
    )
)

# ============================================================
# 14. VALIDATE FACT AND DIMENSION KEYS
# ============================================================

def validate_dimension_keys(fact_df, dim_df, key_column, name):

    missing_keys = (
        fact_df.select(key_column).distinct()
        .join(
            dim_df.select(key_column).distinct(),
            key_column,
            "left_anti"
        )
    )

    missing_count = missing_keys.count()

    if missing_count > 0:
        raise Exception(
            f"{name}: {missing_count} unmatched dimension keys."
        )

    print(f"{name}: Dimension key validation passed.")


validate_dimension_keys(
    fact_weather,
    dim_weather_location,
    "location_key",
    "Weather location"
)

validate_dimension_keys(
    fact_weather,
    dim_weather_datetime,
    "datetime_key",
    "Weather datetime"
)

validate_dimension_keys(
    fact_air_quality,
    dim_air_quality_location,
    "location_key",
    "Air Quality location"
)

validate_dimension_keys(
    fact_air_quality,
    dim_air_quality_datetime,
    "datetime_key",
    "Air Quality datetime"
)

validate_dimension_keys(
    fact_air_quality,
    dim_air_quality,
    "aqi_category_key",
    "Air Quality category"
)


# ============================================================
# 15. IDEMPOTENT GOLD DELTA WRITES USING MERGE
# ============================================================

def write_gold_table(df, path, table_name, merge_keys):

    full_table_name = (
        f"{CATALOG_NAME}.{SCHEMA_NAME}.{table_name}"
    )

    # Remove duplicate source keys before MERGE.
    source_df = df.dropDuplicates(merge_keys)

    # First execution: create the Delta table.
    if not DeltaTable.isDeltaTable(spark, path):

        (
            source_df.write
            .format("delta")
            .mode("errorifexists")
            .save(path)
        )

        print(f"Initial Delta table created: {table_name}")

    else:

        # Subsequent executions: update existing records
        # and insert new records using stable business keys.

        target_table = DeltaTable.forPath(spark, path)

        merge_condition = " AND ".join(
            [
                f"target.`{key}` = source.`{key}`"
                for key in merge_keys
            ]
        )

        (
            target_table.alias("target")
            .merge(
                source_df.alias("source"),
                merge_condition
            )
            .whenMatchedUpdateAll()
            .whenNotMatchedInsertAll()
            .execute()
        )

        print(f"Delta MERGE completed: {table_name}")

    # Register the Delta table without dropping its registration.
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {full_table_name}
        USING DELTA
        LOCATION '{path}'
    """)

    print(f"Registered: {full_table_name}")


# ============================================================
# WEATHER GOLD TABLES
# ============================================================

write_gold_table(
    dim_weather_location,
    WEATHER_LOCATION_PATH,
    "dim_weather_location",
    ["location_key"]
)

write_gold_table(
    dim_weather_datetime,
    WEATHER_DATETIME_PATH,
    "dim_weather_datetime",
    ["datetime_key"]
)

write_gold_table(
    fact_weather,
    WEATHER_FACT_PATH,
    "fact_weather",
    ["location_key", "observation_time"]
)


# ============================================================
# AIR QUALITY GOLD TABLES
# ============================================================

write_gold_table(
    dim_air_quality_location,
    AIR_LOCATION_PATH,
    "dim_air_quality_location",
    ["location_key"]
)

write_gold_table(
    dim_air_quality_datetime,
    AIR_DATETIME_PATH,
    "dim_air_quality_datetime",
    ["datetime_key"]
)

write_gold_table(
    dim_air_quality,
    AIR_DIM_PATH,
    "dim_air_quality",
    ["aqi_category_key"]
)

write_gold_table(
    fact_air_quality,
    AIR_FACT_PATH,
    "fact_air_quality",
    ["location_key", "observation_time"]
)
    
# ============================================================
# 16. FINAL GOLD VALIDATION
# ============================================================

print("\n========================================")
print("CITY INTELLIGENCE GOLD VALIDATION")
print("========================================")

gold_tables = [
    "dim_weather_location",
    "dim_weather_datetime",
    "fact_weather",
    "dim_air_quality_location",
    "dim_air_quality_datetime",
    "dim_air_quality",
    "fact_air_quality"
]

for table in gold_tables:

    full_name = f"{CATALOG_NAME}.{SCHEMA_NAME}.{table}"

    count = spark.table(full_name).count()

    print(f"{table}: {count} records")

# ============================================================
# 17. VERIFY WEATHER FACT
# ============================================================

print("\nWEATHER FACT SAMPLE")

spark.table(
    f"{CATALOG_NAME}.{SCHEMA_NAME}.fact_weather"
).orderBy(
    F.desc("observation_time")
).show(10, truncate=False)

# ============================================================
# 18. VERIFY AIR QUALITY FACT
# ============================================================

print("\nAIR QUALITY FACT SAMPLE")

spark.table(
    f"{CATALOG_NAME}.{SCHEMA_NAME}.fact_air_quality"
).orderBy(
    F.desc("observation_time")
).show(10, truncate=False)

# ============================================================
# 19. FINAL STATUS
# ============================================================

weather_count = fact_weather.count()
air_count = fact_air_quality.count()

if weather_count == 0:
    raise Exception("Weather Gold fact table is empty.")

if air_count == 0:
    raise Exception("Air Quality Gold fact table is empty.")

print("\n========================================")
print("GOLD LAYER EXECUTION SUCCESSFUL")
print("========================================")

print("Weather Gold records:", weather_count)
print("Air Quality Gold records:", air_count)

print("Weather and Air Quality remain independent.")
print("No cross-source join was performed.")
print("No integrated fact table was created.")
