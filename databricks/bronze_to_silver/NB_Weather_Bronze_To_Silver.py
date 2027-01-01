# Databricks notebook source

# ============================================================
# CITY INTELLIGENCE - VIJAYAWADA
# NOTEBOOK 1: WEATHER BRONZE TO SILVER
# ============================================================

from pyspark.sql import functions as F
from pyspark.sql.window import Window
from delta.tables import DeltaTable

# ------------------------------------------------------------
# 1. CONFIGURATION
# ------------------------------------------------------------

BRONZE_PATH = (
    "abfss://bronze@stcityintelvja01.dfs.core.windows.net/"
)

SILVER_PATH = (
    "abfss://silver@stcityintelvja01.dfs.core.windows.net/"
)

WEATHER_BRONZE_PATH = BRONZE_PATH + "openmeteo/weather/"
WEATHER_SILVER_PATH = SILVER_PATH + "weather/"

SCHEMA_PATH = BRONZE_PATH + "_schemas/weather/"
CHECKPOINT_PATH = BRONZE_PATH + "_checkpoints/weather/"
QUARANTINE_PATH = BRONZE_PATH + "quarantine/weather/"

# ------------------------------------------------------------
# 2. READ RAW WEATHER JSON USING AUTO LOADER
# ------------------------------------------------------------

weather_stream_df = (
    spark.readStream
    .format("cloudFiles")
    .option("cloudFiles.format", "json")
    .option("cloudFiles.schemaLocation", SCHEMA_PATH)
    .option("cloudFiles.inferColumnTypes", "true")
    .option("cloudFiles.includeExistingFiles", "true")
    .option("multiLine", "true")
    .load(WEATHER_BRONZE_PATH)
)

# ------------------------------------------------------------
# 3. FLATTEN HOURLY ARRAYS
# ------------------------------------------------------------

weather_zipped_df = weather_stream_df.select(
    "latitude",
    "longitude",
    "elevation",
    "timezone",

    F.explode(
        F.arrays_zip(
            F.col("hourly.time"),
            F.col("hourly.temperature_2m"),
            F.col("hourly.relative_humidity_2m"),
            F.col("hourly.precipitation"),
            F.col("hourly.wind_speed_10m")
        )
    ).alias("hourly_record")
)

weather_flat_df = weather_zipped_df.select(
    "latitude",
    "longitude",
    "elevation",

    F.to_timestamp(
        F.col("hourly_record.time")
    ).alias("observation_time"),

    F.col("hourly_record.temperature_2m")
        .cast("double").alias("temperature_2m"),

    F.col("hourly_record.relative_humidity_2m")
        .cast("double").alias("relative_humidity_2m"),

    F.col("hourly_record.precipitation")
        .cast("double").alias("precipitation"),

    F.col("hourly_record.wind_speed_10m")
        .cast("double").alias("wind_speed_10m"),

    "timezone"
).withColumn(
    "ingestion_time",
    F.current_timestamp()
)

# ------------------------------------------------------------
# 4. BATCH PROCESSING FUNCTION
# ------------------------------------------------------------

def process_weather_batch(batch_df, batch_id):

    if batch_df.isEmpty():
        print(f"Weather batch {batch_id}: Empty batch")
        return

    print(f"Processing weather batch: {batch_id}")

    # DATA QUALITY VALIDATION

    checked_df = batch_df.withColumn(
        "quality_reason",
        F.concat_ws(
            "; ",

            F.when(
                F.col("latitude").isNull()
                | ~F.col("latitude").between(-90, 90),
                "Invalid latitude"
            ),

            F.when(
                F.col("longitude").isNull()
                | ~F.col("longitude").between(-180, 180),
                "Invalid longitude"
            ),

            F.when(
                F.col("observation_time").isNull(),
                "Invalid observation time"
            ),

            F.when(
                F.col("temperature_2m").isNull()
                | F.isnan("temperature_2m"),
                "Invalid temperature"
            ),

            F.when(
                F.col("relative_humidity_2m").isNull()
                | ~F.col("relative_humidity_2m").between(0, 100),
                "Invalid relative humidity"
            ),

            F.when(
                F.col("precipitation").isNull()
                | F.isnan("precipitation")
                | (F.col("precipitation") < 0),
                "Invalid precipitation"
            ),

            F.when(
                F.col("wind_speed_10m").isNull()
                | F.isnan("wind_speed_10m")
                | (F.col("wind_speed_10m") < 0),
                "Invalid wind speed"
            )
        )
    )

    invalid_df = checked_df.filter(
        F.length("quality_reason") > 0
    )

    valid_df = checked_df.filter(
        F.length("quality_reason") == 0
    ).drop("quality_reason")

    # --------------------------------------------------------
    # 5. QUARANTINE INVALID RECORDS
    # --------------------------------------------------------

    if not invalid_df.isEmpty():

        quarantine_df = (
            invalid_df
            .withColumn(
                "record_hash",
                F.sha2(
                    F.to_json(
                        F.struct(
                            *[
                                F.col(c)
                                for c in batch_df.columns
                                if c != "ingestion_time"
                            ]
                        )
                    ),
                    256
                )
            )
        )

        if DeltaTable.isDeltaTable(spark, QUARANTINE_PATH):

            quarantine_table = DeltaTable.forPath(
                spark,
                QUARANTINE_PATH
            )

            (
                quarantine_table.alias("target")
                .merge(
                    quarantine_df.alias("source"),
                    "target.record_hash = source.record_hash"
                )
                .whenNotMatchedInsertAll()
                .execute()
            )

        else:

            (
                quarantine_df.write
                .format("delta")
                .mode("overwrite")
                .save(QUARANTINE_PATH)
            )

    # --------------------------------------------------------
    # 6. DEDUPLICATE OBSERVATIONS
    # --------------------------------------------------------

    dedup_window = Window.partitionBy(
        "latitude",
        "longitude",
        "observation_time"
    ).orderBy(
        F.col("ingestion_time").desc()
    )

    deduplicated_df = (
        valid_df
        .withColumn(
            "row_number",
            F.row_number().over(dedup_window)
        )
        .filter(F.col("row_number") == 1)
        .drop("row_number")
    )

    # --------------------------------------------------------
    # 7. WRITE TO SILVER DELTA TABLE
    # --------------------------------------------------------

    if not deduplicated_df.isEmpty():

        if DeltaTable.isDeltaTable(spark, WEATHER_SILVER_PATH):

            silver_table = DeltaTable.forPath(
                spark,
                WEATHER_SILVER_PATH
            )

            (
                silver_table.alias("target")
                .merge(
                    deduplicated_df.alias("source"),
                    """
                    target.latitude = source.latitude
                    AND target.longitude = source.longitude
                    AND target.observation_time = source.observation_time
                    """
                )
                .whenMatchedUpdateAll()
                .whenNotMatchedInsertAll()
                .execute()
            )

        else:

            (
                deduplicated_df.write
                .format("delta")
                .mode("overwrite")
                .save(WEATHER_SILVER_PATH)
            )

    # --------------------------------------------------------
    # 8. BATCH SUMMARY
    # --------------------------------------------------------

    print("Weather batch completed")
    print("Batch ID:", batch_id)
    print("Valid records:", valid_df.count())
    print("Invalid records:", invalid_df.count())
    print("Deduplicated records:", deduplicated_df.count())


# ------------------------------------------------------------
# 9. START AUTO LOADER
# ------------------------------------------------------------

weather_query = (
    weather_flat_df.writeStream
    .foreachBatch(process_weather_batch)
    .option(
        "checkpointLocation",
        CHECKPOINT_PATH
    )
    .trigger(availableNow=True)
    .start()
)

weather_query.awaitTermination()

# ------------------------------------------------------------
# 10. FINAL SILVER VALIDATION
# ------------------------------------------------------------

weather_silver_df = (
    spark.read
    .format("delta")
    .load(WEATHER_SILVER_PATH)
)

print("==========================================")
print("WEATHER SILVER COMPLETED")
print("Total records:", weather_silver_df.count())

print(
    "Unique observation keys:",
    weather_silver_df.select(
        "latitude",
        "longitude",
        "observation_time"
    ).distinct().count()
)

weather_silver_df.printSchema()

display(
    weather_silver_df.orderBy(
        F.col("observation_time").desc()
    ).limit(20)
)


# COMMAND ----------

silver_base_path = "abfss://silver@stcityintelvja01.dfs.core.windows.net/"

display(dbutils.fs.ls(silver_base_path))