# Databricks notebook source

# ============================================================
# CITY INTELLIGENCE - VIJAYAWADA
# NOTEBOOK 2: AIR QUALITY BRONZE TO SILVER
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

AIR_BRONZE_PATH = BRONZE_PATH + "openmeteo/air_quality/"
AIR_SILVER_PATH = SILVER_PATH + "air_quality/"

SCHEMA_PATH = BRONZE_PATH + "_schemas/air_quality/"
CHECKPOINT_PATH = BRONZE_PATH + "_checkpoints/air_quality/"
QUARANTINE_PATH = BRONZE_PATH + "quarantine/air_quality/"

# ------------------------------------------------------------
# 2. READ RAW AIR QUALITY JSON USING AUTO LOADER
# ------------------------------------------------------------

air_stream_df = (
    spark.readStream
    .format("cloudFiles")
    .option("cloudFiles.format", "json")
    .option("cloudFiles.schemaLocation", SCHEMA_PATH)
    .option("cloudFiles.inferColumnTypes", "true")
    .option("cloudFiles.includeExistingFiles", "true")
    .option("multiLine", "true")
    .load(AIR_BRONZE_PATH)
)

# ------------------------------------------------------------
# 3. FLATTEN HOURLY ARRAYS
# ------------------------------------------------------------

air_zipped_df = air_stream_df.select(
    "latitude",
    "longitude",
    "elevation",
    "timezone",

    F.explode(
        F.arrays_zip(
            F.col("hourly.time"),
            F.col("hourly.pm10"),
            F.col("hourly.pm2_5"),
            F.col("hourly.carbon_monoxide"),
            F.col("hourly.nitrogen_dioxide"),
            F.col("hourly.sulphur_dioxide"),
            F.col("hourly.ozone"),
            F.col("hourly.european_aqi"),
            F.col("hourly.us_aqi")
        )
    ).alias("hourly_record")
)

air_flat_df = air_zipped_df.select(
    "latitude",
    "longitude",
    "elevation",

    F.to_timestamp(
        F.col("hourly_record.time")
    ).alias("observation_time"),

    F.col("hourly_record.pm10")
        .cast("double").alias("pm10"),

    F.col("hourly_record.pm2_5")
        .cast("double").alias("pm2_5"),

    F.col("hourly_record.carbon_monoxide")
        .cast("double").alias("carbon_monoxide"),

    F.col("hourly_record.nitrogen_dioxide")
        .cast("double").alias("nitrogen_dioxide"),

    F.col("hourly_record.sulphur_dioxide")
        .cast("double").alias("sulphur_dioxide"),

    F.col("hourly_record.ozone")
        .cast("double").alias("ozone"),

    F.col("hourly_record.european_aqi")
        .cast("double").alias("european_aqi"),

    F.col("hourly_record.us_aqi")
        .cast("double").alias("us_aqi"),

    "timezone"
).withColumn(
    "ingestion_time",
    F.current_timestamp()
)

# ------------------------------------------------------------
# 4. BATCH PROCESSING FUNCTION
# ------------------------------------------------------------

def process_air_batch(batch_df, batch_id):

    if batch_df.isEmpty():
        print(f"Air Quality batch {batch_id}: Empty batch")
        return

    print(f"Processing Air Quality batch: {batch_id}")

    # DATA QUALITY VALIDATION

    pollutant_columns = [
        "pm10",
        "pm2_5",
        "carbon_monoxide",
        "nitrogen_dioxide",
        "sulphur_dioxide",
        "ozone"
    ]

    aqi_columns = [
        "european_aqi",
        "us_aqi"
    ]

    quality_conditions = [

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
        )
    ]

    for column_name in pollutant_columns:

        quality_conditions.append(
            F.when(
                F.col(column_name).isNull()
                | F.isnan(column_name)
                | (F.col(column_name) < 0),
                f"Invalid {column_name}"
            )
        )

    for column_name in aqi_columns:

        quality_conditions.append(
            F.when(
                F.col(column_name).isNull()
                | F.isnan(column_name)
                | (F.col(column_name) < 0),
                f"Invalid {column_name}"
            )
        )

    checked_df = batch_df.withColumn(
        "quality_reason",
        F.concat_ws("; ", *quality_conditions)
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

        if DeltaTable.isDeltaTable(spark, AIR_SILVER_PATH):

            silver_table = DeltaTable.forPath(
                spark,
                AIR_SILVER_PATH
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
                .save(AIR_SILVER_PATH)
            )

    # --------------------------------------------------------
    # 8. BATCH SUMMARY
    # --------------------------------------------------------

    print("Air Quality batch completed")
    print("Batch ID:", batch_id)
    print("Valid records:", valid_df.count())
    print("Invalid records:", invalid_df.count())
    print("Deduplicated records:", deduplicated_df.count())


# ------------------------------------------------------------
# 9. START AUTO LOADER
# ------------------------------------------------------------

air_query = (
    air_flat_df.writeStream
    .foreachBatch(process_air_batch)
    .option(
        "checkpointLocation",
        CHECKPOINT_PATH
    )
    .trigger(availableNow=True)
    .start()
)

air_query.awaitTermination()

# ------------------------------------------------------------
# 10. FINAL SILVER VALIDATION
# ------------------------------------------------------------

air_silver_df = (
    spark.read
    .format("delta")
    .load(AIR_SILVER_PATH)
)

print("==========================================")
print("AIR QUALITY SILVER COMPLETED")
print("Total records:", air_silver_df.count())

print(
    "Unique observation keys:",
    air_silver_df.select(
        "latitude",
        "longitude",
        "observation_time"
    ).distinct().count()
)

air_silver_df.printSchema()

display(
    air_silver_df.orderBy(
        F.col("observation_time").desc()
    ).limit(20)
)
