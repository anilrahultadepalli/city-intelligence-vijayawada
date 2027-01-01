# Gold Layer Data Model

## Overview

The Gold layer follows a Star Schema dimensional modelling approach using Delta Lake tables registered in Unity Catalog.

Weather and Air Quality are modelled as two independent data products.

## 1. Weather Data Model

### Fact Table: `fact_weather`

Stores hourly weather observations.

**Measures:**
- `temperature_2m`
- `relative_humidity_2m`
- `precipitation`
- `wind_speed_10m`

**Dimension keys:**
- `location_key`
- `datetime_key`

### Dimension Tables

**`dim_weather_location`**
- Location surrogate key
- Latitude
- Longitude
- Elevation
- Timezone

**`dim_weather_datetime`**
- Datetime surrogate key
- Observation timestamp
- Date and time attributes used for analysis

## 2. Air Quality Data Model

### Fact Table: `fact_air_quality`

Stores hourly air-quality observations.

**Measures:**
- `pm10`
- `pm2_5`
- `carbon_monoxide`
- `nitrogen_dioxide`
- `sulphur_dioxide`
- `ozone`
- `european_aqi`
- `us_aqi`

**Dimension keys:**
- `location_key`
- `datetime_key`
- `aqi_category_key`

### Dimension Tables

**`dim_air_quality_location`**
- Location surrogate key
- Latitude
- Longitude
- Elevation
- Timezone

**`dim_air_quality_datetime`**
- Datetime surrogate key
- Observation timestamp
- Date and time attributes used for analysis

**`dim_air_quality`**
- AQI category surrogate key
- AQI category attributes

## 3. Data Modelling Approach

- Used surrogate keys to connect fact and dimension tables.
- Kept weather and air-quality models separate.
- Stored fact and dimension tables in Delta format.
- Registered Gold tables in Unity Catalog.
- Used Delta Lake MERGE-based write logic for incremental, idempotency-oriented processing.

## 4. Architecture

```text
                  GOLD LAYER

       WEATHER DATA       AIR QUALITY DATA

      dim_weather_        dim_air_quality_
       location              location
           |                    |
      dim_weather_        dim_air_quality_
       datetime              datetime
           |                    |
      fact_weather       fact_air_quality
                                |
                         dim_air_quality
```

**Note:** The two fact tables are independent. A cross-source weather and air-quality join is not implemented in this project.
