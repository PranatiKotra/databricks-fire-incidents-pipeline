-- Databricks notebook source
-- MAGIC %md
-- MAGIC ### Bronze table

-- COMMAND ----------

CREATE OR REFRESH STREAMING LIVE TABLE fire_calls_bronze
TBLPROPERTIES (
  "delta.columnMapping.mode" = "name",
  "delta.minReaderVersion" = "2",
  "delta.minWriterVersion" = "5"
)
COMMENT "Raw bronze table for SF Fire Calls"
AS
SELECT *
FROM cloud_files(
  "dbfs:/FileStore/tables/sfdatasets/landing/sffirecalls",
  "csv",
  map(
    "header", "true",
    "inferSchema", "true"
  )
);


-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Silver table

-- COMMAND ----------

CREATE OR REFRESH STREAMING LIVE TABLE fire_calls_silver
COMMENT "Silver table with selected columns for SF Fire Calls"
AS
SELECT
  `Call Number` AS CallNumber,
  `Unit ID` AS UnitID,
  `Incident Number` AS IncidentNumber,
  CallType,
  `Call Date` AS CallDate,
  `Watch Date` AS WatchDate,
  NumAlarms,
  City,
  Delay
FROM STREAM(LIVE.fire_calls_bronze);


-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### GOLD TABLE 1 — Count of Fire Calls by Call Type

-- COMMAND ----------

CREATE OR REFRESH LIVE TABLE fire_calls_gold_calltype_count
COMMENT "Gold table: Incremental count of fire calls by Call Type"
AS
SELECT
  CallType,
  COUNT(*) AS TotalCallCount
FROM LIVE.fire_calls_silver
GROUP BY CallType;


-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### GOLD TABLE 2 — Avg Delay by CallType & City

-- COMMAND ----------

CREATE OR REFRESH LIVE TABLE fire_calls_gold_avg_delay_city
COMMENT "Gold table: Average delay per Call Type per City"
AS
SELECT
  CallType,
  City,
  AVG(Delay) AS AverageDelay
FROM LIVE.fire_calls_silver
GROUP BY CallType, City;


-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### GOLD TABLE 3 - Count of Fire Calls by Call Type & City

-- COMMAND ----------

CREATE OR REFRESH LIVE TABLE fire_calls_gold_calltype_city_count
COMMENT "Gold table: Incremental count of fire calls by Call Type and City"
AS
SELECT
  CallType,
  City,
  COUNT(*) AS TotalCallCount
FROM LIVE.fire_calls_silver
GROUP BY CallType, City;


-- COMMAND ----------

-- MAGIC %md
-- MAGIC # FIRE INCIDENTS
-- MAGIC
-- MAGIC ## Build a DLT Pipeline to Find out the Zipcode and City where Total fireinjuries are in positive number (greater than 0).

-- COMMAND ----------

CREATE OR REFRESH STREAMING LIVE TABLE fire_incidents_bronze
TBLPROPERTIES (
  "delta.columnMapping.mode" = "name",
  "delta.minReaderVersion" = "2",
  "delta.minWriterVersion" = "5"
)
COMMENT "Raw bronze table for SF Fire Incidents"
AS
SELECT *
FROM cloud_files(
  "dbfs:/FileStore/tables/sfdatasets/landing/sffireincidents",
  "csv",
  map(
    "header", "true",
    "inferSchema", "true"
  )
);


-- COMMAND ----------

CREATE OR REFRESH STREAMING LIVE TABLE fire_incidents_silver
COMMENT "Silver table for fire incidents with injury details"
AS
SELECT
  City,
  Zipcode,
  `Fire Injuries` AS Fire_Injuries
FROM STREAM(LIVE.fire_incidents_bronze);


-- COMMAND ----------

CREATE OR REFRESH LIVE TABLE fire_incidents_gold_injuries_positive
COMMENT "Gold table: Zipcode and City where total fire injuries are greater than zero"
AS
SELECT
  City,
  Zipcode,
  SUM(Fire_Injuries) AS TotalFireInjuries
FROM LIVE.fire_incidents_silver
GROUP BY City, Zipcode
HAVING SUM(Fire_Injuries) > 0;
