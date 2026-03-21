-- Databricks notebook source
-- MAGIC %md
-- MAGIC # Check the source files

-- COMMAND ----------

-- MAGIC %fs ls dbfs:/FileStore/tables/sfdatasets/landing/
-- MAGIC

-- COMMAND ----------

-- MAGIC %fs ls dbfs:/FileStore/tables/sfdatasets/landing/sffirecalls
-- MAGIC

-- COMMAND ----------

-- MAGIC %fs head dbfs:/FileStore/tables/sfdatasets/landing/sffirecalls/sf_fire_calls_0.csv
-- MAGIC

-- COMMAND ----------

-- MAGIC %fs head dbfs:/FileStore/tables/sfdatasets/landing/sffireincidents/sf_fire_incidents.csv
-- MAGIC

-- COMMAND ----------

-- MAGIC %md
-- MAGIC # FIRE CALLS

-- COMMAND ----------

USE CATALOG hive_metastore;

-- COMMAND ----------

CREATE OR REPLACE TEMP VIEW fire_calls_raw
USING csv
OPTIONS (
  path "dbfs:/FileStore/tables/sfdatasets/landing/sffirecalls",
  header "true"
);

-- COMMAND ----------

SELECT * FROM fire_calls_raw LIMIT 5;


-- COMMAND ----------

CREATE OR REPLACE TEMP VIEW fire_calls AS
SELECT
CAST(`Call Number` AS INT) CallNumber,
`Unit ID` UnitID,
CAST(`Incident Number` AS INT) IncidentNumber,
CallType,
to_date(`Call Date`, 'MM/dd/yyyy') AS CallDate,
to_date(`Watch Date`, 'MM/dd/yyyy') AS WatchDate,
`Call Final Disposition` AS CallFinalDisposition,
`Available DtTm` AS AvailableDtTm,
Address,
City,
CAST(`Zipcode of Incident` AS INT) Zipcode,
Battalion,
`Station Area` AS StationArea,
Box,
OrigPriority AS OriginalPriority,
Priority,
CAST(`Final Priority` AS INT) FinalPriority,
CAST(`ALS Unit` AS BOOLEAN) ALSUnit,
`Call Type Group` AS CallTypeGroup,
CAST(`NumAlarms` AS INT) NumAlarms,
UnitType,
CAST(`Unit sequence in call dispatch` AS INT) UnitSequenceInCallDispatch,
`Fire Prevention District` AS FirePreventionDistrict,
`Supervisor District` AS SupervisorDistrict,
Neighborhood,
Location,
RowID,
CAST(Delay AS DOUBLE) Delay
FROM fire_calls_raw;


-- COMMAND ----------

DESCRIBE fire_calls;


-- COMMAND ----------

SELECT COUNT(*) AS total_fire_calls FROM fire_calls;


-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Delta table

-- COMMAND ----------

CREATE OR REPLACE TABLE fire_calls_delta
USING DELTA
LOCATION 'dbfs:/FileStore/tables/sfdatasets/stage1_spark/sffirecalls'
AS
SELECT * FROM fire_calls;


-- COMMAND ----------

DESCRIBE DETAIL fire_calls_delta;


-- COMMAND ----------

SELECT COUNT(*) FROM fire_calls_delta;


-- COMMAND ----------

-- MAGIC %md
-- MAGIC # FIRE INCIDENTS

-- COMMAND ----------

CREATE OR REPLACE TEMP VIEW fire_incidents_raw
USING csv
OPTIONS (
  path "dbfs:/FileStore/tables/sfdatasets/landing/sffireincidents",
  header "true"
);

-- COMMAND ----------

SELECT * FROM fire_incidents_raw LIMIT 5;


-- COMMAND ----------

CREATE OR REPLACE TEMP VIEW fire_incidents
AS
SELECT
CAST(`Incident Number` AS INT) IncidentNumber,
CAST(`Exposure Number` AS INT) ExposureNumber,
Address,
CAST(`Incident Date` AS DATE) IncidentDate,
CAST(`Call Number` AS INT) CallNumber,
`Alarm DtTm`,
`Arrival DtTm`,
`Close DtTm`,
City,
CAST(Zipcode AS INT) Zipcode,
Battalion,
CAST(`Station Area` AS INT) StationArea,
Box,
CAST(`Suppression Units` AS INT) SuppressionUnits,
CAST(`Suppression Personnel` AS INT) SuppressionPersonnel,
CAST(`EMS Units` AS INT) EMSUnits,
CAST(`EMS Personnel` AS INT) EMSPersonnel,
CAST(`Other Units` AS INT) OtherUnits,
CAST(`Other Personnel` AS INT) OtherPersonnel,
`First Unit On Scene`,
CAST(`Estimated Property Loss` AS INT) EstimatedPropertyLoss,
CAST(`Estimated Contents Loss` AS INT) EstimatedContentsLoss,
CAST(`Fire Fatalities` AS INT) FireFatalities,
CAST(`Fire Injuries` AS INT) FireInjuries,
CAST(`Civilian Fatalities` AS INT) CivilianFatalities,
CAST(`Civilian Injuries` AS INT) CivilianInjuries,
`Number of Alarms`,
`Primary Situation`,
`Mutual Aid`,
`Action Taken Primary`,
`Action Taken Secondary`,
`Action Taken Other`,
`Detector Alerted Occupants`,
`Property Use`,
`Area of Fire Origin`,
`Ignition Cause`,
`Ignition Factor Primary`,
`Ignition Factor Secondary`,
`Heat Source`,
`Item First Ignited`,
`Human Factors Associated with Ignition`,
`Structure Type`,
`Structure Status`,
CAST(`Floor of Fire Origin` AS INT) FloorofFireOrigin,
`Fire Spread`,
`No Flame Spead`,
CAST(`Number of floors with minimum damage` AS INT) NumberOfFloorsWithMinimumDamage,
CAST(`Number of floors with significant damage` AS INT) NumberOfFloorsWithSignificantDamage,
CAST(`Number of floors with heavy damage` AS INT) NumberOfFloorsWithHeavyDamage,
`Number of floors with extreme damage`,
`Detectors Present`,
`Detector Type`,
`Detector Operation`,
`Detector Effectiveness`,
`Detector Failure Reason`,
`Automatic Extinguishing System Present`,
`Automatic Extinguishing Sytem Type`,
`Automatic Extinguishing Sytem Perfomance`,
`Automatic Extinguishing Sytem Failure Reason`,
CAST(`Number of Sprinkler Heads Operating` AS INT) NumberOfSprinklerHeadsOperating,
`Supervisor District`,
`Neighborhood  District`,
Location
FROM fire_incidents_raw;


-- COMMAND ----------

DESCRIBE fire_incidents_raw;


-- COMMAND ----------

SELECT * FROM fire_incidents_raw LIMIT 1;


-- COMMAND ----------

SELECT COUNT(*) FROM fire_incidents;

-- COMMAND ----------

CREATE OR REPLACE TEMP VIEW fire_incidents_clean
AS
SELECT
IncidentNumber,
ExposureNumber,
Address,
IncidentDate,
CallNumber,
`Alarm DtTm` AS alarm_dttm,
`Arrival DtTm` AS arrival_dttm,
`Close DtTm` AS close_dttm,
City,
Zipcode,
Battalion,
StationArea,
Box,
SuppressionUnits,
SuppressionPersonnel,
EMSUnits,
EMSPersonnel,
OtherUnits,
OtherPersonnel,
`First Unit On Scene` AS first_unit_on_scene,
EstimatedPropertyLoss,
EstimatedContentsLoss,
FireFatalities,
FireInjuries,
CivilianFatalities,
CivilianInjuries,
`Number of Alarms` AS number_of_alarms,
`Primary Situation` AS primary_situation,
`Mutual Aid` AS mutual_aid,
`Action Taken Primary` AS action_taken_primary,
`Action Taken Secondary` AS action_taken_secondary,
`Action Taken Other` AS action_taken_other,
`Detector Alerted Occupants` AS detector_alerted_occupants,
`Property Use` AS property_use,
`Area of Fire Origin` AS area_of_fire_origin,
`Ignition Cause` AS ignition_cause,
`Ignition Factor Primary` AS ignition_factor_primary,
`Ignition Factor Secondary` AS ignition_factor_secondary,
`Heat Source` AS heat_source,
`Item First Ignited` AS item_first_ignited,
`Human Factors Associated with Ignition` AS human_factors_associated_with_ignition,
`Structure Type` AS structure_type,
`Structure Status` AS structure_status,
FloorofFireOrigin,
`Fire Spread` AS fire_spread,
`No Flame Spead` AS no_flame_spead,
NumberOfFloorsWithMinimumDamage,
NumberOfFloorsWithSignificantDamage,
NumberOfFloorsWithHeavyDamage,
`Number of floors with extreme damage` AS number_of_floors_with_extreme_damage,
`Detectors Present` AS detectors_present,
`Detector Type` AS detector_type,
`Detector Operation` AS detector_operation,
`Detector Effectiveness` AS detector_effectiveness,
`Detector Failure Reason` AS detector_failure_reason,
`Automatic Extinguishing System Present` AS automatic_extinguishing_system_present,
`Automatic Extinguishing Sytem Type` AS automatic_extinguishing_system_type,
`Automatic Extinguishing Sytem Perfomance` AS automatic_extinguishing_system_perfomance,
`Automatic Extinguishing Sytem Failure Reason` AS automatic_extinguishing_system_failure_reason,
NumberOfSprinklerHeadsOperating,
`Supervisor District` AS supervisor_district,
`Neighborhood  District` AS neighborhood_district,
Location
FROM fire_incidents;


-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Delta table

-- COMMAND ----------

CREATE OR REPLACE TABLE fire_incidents_delta
USING DELTA
LOCATION 'dbfs:/FileStore/tables/sfdatasets/stage1_spark/sffireincidents'
AS
SELECT * FROM fire_incidents_clean;

-- COMMAND ----------

DESCRIBE fire_incidents_delta;

-- COMMAND ----------


SELECT COUNT(*) FROM fire_incidents_delta;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC # ANALYTICS QUERIES

-- COMMAND ----------

-- MAGIC %md
-- MAGIC

-- COMMAND ----------

SELECT
CallType,
AVG(Delay) AS avg_delay
FROM fire_calls_delta
GROUP BY CallType
ORDER BY avg_delay DESC;


-- COMMAND ----------

SELECT
MONTH(CallDate) AS month,
COUNT(*) AS total_calls
FROM fire_calls_delta
GROUP BY MONTH(CallDate)
ORDER BY month;


-- COMMAND ----------

SELECT
CallType,
COUNT(*) AS total_calls
FROM fire_calls_delta
GROUP BY CallType
ORDER BY total_calls DESC
LIMIT 10;


-- COMMAND ----------

SELECT
Neighborhood,
SUM(CASE WHEN CallType = 'Medical Incident' THEN 1 ELSE 0 END) AS medical_incidents,
SUM(CASE WHEN CallType = 'Structure Fire' THEN 1 ELSE 0 END) AS structure_fires
FROM fire_calls_delta
GROUP BY Neighborhood
ORDER BY Neighborhood;


-- COMMAND ----------

SELECT
CallType,
AVG(Delay) AS avg_response_time
FROM fire_calls_delta
GROUP BY CallType
ORDER BY avg_response_time DESC;


-- COMMAND ----------

SELECT
CallType,
COUNT(*) AS total_incidents
FROM fire_calls_delta
GROUP BY CallType
ORDER BY total_incidents DESC;


-- COMMAND ----------

SELECT
MONTH(CallDate) AS month,
COUNT(*) AS total_calls
FROM fire_calls_delta
WHERE YEAR(CallDate) = 2002
GROUP BY MONTH(CallDate)
ORDER BY total_calls DESC
LIMIT 1;


-- COMMAND ----------

SELECT
COUNT(*) AS same_priority_calls
FROM fire_calls_delta
WHERE OriginalPriority = FinalPriority;


-- COMMAND ----------

SELECT
COUNT(*) AS calls_with_delay_gt_4
FROM fire_calls_delta
WHERE Delay > 4.0;


-- COMMAND ----------

SELECT
AVG(Delay) AS avg_delay_priority_1
FROM fire_calls_delta
WHERE OriginalPriority = '1';



-- COMMAND ----------

SELECT
COUNT(*) AS bernal_heights_calls
FROM fire_calls_delta
WHERE Neighborhood = 'Bernal Heights';


-- COMMAND ----------

SELECT
COUNT(*) AS medical_incidents_november
FROM fire_calls_delta
WHERE CallType = 'Medical Incident'
AND MONTH(CallDate) = 11;


-- COMMAND ----------

SELECT
COUNT(*) AS alarms_unit_91_november
FROM fire_calls_delta
WHERE UnitID = '91'
AND MONTH(CallDate) = 11;


-- COMMAND ----------

SELECT
SUM(NumAlarms) AS total_alarms_march
FROM fire_calls_delta
WHERE MONTH(CallDate) = 3;


-- COMMAND ----------

SELECT
SUM(NumAlarms) AS total_alarms_zip_94104
FROM fire_calls_delta
WHERE Zipcode = 94104;
