# Databricks notebook source
# MAGIC %md
# MAGIC # Data Processing using Databricks Auto Loader and Structured Streaming

# COMMAND ----------

from pyspark.sql.types import *
fire_schema = StructType([StructField('CallNumber', IntegerType(), True),
                     StructField('UnitID', StringType(), True),
                     StructField('IncidentNumber', IntegerType(), True),
                     StructField('CallType', StringType(), True),                  
                     StructField('CallDate', StringType(), True),      
                     StructField('WatchDate', StringType(), True),
                     StructField('CallFinalDisposition', StringType(), True),
                     StructField('AvailableDtTm', StringType(), True),
                     StructField('Address', StringType(), True),       
                     StructField('City', StringType(), True),       
                     StructField('Zipcode', IntegerType(), True),       
                     StructField('Battalion', StringType(), True),                 
                     StructField('StationArea', StringType(), True),       
                     StructField('Box', StringType(), True),       
                     StructField('OriginalPriority', StringType(), True),       
                     StructField('Priority', StringType(), True),       
                     StructField('FinalPriority', IntegerType(), True),       
                     StructField('ALSUnit', BooleanType(), True),       
                     StructField('CallTypeGroup', StringType(), True),
                     StructField('NumAlarms', IntegerType(), True),
                     StructField('UnitType', StringType(), True),
                     StructField('UnitSequenceInCallDispatch', IntegerType(), True),
                     StructField('FirePreventionDistrict', StringType(), True),
                     StructField('SupervisorDistrict', StringType(), True),
                     StructField('Neighborhood', StringType(), True),
                     StructField('Location', StringType(), True),
                     StructField('RowID', StringType(), True),
                     StructField('Delay', FloatType(), True)])

# COMMAND ----------

Fire_Calls_Streaming_DF = spark.readStream.format("cloudFiles").option("cloudFiles.format","csv").option("cloudFiles.schemaLocation","/FileStore/tables/sf_fire_calls_data/checkpointdir").schema(fire_schema) .load("dbfs:/FileStore/tables/sfdatasets/landing/sffirecalls")

# COMMAND ----------

Fire_Calls_Streaming_DF.writeStream.option("checkpointLocation","dbfs:/FileStore/tables/sfdatasets/streaming/sffirecalls/landing/checkpoint").option("mergeSchema","true").table("fire_calls_str_delta")

# COMMAND ----------

# MAGIC %sql
# MAGIC select count(*) from fire_calls_str_delta

# COMMAND ----------

from pyspark.sql.types import *

fire_incident_schema = StructType([StructField('IncidentNumber', IntegerType(), True),
						StructField('ExposureNumber', IntegerType(), True),
						StructField('Address', StringType(), True),
						StructField('IncidentDate', DateType(), True),
						StructField('CallNumber', IntegerType(), True),
						StructField('AlarmDtTm', StringType(), True),
						StructField('ArrivalDtTm', StringType(), True),
						StructField('CloseDtTm', StringType(), True),
						StructField('City', StringType(), True),
						StructField('Zipcode', IntegerType(), True),
						StructField('Battalion', StringType(), True),
						StructField('StationArea', IntegerType(), True),
						StructField('Box', StringType(), True),
						StructField('SuppressionUnits', IntegerType(), True),
						StructField('SuppressionPersonnel', IntegerType(), True),
						StructField('EMSUnits', IntegerType(), True),
						StructField('EMSPersonnel', IntegerType(), True),
						StructField('OtherUnits', IntegerType(), True),
						StructField('OtherPersonnel', IntegerType(), True),
						StructField('FirstUnitOnScene', StringType(), True),
						StructField('EstimatedPropertyLoss', IntegerType(), True),
						StructField('EstimatedContentsLoss', IntegerType(), True),
						StructField('FireFatalities', IntegerType(), True),
						StructField('FireInjuries', IntegerType(), True),
						StructField('CivilianFatalities', IntegerType(), True),
						StructField('CivilianInjuries', IntegerType(), True),
						StructField('NumberofAlarms', StringType(), True),
						StructField('PrimarySituation', StringType(), True),
						StructField('MutualAid', StringType(), True),
						StructField('ActionTakenPrimary', StringType(), True),
						StructField('ActionTakenSecondary', StringType(), True),
						StructField('ActionTakenOther', StringType(), True),
						StructField('DetectorAlertedOccupants', StringType(), True),
						StructField('PropertyUse', StringType(), True),
						StructField('AreaofFireOrigin', StringType(), True),
						StructField('IgnitionCause', StringType(), True),
						StructField('IgnitionFactorPrimary', StringType(), True),
						StructField('IgnitionFactorSecondary', StringType(), True),
						StructField('HeatSource', StringType(), True),
						StructField('ItemFirstIgnited', StringType(), True),
						StructField('HumanFactorsAssociatedwithIgnition', StringType(), True),
						StructField('StructureType', StringType(), True),
						StructField('StructureStatus', StringType(), True),
						StructField('FloorofFireOrigin', IntegerType(), True),
						StructField('FireSpread', StringType(), True),
						StructField('NoFlameSpead', StringType(), True),
						StructField('NumberOfFloorsWithMinimumDamage', IntegerType(), True),
						StructField('NumberOfFloorsWithSignificantDamage', IntegerType(), True),
						StructField('NumberOfFloorsWithHeavyDamage', IntegerType(), True),
						StructField('NumberOfFloorsWithExtremeDamage', StringType(), True),
						StructField('DetectorsPresent', StringType(), True),
						StructField('DetectorType', StringType(), True),
						StructField('DetectorOperation', StringType(), True),
						StructField('DetectorEffectiveness', StringType(), True),
						StructField('DetectorFailureReason', StringType(), True),
						StructField('AutomaticExtinguishingSystemPresent', StringType(), True),
						StructField('AutomaticExtinguishingSytemType', StringType(), True),
						StructField('AutomaticExtinguishingSytemPerfomance', StringType(), True),
						StructField('AutomaticExtinguishingSytemFailureReason', StringType(), True),
						StructField('NumberofSprinklerHeadsOperating', IntegerType(), True),
						StructField('SupervisorDistrict', StringType(), True),
						StructField('NeighborhoodDistrict', StringType(), True),
						StructField('Location', StringType(), True)])

# COMMAND ----------

Fire_Incidents_Streaming_DF = spark.readStream.format("cloudFiles").option("cloudFiles.format","csv").option("cloudFiles.schemaLocation","/FileStore/tables/sf_fire_incidents_data/schema").schema(fire_incident_schema).load("dbfs:/FileStore/tables/sfdatasets/landing/sffireincidents")

# COMMAND ----------

Fire_Incidents_Streaming_DF.writeStream.option("checkpointLocation","/FileStore/tables/sf_fire_incidents_data/checkpoint").option("mergeSchema","true").table("fire_incidents_str_delta")

# COMMAND ----------

# MAGIC %sql
# MAGIC select count(*) from fire_incidents_Str_delta

# COMMAND ----------

# MAGIC %sql
# MAGIC describe extended fire_incidents_str_delta

# COMMAND ----------

# MAGIC %md
# MAGIC # Problem Statement 1:
# MAGIC
# MAGIC ## Update report with incremental count of Fire Calls on Different Call Type from firecalls datasets.

# COMMAND ----------

# MAGIC %fs ls dbfs:/FileStore/tables/sfdatasets/landing/sffirecalls

# COMMAND ----------

from pyspark.sql import SparkSession
from pyspark.sql.functions import explode
from pyspark.sql.functions import split
from pyspark.sql.types import *
from pyspark.sql.functions import *

# COMMAND ----------

Fire_Calls_Streaming_DF.printSchema()

# COMMAND ----------

Fire_Calls_Streaming_DF.isStreaming

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from fire_calls_str_delta
# MAGIC limit 50

# COMMAND ----------

# MAGIC %sql
# MAGIC select calltype, count(*) as Total_Count
# MAGIC from fire_calls_str_delta
# MAGIC group by calltype

# COMMAND ----------

# MAGIC %md
# MAGIC # Problem Statement 2:
# MAGIC
# MAGIC ## Following previous example, create separate notebook to get updated report with incremental Average Delay per call type per City from firecalls datasets.  

# COMMAND ----------

# MAGIC %sql
# MAGIC select calltype,city,avg(delay) as Avg_Delay
# MAGIC from fire_calls_str_delta
# MAGIC group by calltype,city

# COMMAND ----------

# MAGIC %md
# MAGIC # Problem Statement 3:
# MAGIC
# MAGIC ## Following previous example, create separate notebook to get updated report  with incremental count of Fire Calls on different Call Type from different City from firecalls datasets .

# COMMAND ----------

# MAGIC %sql
# MAGIC select calltype,city,count(*) as Total_Count
# MAGIC from fire_calls_str_delta
# MAGIC group by calltype,city

# COMMAND ----------

sqm = spark.streams
[q.name for q in sqm.active]
