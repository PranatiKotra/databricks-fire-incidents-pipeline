# Real-Time Data Ingestion using Databricks Auto Loader

This project demonstrates a real-time data ingestion pipeline built using Databricks Auto Loader.

## 📌 Overview
- Ingested fire calls and fire incidents datasets from DBFS landing zone
- Used Auto Loader (cloudFiles) for streaming ingestion
- Processed data using PySpark Structured Streaming
- Stored data in Delta Lake tables
- Implemented checkpointing for fault tolerance

## ⚙️ Tech Stack
- Databricks
- PySpark
- Delta Lake
- Auto Loader
- SQL

## 📂 Project Files
- Medium_CaseStudy_Streaming_Autoloader.html → Streaming pipeline implementation
- Simple_CaseStudy_deltatables.html → Batch processing using Delta tables

## 🚀 Key Features
- Real-time streaming ingestion
- Schema handling and data transformation
- Delta Lake storage with ACID properties
- Fault-tolerant pipeline using checkpointing
