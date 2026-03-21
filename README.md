# Databricks Data Engineering Pipeline – Fire Incidents Case Study

Built an end-to-end data engineering pipeline using Databricks, covering batch processing, real-time streaming, and pipeline orchestration.

---

## 📌 Project Overview

This project demonstrates how to design and implement scalable data pipelines using Databricks.

It includes:
- Batch processing using Delta Tables  
- Real-time data ingestion using Auto Loader  
- Pipeline orchestration using Delta Live Tables (DLT)  

---

## ❓ Problem Statement

Organizations receive large volumes of data from multiple sources (e.g., fire call logs and incident reports).  

Traditional systems struggle to:
- Handle real-time data ingestion  
- Maintain data consistency  
- Scale efficiently  

👉 This project solves these challenges using modern data engineering tools.

---

## 🎯 Objective

- Build a scalable data pipeline for fire incident datasets  
- Enable real-time ingestion and processing  
- Store data in a reliable format for analytics  
- Ensure fault tolerance and consistency  

---

## ⚙️ Architecture

Landing → Streaming Ingestion → Transformation → Delta Tables → Analytics

- Data is ingested from DBFS landing zone  
- Auto Loader processes incoming files incrementally  
- Data is transformed using PySpark and SQL  
- Stored in Delta Lake tables for analysis  

---

## 🚀 Implementation Details

### 🔹 1. Batch Processing (Delta Tables)
- Cleaned and transformed raw datasets  
- Created structured Delta tables  
- Performed aggregations and queries  

---

### 🔹 2. Streaming Pipeline (Auto Loader + PySpark)
- Used Auto Loader (`cloudFiles`) for incremental ingestion  
- Implemented Structured Streaming using PySpark  
- Applied schema handling and data validation  
- Configured checkpointing for fault tolerance  

---

### 🔹 3. Delta Live Tables (DLT)
- Built automated data pipeline  
- Managed transformations declaratively  
- Ensured data quality and pipeline reliability  

---

## 📁 Project Structure

    databricks-fire-incidents-pipeline/
    │
    ├── README.md
    │
    ├── notebooks/
    │   ├── simple_deltatables.html
    │   ├── medium_autoloader.html
    │   ├── complex_dlt.html
    │
    ├── src/
        ├── streaming_pipeline.py
        ├── delta_tables.sql
        ├── dlt_pipeline.sql
---

## 📁 Source Code

- **streaming_pipeline.py**  
  → PySpark Structured Streaming implementation  

- **delta_tables.sql**  
  → Batch processing and Delta table transformations  

- **dlt_pipeline.sql**  
  → Delta Live Tables pipeline  

---

## ⚙️ Technologies Used

- Databricks  
- PySpark  
- Delta Lake  
- Auto Loader (cloudFiles)  
- SQL  

---

## 🧠 Key Learnings

- Implemented real-time data ingestion using Auto Loader  
- Understood schema handling and data standardization  
- Worked with Delta Lake for scalable storage  
- Learned importance of checkpointing in streaming pipelines  
- Debugged real-world issues in data ingestion and transformation  

---

## 📌 Note

To view notebooks properly, download the HTML files and open them in a browser.

---

## 📈 Outcome

Successfully built a scalable and fault-tolerant data pipeline capable of handling both batch and streaming data using Databricks.
