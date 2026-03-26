# Architecture Overview

## Overview

This is a **weather event detection pipeline** built on **PySpark** that ingests KNMI (Royal Dutch Meteorological Institute) hourly/10-minute weather data from Blob Storage and identifies historical **heatwaves** and **coldwaves** for the De Bilt weather station in the Netherlands. It is structured around the **Medallion Architecture** — a widely-used data engineering pattern.

---

## Architecture: The Medallion Pattern

The folder structure directly maps to a three-tier data quality model:

Bronze  →  Raw ingestion (just get the data in)
Silver  →  Cleaned & filtered (make it trustworthy)
Gold    →  Business logic (make it useful)


This separation is a core data engineering principle. Each layer has one responsibility, which makes the pipeline easier to test, debug, and extend. You can swap out the bronze layer (e.g. change the data source) without touching the detection logic in gold.

---

## Data Flow


Azure Blob (.tgz)
       ↓
[Bronze] Stream & filter archive → parse fixed-width → write CSVs to temp dir
       ↓
[Silver] Spark reads CSVs → filter to De Bilt → parse dates → cast temperatures
       ↓
[Gold]  Aggregate to daily max/min → gaps-and-islands detection → format output
       ↓
CLI output: table of wave events


---

## PySpark use

Spark processes data as **distributed columns, not rows**. This has a direct consequence for how every function in Silver and Gold is written:

## Why is Data streamed

### What streaming means here

`requests` is used in streaming mode — the HTTP response body is piped directly into `tarfile` without downloading the file to disk first. The archive is read as a sequential byte stream.

The KNMI archive is one large `.tgz` file containing monthly data. Loading it entirely into memory before processing would require buffering potentially gigabytes of data. Streaming processes each tar member as it arrives, keeping memory usage constant regardless of archive size.

Exampel of how the stream handles requested months.

Request months: 200307, 200308 only

Stream reads:   1951-01 skip → 1951-02 skip → ... → 2003-07 extract → 2003-08 extract → ...continues

## Docker

### What the image contains

python:3.11-slim          
OpenJDK 21               
PySpark 3.5.1             
JAVA_HOME set correctly 

### The platform.system() check

The `HADOOP_HOME` environment variable setup in `heatwave.py` and `conftest.py` is wrapped in a platform check:
```python
if platform.system() == "Windows":
    os.environ["HADOOP_HOME"] = r"C:\hadoop"
    os.environ["PATH"] = r"C:\hadoop\bin;" + os.environ.get("PATH", "")
