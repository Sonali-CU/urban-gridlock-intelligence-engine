# 🚕 Urban Gridlock Intelligence Engine

**Scalable Big Data Medallion Lakehouse (Apache Spark & Hive) analyzing 174.69M+ urban transit records to pinpoint rush-hour congestion bottlenecks and optimize fleet demand.**

[![Apache Spark](https://shields.io)](https://apache.org)
[![Apache Hive](https://shields.io)](https://apache.org)
[![Java](https://shields.io)](https://openjdk.org)
[![Dataset Scale](https://shields.io)](https://nyc.gov)

---

##  Project Overview
Metropolitan transit networks generate tens of millions of telemetry records every month. Processing multi-year archives on single-node tools (such as Pandas) fails due to memory bottlenecks, cross-year schema drift, and millions of corrupted meter records.

This project implements an end-to-end **Three-Tier Medallion Lakehouse Architecture** (`HDFS Bronze` → `Apache Spark Silver` → `Apache Hive Gold`) across **5 full years (2020–2024)** of New York City Yellow Taxi telemetry (**174,689,444 raw records** across 60 monthly Parquet files) without relying on single-node Python data processing.

---

##  System Architecture

```text
┌─────────────────────────┐     ┌─────────────────────────┐     ┌─────────────────────────┐     ┌─────────────────────────┐
│    DATA SOURCES         │     │  HDFS BRONZE LAYER      │     │  APACHE SPARK SILVER    │     │  APACHE HIVE GOLD       │
│                         │     │                         │     │                         │     │                         │
│ • NYC TLC Yellow Taxi   │────▶│ • 60 Parquet Files      │────▶│ • Java 17 JVM Executors │────▶│ • 40 Year × Borough     │
│   (2020–2024, 60 files) │     │   (2.7 GB Compressed)   │     │ • Cross-Year Schema     │     │   Parquet Partitions    │
│ • Taxi Zone Lookup CSV  │     │ • 174,689,444 Raw Rows  │     │   Normalization         │     │ • Hive Metastore SQL    │
│   (265 NYC Zones)       │     │ • Immutable Landing     │     │ • Broadcast Hash Join   │     │ • HiveQL + LAG() KPIs   │
└─────────────────────────┘     └─────────────────────────┘     └─────────────────────────┘     └─────────────────────────┘
```

### Key Big Data Engineering Optimizations
* **Zero Single-Node Processing:** All data ingestion, cleansing, joins, and aggregations run inside Apache Spark JVM executors and Apache Hive—never Pandas.
* **Cross-Year Schema Evolution:** Normalizes `INT32` vs. `INT64` and `DOUBLE` vs. `LONG` type mismatches across 2020–2024 Parquet files before distributed `unionAll`.
* **Zero-Shuffle Broadcast Hash Joins:** Replicates the 265-row Taxi Zone lookup table to executor RAM (`F.broadcast()`), eliminating multi-million-row network shuffles.
* **Multi-Level Hive Partition Pruning:** Persists 169.14M curated records into **40 physical partitions** (`pickup_year` × `pickup_borough`), cutting analytical query latency by **44.3x**.

---

## 📊 Key Empirical Results (174.69M Rows)

### 1. Data Quality Audit & Storage Benchmark

| Metric / Benchmark | Result | Engineering Impact |
| :--- | :--- | :--- |
| **Raw Telemetry Ingested** | `174,689,444` rows | 60 monthly Parquet partitions (2.7 GB compressed) |
| **Corrupt Sensor Noise Purged** | `5,546,609` rows (**3.18%**) | Filtered negative fares, `<=0.1` mi rides, `>80` mph glitches |
| **Curated Hive Warehouse** | `169,142,835` rows | Stored across 40 Year × Borough Parquet partitions |
| **Unpartitioned 60-File Raw Scan** | `133.959 seconds` | Full scan across 5 years for Dec 2024 JFK Airport query |
| **Hive Multi-Partition Query** | **`3.026 seconds` (44.3x faster)** | Skipped 39/40 directories via Hive Partition Pruning |

### 2. Urban Mobility & Gridlock Insights
* **Post-Pandemic Recovery (`HiveQL LAG()`):** Annual trips rebounded from **24.03M (2020)** to **39.45M (2024)** (+64.2%), while gross revenue grew **2.57x** from **\$437.96M** to **\$1,128.65M**.
* **Evening Rush-Hour Bottlenecks (4 PM – 7 PM):** `Midtown Center → Times Sq/Theatre District` logged **72,290 rush-hour trips** averaging just **4.92 mph** (10.9 mins for 0.76 miles).
* **Borough Supply-Demand Imbalance:** **Manhattan** accounts for **89.8%** of total pickups (`151.93M` trips at `$20.36` avg fare), while **Queens** (JFK & LaGuardia) averages **`$62.80` per ride**—3.08x higher.

---

## 📂 Repository Structure
```text
urban-gridlock-intelligence-engine/
├── Urban_Gridlock_Intelligence_Engine.ipynb   # Complete PySpark & HiveQL Google Colab notebook
├── assets/                                    # 300-DPI analytical visualizations & architecture diagram
│   ├── Figure_4_1_5Yr_Recovery_Trends.png
│   ├── Figure_4_2_Hourly_Speed_vs_Demand.png
│   ├── Figure_4_3_Borough_Demand.png
│   └── Figure_4_4_Hive_Benchmark.png
└── README.md                                  # Project architecture & benchmark documentation
```

---

## 🔗 Official Dataset Sources
* **NYC Taxi & Limousine Commission (TLC) Trip Record Data Portal:**  
  [https://nyc.gov](https://nyc.gov)
* **Taxi Zone Lookup Dimension Table (CSV):**  
  [https://cloudfront.net](https://cloudfront.net)
* **Yellow Taxi Trip Records (2020–2024 Monthly Parquet Archives):**  
  `https://cloudfront.net_<YYYY>-<MM>.parquet`

