# 🚆 Hamburg Train Delay & Weather Analysis

## 📌 Project Overview

This project analyzes train delay performance at Hamburg Central Station and investigates how weather conditions impact train delays. The solution was built using Databricks, Spark SQL, and the Medallion Architecture (Bronze → Silver → Gold).

The project combines historical train timetable data with weather observations to generate business insights and interactive dashboards.

---

## 🎯 Business Objectives

### Dashboard 1: Train Delay Performance Analysis
- Analyze overall train delay performance.
- Measure average delay and cancellation rates.
- Identify delay patterns by hour of day.
- Compare train performance before and after historical timetable integration.
- Analyze delays across train categories.

### Dashboard 2: Weather Impact on Delays
- Measure the effect of weather conditions on train delays.
- Compare delay performance during dry and rainy conditions.
- Analyze temperature and rainfall impacts.
- Quantify delay increase caused by weather events.

---

## 🏗️ Architecture

The project follows the Medallion Architecture:

```text
Weather API -------------------┐
                               │
                               ▼
                         BRONZE LAYER
                  (Raw Ingestion Tables)
                               │
                               ▼
                         SILVER LAYER
                 (Cleaned & Joined Data)
                               │
                               ▼
                          GOLD LAYER
                 (Business Aggregations)
                               │
                               ▼
                          DASHBOARDS
```

---

## 🛠️ Technologies Used

- Databricks Free Edition
- Apache Spark SQL
- Delta Tables
- Databricks Dashboards
- Git & GitHub
- Weather API
- Medallion Architecture

---

## 📂 Data Sources

### Train Timetable Data
- Hamburg railway timetable records
- Historical train event information
- Arrival and departure schedules

### Weather Data
- Temperature
- Rainfall
- Weather conditions (Dry, Light Rain, Rainy)

---

# 📊 Dashboard 1: Train Delay Performance

### Key Metrics
- Total Train Events: **1.03 Million**
- Average Delay: **3.73 Minutes**
- On-Time Rate (≤ 5 Minutes): **83.75%**
- Cancellation Rate: **3.97%**

### Visualizations
- KPI Summary Cards
- Delay by Hour of Day
- Monthly Delay Trend
- Delay by Train Category
- Historical Load Comparison

### Key Insights
- Most trains arrive within 5 minutes of schedule.
- Delay patterns vary throughout the day.
- Historical timetable integration increased available records by **488,329%**.
- Certain train categories experience significantly higher delays.

---

# 🌦️ Dashboard 2: Weather Impact on Delays

### Key Metrics
- Average Temperature: **11.7°C**
- Average Rainfall: **0.09 mm**
- Average Delay During Rain: **4.14 Minutes**
- Average Delay During Dry Conditions: **3.70 Minutes**

### Visualizations
- Average Delay by Weather Condition
- Weather Impact on Delays (%)
- Temperature Impact on Delays
- Rainfall Impact on Delays

### Key Insights
- Rainy weather increases average delays by approximately **11.9%**.
- Light rain increases delays by approximately **5.7%**.
- Higher temperatures are associated with slightly increased delays.
- Heavy rainfall events show noticeable delay spikes.

---

## 📈 Data Pipeline

### Bronze Layer
Raw data ingestion:
- Train timetable records
- Historical timetable records
- Weather API data

### Silver Layer
Data cleansing and transformations:
- Standardized timestamps
- Delay calculations
- Weather condition categorization
- Train-weather joins

### Gold Layer
Business-ready aggregations:
- Delay KPIs
- Weather impact metrics
- Trend analysis datasets
- Dashboard reporting tables

---

## 📷 Dashboard Screenshots

### Train Delay Performance Dashboard

![Train Dashboard](screenshots/train_delay_dashboard.png)

### Weather Impact Dashboard

![Weather Dashboard](screenshots/weather_dashboard.png)

---

## 📁 Repository Structure

```text
hamburg-train-delay-weather-analysis/
│
├── README.md
│
├── screenshots/
│   ├── train_delay_dashboard.png
│   └── weather_dashboard.png
│
├── sql/
│   ├── bronze_layer.sql
│   ├── silver_layer.sql
│   ├── gold_layer.sql
│   └── dashboard_queries.sql
│
├── architecture/
│   └── medallion_architecture.png
│
└── docs/
    └── project_report.pdf
```

---

## 🚀 Future Improvements

- Real-time train delay monitoring
- Live weather streaming integration
- Predictive delay forecasting using Machine Learning
- Route-level performance analysis
- Interactive filtering by station and train category

---

## 👨‍💻 Author

**Vaishnavi Gopinath**

Data Engineering Project built using Databricks and Spark SQL.

---

## ⭐ Project Outcome

This project demonstrates:

- End-to-end Data Engineering workflow
- Medallion Architecture implementation
- Data ingestion and transformation
- Business KPI development
- Dashboard design and storytelling
- Data-driven decision making