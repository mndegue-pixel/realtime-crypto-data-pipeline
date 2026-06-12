# Real-Time Crypto Data Pipeline: Binance to Snowflake via Kafka & dbt

## 📌 Project Overview

This project builds an end-to-end event-driven data pipeline that ingests real-time cryptocurrency trade transactions from the Binance WebSocket API, streams them through an Apache Kafka cluster, stores them in a Snowflake Cloud Data Warehouse (Bronze Layer), and productionalizes SQL transformations using dbt Core (Silver Layer).

## 🏗️ Architecture Diagram

[Binance API] ──(WebSockets)──► [Kafka Producer] ──► [Kafka Topic] ──► [Kafka Consumer (Docker)] ──► [Snowflake Bronze (Raw JSON)] ──(dbt transformation)──► [Snowflake Silver (Cleaned View)]



## 🛠️ Tech Stack * **Ingestion & Streaming:** Python (WebSockets), Apache Kafka, Docker, Docker Compose * **Data Warehouse:** Snowflake * **Data Transformation & Industrialization:** dbt Core (Data Build Tool) * **Environment:** Cursor, PowerShell, HP ProBook



## 📂 Project Structure  **`/app` *: Python connection scripts for the real-time API, Producer, and Consumer.*  `/dbt_crypto` : dbt project containing models, clean relational schemas, and compilation targets for Snowflake. * `docker-compose.yml` : Multi-container Docker configuration for the Kafka cluster broker and Zookeeper infrastructure.

## 🚀 How to Run 1. **Launch Infrastructure:** `docker-compose up -d` 2. **Run Streaming Pipeline:** Start the Python producer and consumer in the `/app` folder. 3. **Run Analytics Engineering Layer:** Execute `dbt run --profiles-dir .` inside the `dbt_crypto` folder to deploy the transformations.