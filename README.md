# Real-time Stock Data Pipeline

This project implements a real-time data pipeline using Python, Kafka, PySpark, PostgreSQL, and Streamlit.

## Architecture
1. **Producer**: Fetches live stock prices using `yfinance` (fallback to mock data) and pushes them to a Kafka topic every 5 seconds.
2. **Processor**: A PySpark structured streaming job that consumes from Kafka, calculates the moving average, and writes the results to PostgreSQL.
3. **Dashboard**: A Streamlit web application that reads from PostgreSQL and dynamically updates a live chart every 3 seconds.

## Prerequisites
- Docker
- Docker Compose

## Startup Instructions

1. Clone or navigate to the project directory:
   ```bash
   cd stock-pipeline
   ```

2. Start the pipeline using Docker Compose:
   ```bash
   docker-compose up --build -d
   ```
   This will spin up Zookeeper, Kafka, PostgreSQL, the producer, PySpark processor, and the Streamlit dashboard. Note: The processor may take a little while to download Spark dependencies on the first run.

3. Access the Dashboard:
   Open your browser and navigate to: [http://localhost:8501](http://localhost:8501)

4. To view the logs of any service:
   ```bash
   docker-compose logs -f <service_name>
   # e.g., docker-compose logs -f processor
   ```

5. To stop the pipeline:
   ```bash
   docker-compose down
   ```
