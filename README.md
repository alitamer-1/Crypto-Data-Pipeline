# Real-Time Crypto Data Engineering Pipeline

This project demonstrates an **end-to-end real-time data engineering pipeline**. It fetches live Bitcoin price data from the Binance API, streams it through **Apache Kafka**, persists it into a **PostgreSQL** database using **SQLAlchemy 2.0 (ORM)**, and visualizes the results on a live **Streamlit** dashboard.

## 🏗️ Architecture
The system is built with a modular architecture, fully containerized using **Docker**:

1.  **Data Source:** Binance Public API (Live BTC/USDT Ticker).
2.  **Ingestion (Producer):** A Python script that polls the API and produces JSON messages to Kafka.
3.  **Message Broker:** Apache Kafka (managed via Zookeeper) ensures decoupling and fault-tolerant streaming.
4.  **Storage (Consumer):** A Python consumer that reads from Kafka and uses **SQLAlchemy 2.0 Mapped Classes** to store data in PostgreSQL.
5.  **Visualization:** A Streamlit dashboard that provides real-time monitoring and price trend analysis.

## 🛠️ Tech Stack
* **Language:** Python 3.13+
* **Streaming:** Apache Kafka & Zookeeper
* **Database:** PostgreSQL 15
* **ORM:** SQLAlchemy 2.0 (Modern Mapped API)
* **Containerization:** Docker & Docker Compose
* **Visualization:** Streamlit & Plotly
* **Security:** `python-dotenv` for environment variables

## 🚀 How to Run

Follow these steps to get the pipeline up and running on your local machine.

### 1. Environment Configuration
Create a `.env` file in the root directory to store your credentials securely. This prevents sensitive data from being pushed to version control:
```text
DATABASE_URL=postgresql://postgres:password123@127.0.0.1:5432/crypto_db
BINANCE_API_URL=[https://api.binance.com/api/v3/ticker/price?symbol=BTCUSDT](https://api.binance.com/api/v3/ticker/price?symbol=BTCUSDT)
KAFKA_BROKER=127.0.0.1:9092
```

> **Note:** Ensure your `.env` file is added to your `.gitignore`.

### 2. Setup Infrastructure
Start the Kafka, Zookeeper, and PostgreSQL services using Docker:

```bash
docker compose up -d
```
*(If using a local PostgreSQL installation instead of Docker, ensure port 5432 is free and manually create the `crypto_db` database.)*

### 3. Install Dependencies
Install the required libraries using the provided requirements file:

```bash
pip install -r requirements.txt
```

### 4. Execution Order
Open three separate terminals (or a split terminal view) and run the scripts in the following order:

**Terminal 1: Start Data Ingestion (Producer)**
```bash
python3 scripts/producer.py
```

**Terminal 2: Start Data Processing (Consumer)**
```bash
python3 scripts/consumer.py
```

**Terminal 3: Launch Visualization (Dashboard)**
```bash
streamlit run app/dashboard.py
```