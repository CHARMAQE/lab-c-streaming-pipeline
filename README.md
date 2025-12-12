# Lab C: Real-Time Streaming Pipeline with Kafka, Spark, and Grafana

## 📋 Overview

This project implements a real-time streaming analytics pipeline that:
- Produces order events to **Kafka** using Python producers
- Consumes and aggregates events using **Spark Structured Streaming**
- Pushes KPIs to **Grafana Loki** for real-time monitoring
- Visualizes metrics in **Grafana** dashboards

## 🏗️ Architecture

```
Orders Producer → Kafka → Spark Streaming → Loki → Grafana
```

**Components:**
- **Kafka**: Message broker for order events
- **Spark**: Stream processing and KPI aggregation
- **Loki**: Log aggregation system
- **Grafana**: Real-time visualization dashboard

## 🚀 Quick Start

### Prerequisites
- Docker & Docker Compose
- Python 3.8+
- 8GB RAM minimum

### 1. Start Infrastructure

```bash
docker compose up -d
```

**Services started:**
- Zookeeper: `localhost:2181`
- Kafka: `localhost:9092`
- Spark Master: `localhost:8080`
- Spark Worker: `localhost:8081`
- Grafana: `localhost:3000`
- Loki: `localhost:3100`

### 2. Install Python Dependencies

```bash
pip install kafka-python
```

### 3. Run the Producer

```bash
python producers/orders_producer.py
```

This sends order events to Kafka at 0.5s intervals.

### 4. Submit Spark Streaming Job

```bash
docker exec -it spark-submit /opt/spark-apps/submit.sh
```

Or run directly:
```bash
docker exec -it spark-submit /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1 \
  /opt/spark-apps/streaming.py
```

### 5. Access Grafana

1. Open http://localhost:3000
2. Login: `admin` / `admin`
3. Go to **Explore** → Select **Loki**
4. Query: `{job="kpi_stream"} | json`

## 📊 Grafana Dashboard Setup

### Panel 1: Orders per Product (Time Series)
```logql
sum by (product_id) (
  sum_over_time((
    {job="kpi_stream"}
    | json
    | label_format product_id="{{.product_id}}"
    | unwrap order_count
  )[1m])
)
```

### Panel 2: Total Orders (Last 5 Minutes)
```logql
sum_over_time((
  {job="kpi_stream"} | json | unwrap order_count
)[5m])
```

### Panel 3: Top Product (Highest Order Count)
```logql
topk(1,
  sum by (product_id) (
    sum_over_time((
      {job="kpi_stream"}
      | json
      | label_format product_id="{{.product_id}}"
      | unwrap order_count
    )[5m])
  )
)
```

## 🗂️ Project Structure

```
labC_TODO/
├── docker-compose.yml          # Infrastructure orchestration
├── producers/
│   └── orders_producer.py      # Kafka event producer
├── spark/
│   ├── Dockerfile              # Spark container image
│   └── apps/
│       ├── streaming.py        # Main Spark streaming application
│       └── submit.sh           # Spark job submission script
├── data/
│   └── checkpoints/            # Spark checkpoints (gitignored)
└── README.md
```

## 🔧 Configuration

### Kafka Topics
- **Topic**: `orders`
- **Partitions**: 1
- **Replication**: 1

### Spark Configuration
- **Master**: `spark://spark-master:7077`
- **Checkpoint**: `/chk/kpis_loki`
- **Output Mode**: `update`
- **Trigger**: `processingTime='5 seconds'`

### Order Event Schema
```json
{
  "order_id": "O123456",
  "user_id": "U01",
  "product_id": "P03",
  "amount": 145.50,
  "currency": "MAD",
  "ts": "2025-12-12T14:30:45"
}
```

## 📈 KPIs Computed

1. **Orders per Product**: Count of orders grouped by `product_id`
2. **Average Order Amount**: Mean transaction value per product
3. **Total Revenue**: Sum of amounts per product

## 🐛 Troubleshooting

### Spark job fails with "ModuleNotFoundError: No module named 'requests'"
```bash
docker exec -it spark-submit pip install requests
```

### State schema mismatch error
```bash
docker exec -it spark-submit rm -rf /chk/kpis_loki
```

### Kafka connection refused
Ensure Kafka is running and accessible:
```bash
docker compose ps kafka
```

### No data in Grafana
Check Loki logs:
```bash
docker compose logs loki
```

## 🛑 Cleanup

Stop all services:
```bash
docker compose down
```

Remove volumes:
```bash
docker compose down -v
```

## 📝 License

This project is for educational purposes (Big Data Lab C).

## 👥 Author

**Hamza Charmaqe**  
Academic Year 2024-2025
```