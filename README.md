# SentinelX — Twitter API → Apache Kafka Pipeline

Real-time tweet ingestion pipeline using **Twitter API v2 Filtered Stream** → **Apache Kafka**.

## Architecture

```
Twitter API v2          Python Producer          Kafka               Python Consumer
(Filtered Stream)  →→   (tweepy + confluent)  →  tweets-raw   →→   (tweet_consumer.py)
                                                                         ↓
                                                  tweets-processed  ← processor.py
```

## Quick Start

### 1. Prerequisites
- Python 3.11+
- Docker Desktop (running)
- Twitter Developer account with **Elevated/Basic** API v2 access + Bearer Token

### 2. Setup

```powershell
# Clone / enter project
cd d:\SentinelX

# Create virtual environment
python -m venv venv
.\venv\Scripts\Activate.ps1

# Install dependencies
pip install -r requirements.txt

# Configure credentials
copy .env.example .env
# Open .env and set TWITTER_BEARER_TOKEN=<your token>
```

### 3. Start Infrastructure
```powershell
# Rebuild and start all services
make build
make up
```

### 4. Create Topics
```powershell
# Create all Kafka topics
make topics
```

### 5. Run the Data Flow
```powershell
# Start fetching articles from news APIs
python run_producer.py
```

## 📊 Accessing the Data
- **Kafka UI**: [http://localhost:8080](http://localhost:8080)
- **QA API**: [http://localhost:8001](http://localhost:8001) (Try `/clusters`, `/hotspots`, `/briefing/latest`)
- **WebSocket Feed**: `ws://localhost:8002/ws` (Real-time risk events)
- **Metrics**: [http://localhost:9090](http://localhost:9090)

---

## Configuration (`.env`)

| Variable | Description | Default |
|---|---|---|
| `TWITTER_BEARER_TOKEN` | **Required** — Twitter API v2 Bearer Token | — |
| `STREAM_KEYWORDS` | Comma-separated keywords to track | `bitcoin,ethereum,AI` |
| `STREAM_LANG` | Language filter | `en` |
| `KAFKA_BOOTSTRAP_SERVERS` | Kafka broker address | `localhost:9092` |
| `KAFKA_TOPIC_RAW` | Raw tweet topic | `tweets-raw` |
| `KAFKA_TOPIC_PROCESSED` | Enriched tweet topic | `tweets-processed` |

---

## Project Structure

```
SentinelX/
├── docker-compose.yml        # Kafka stack (Zookeeper, Broker, Schema Registry, UI)
├── requirements.txt
├── .env.example              # Copy → .env and fill credentials
├── run_producer.py           # ▶ Start Twitter → Kafka producer
├── run_consumer.py           # ▶ Start Kafka consumer + processor
│
├── producer/
│   ├── config.py             # Config dataclasses (env-based)
│   └── twitter_producer.py   # Tweepy StreamingClient + Kafka produce
│
├── kafka/
│   ├── admin.py              # Topic creation & management
│   └── serializers.py        # JSON serialize/deserialize + validation
│
├── consumer/
│   ├── tweet_consumer.py     # Kafka consumer loop
│   └── processor.py          # Tweet enrichment (hashtags, metrics, etc.)
│
├── monitoring/
│   └── health_check.py       # Broker + topic + consumer lag check
│
├── utils/
│   └── logger.py             # Structured logging (structlog)
│
└── tests/
    ├── test_producer.py      # Serializer + producer unit tests
    └── test_consumer.py      # Processor + consumer unit tests
```

---

## Monitoring

```powershell
# Check Kafka health + consumer lag
python -m monitoring.health_check

# Kafka UI (visual topic browser)
start http://localhost:8080
```

## Testing

```powershell
# Run all unit tests (no Twitter/Kafka required — mocked)
pytest tests/ -v --cov=.
```

## Ports

| Service | Port |
|---|---|
| Kafka Broker | `9092` |
| Zookeeper | `2181` |
| Schema Registry | `8081` |
| Kafka UI | `8080` |

## Shut Down

```powershell
# Stop containers
docker-compose down

# Stop and remove volumes (reset all data)
docker-compose down -v
```
