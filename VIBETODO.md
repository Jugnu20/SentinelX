# Hugging Face Pipeline Integration — Agent Todo List
> Complete each task in order. Each step builds on the previous.
> Status: [ ] = todo | [x] = done

---

## TASK 01 — Add Kafka Topics & Shared Config
**Status:** [x]

Add the following new Kafka topics to the existing docker-compose or Kafka config:
- raw-news (may already exist)
- raw-social
- enriched-nlp
- enriched-risk
- enriched-entities
- enriched-vision
- enriched-misinfo
- alerts-high-priority

Create a script called `create_topics.sh` (or Python equivalent) that programmatically creates all these topics with replication-factor=1 and partitions=3.

Also create a shared config file at `config/topics.py` that exports all topic names as constants so every service imports from one place instead of hardcoding strings.

---

## TASK 02 — Base Docker Image & Model Cache Volume
**Status:** [x]

We are running Hugging Face Transformers models in Docker microservices. Re-downloading models on every container restart is unacceptable.

Do the following:
1. Add a named Docker volume called `model-cache` in docker-compose.yml
2. Create a base Dockerfile at `services/base/Dockerfile` that:
   - Uses python:3.11-slim
   - Installs: transformers, torch (CPU), kafka-python, fastapi, uvicorn, prometheus-client
   - Sets ENV TRANSFORMERS_CACHE=/models
3. Create `scripts/preload_models.py` that downloads all required models into the cache volume at startup:
   - facebook/bart-large-mnli
   - facebook/bart-large-cnn
   - dslim/bert-base-NER
   - Helsinki-NLP/opus-mt-ROMANCE-en
   - deepset/roberta-base-squad2
   - hamzab/roberta-fake-news-classification
4. Add this as a one-time `init-models` service in docker-compose that runs before all other AI services start

---

## TASK 03 — NLP Processor Class
**Status:** [x]

Create `services/nlp/processor.py` with a class `NLPProcessor`.

Load the following Hugging Face pipelines once at __init__ (not per request):
- zero-shot-classification → facebook/bart-large-mnli
- summarization → facebook/bart-large-cnn
- token-classification → dslim/bert-base-NER, aggregation_strategy="simple"
- translation → Helsinki-NLP/opus-mt-ROMANCE-en
- question-answering → deepset/roberta-base-squad2

Implement `process(article: dict) -> dict` that:
1. Runs zero-shot classification with labels: ["disaster", "riot", "fire", "medical", "flood", "earthquake", "protest", "explosion"]
2. Summarizes content (max_length=130, min_length=30)
3. Extracts named entities, filtering for LOC and ORG groups
4. If article["language"] != "en", translates content first before all other steps
5. Returns the original article dict merged with: crisis_type, crisis_confidence, summary, locations, orgs, processed_at (ISO timestamp)

Also implement `batch_process(articles: list) -> list` that processes in batches of 16 for throughput.

---

## TASK 04 — NLP Kafka Service
**Status:** [x]

Create `services/nlp/main.py` — the entrypoint for the NLP microservice.

It should:
1. Import NLPProcessor from processor.py
2. Connect to Kafka:
   - Consumer: reads from `raw-news` and `raw-social`
   - Producer: writes to `enriched-nlp`
3. Buffer up to 16 messages OR wait max 2 seconds, then call batch_process()
4. On each processed result, produce a JSON message to `enriched-nlp`
5. On processing failure for a single article: log the error and route it to a `nlp-errors` topic (dead-letter queue)
6. Add structured logging: log_level, article_id, crisis_type, processing_time_ms

Also create:
- `services/nlp/Dockerfile` extending the base image
- `services/nlp/requirements.txt`

---

## TASK 05 — Risk Scoring Engine
**Status:** [x]

Create `services/risk/scorer.py` with a `RiskScorer` class.

Scoring logic:
- Base weights by crisis_type: explosion=0.95, disaster=0.9, riot=0.85, fire=0.8, flood=0.75, medical=0.7, protest=0.6, unknown=0.5
- Multiply base weight by crisis_confidence from NLP output
- source_count_boost: min(source_count * 0.05, 0.2)
- location_boost: +0.05 if a known high-risk region appears in locations (maintain a list of ~20 cities/regions in `config/high_risk_regions.py`)
- Final risk_score = clamp(all combined, 0.0, 1.0)
- alert_level: "HIGH" if > 0.75, "MEDIUM" if > 0.5, "LOW" otherwise

Create `services/risk/main.py`:
- Consumes from: `enriched-nlp`
- Produces to: `enriched-risk`
- If alert_level == "HIGH", ALSO produce to `alerts-high-priority`

Create Dockerfile and requirements.txt for this service.

---

## TASK 06 — Misinformation Detector Service
**Status:** [x]

Create `services/misinfo/detector.py` with a `MisinfoDetector` class.

1. Load pipeline: text-classification with model `hamzab/roberta-fake-news-classification`
2. Implement `analyze(event: dict) -> dict` returning:
   - misinfo_label: "REAL" or "FAKE"
   - misinfo_confidence: float
   - misinfo_flag: True if label=="FAKE" and confidence > 0.75
3. Implement `batch_analyze(events: list) -> list` for batches of 16

Create `services/misinfo/main.py`:
- Consumes from: `enriched-nlp`
- Produces to: `enriched-misinfo`
- If misinfo_flag is True, also produce to `alerts-high-priority` with tag "MISINFO"

Create Dockerfile and requirements.txt.

---

## TASK 07 — Entity Aggregation Service
**Status:** [x]

Create `services/entities/aggregator.py`.

This service aggregates extracted entities across events to build a live activity map.

Logic:
1. Consume from `enriched-nlp`
2. Maintain an in-memory dict: entity → {event_count, last_seen, crisis_types_seen}
3. Every 60 seconds, flush a snapshot to `enriched-entities`:
```json
{
  "snapshot_at": "<ISO timestamp>",
  "hot_locations": ["...top 10 by event count..."],
  "hot_organizations": ["...top 5..."],
  "active_crisis_types": {"disaster": 12, "fire": 4}
}
```
4. Use threading.Timer or asyncio for the 60-second flush cycle

Create `services/entities/main.py`, Dockerfile, requirements.txt.

---

## TASK 08 — Vision Service
**Status:** [x]

Create `services/vision/processor.py` with a `VisionProcessor` class.

Use Hugging Face pipeline:
- zero-shot-image-classification with model `openai/clip-vit-base-patch32`

Implement `process(event: dict) -> dict`:
1. Skip if no image_url in event
2. Download image via requests, convert to PIL Image
3. Run zero-shot classification with labels: ["fire", "flood", "riot", "explosion", "smoke", "crowd", "normal scene"]
4. Return event enriched with: image_crisis_label, image_crisis_confidence

Create `services/vision/main.py`:
- Consumes from: `raw-social`
- Produces to: `enriched-vision`
- Gracefully skip events with no image_url

Create Dockerfile and requirements.txt.

---

## TASK 09 — Question Answering REST API
**Status:** [x]

Create `services/qa_api/main.py` — a FastAPI service for querying live crisis events in natural language.

Endpoints:

`GET /health` → `{"status": "ok"}`

`POST /ask`
- Body: `{"question": "What's happening in Mumbai right now?", "context": "(optional override)"}`
- If no context provided: pull latest 20 messages from `enriched-nlp` topic and concatenate their summaries as context
- Run QA pipeline (deepset/roberta-base-squad2) on question + context
- Return: `{"answer": "...", "confidence": float, "source_count": int}`

`GET /hotspots` → return latest snapshot from `enriched-entities` topic

`GET /alerts` → return last 10 messages from `alerts-high-priority` topic

Create Dockerfile and requirements.txt. Expose port 8000.

---

## TASK 10 — Wire Everything in docker-compose
**Status:** [x]

Update the root `docker-compose.yml` to include all new AI services.

Add these services (all depend on kafka and the init-models container):
- nlp-service
- risk-service
- misinfo-service
- entity-service
- vision-service
- qa-api (port 8000:8000)

Each service should have:
- model-cache volume mounted at /models
- ENV: KAFKA_BOOTSTRAP_SERVERS, LOG_LEVEL, BATCH_SIZE
- A health check (hit /health or check process)
- Restart policy: on-failure

Add a `Makefile` with targets:
- `make up` — start everything
- `make down` — tear down
- `make logs` — tail all service logs
- `make preload` — run the model preload script only
- `make topics` — run create_topics.sh

---

## TASK 11 — Integration Tests
**Status:** [x]

Create `tests/integration/test_pipeline.py` with the following pytest tests:

1. `test_nlp_processor` — instantiate NLPProcessor, call process() with a sample crisis article, assert crisis_type is a valid label, summary is non-empty, processed_at is a valid ISO timestamp

2. `test_risk_scorer` — instantiate RiskScorer, pass mock enriched event with crisis_type="disaster" and crisis_confidence=0.9, assert risk_score > 0.8 and alert_level=="HIGH"

3. `test_misinfo_detector` — instantiate MisinfoDetector, pass a clearly factual news article, assert misinfo_label is returned as either "REAL" or "FAKE"

4. `test_batch_processing` — generate 20 fake article dicts, run batch_process(), assert all 20 return results and total time < 30 seconds

5. `test_qa_api` (integration, requires running service) — POST to http://localhost:8000/ask with a question, assert response has "answer" key with non-empty string

Create `tests/conftest.py` with sample fixture articles.
Create `pytest.ini` marking unit vs integration tests separately.

---

## TASK 12 — Logging, Metrics & Monitoring
**Status:** [x]

Add observability across all services.

1. Create `shared/logging_config.py` — structured JSON logging with fields: service_name, level, message, article_id, processing_time_ms, crisis_type, timestamp. All services should import and use this.

2. Create `shared/metrics.py` using prometheus-client:
   - Counter: `messages_processed_total` (labels: service, crisis_type)
   - Histogram: `processing_duration_seconds` (labels: service)
   - Counter: `errors_total` (labels: service, error_type)
   - Gauge: `batch_size_current` (labels: service)
   - Expose /metrics on port 9090 in each service via start_http_server()

3. Create `monitoring/docker-compose.monitoring.yml` with:
   - Prometheus scraping all services on port 9090
   - Grafana with a pre-built dashboard JSON showing: messages/sec by crisis type, avg processing latency per service, error rate, HIGH alerts over time

Update all 6 services created in previous tasks to import and use shared logging + metrics.

---

## Summary

| # | Task | Service Path | Kafka In | Kafka Out |
|---|------|-------------|----------|-----------|
| 01 | Kafka topics | config/ | — | — |
| 02 | Model cache | services/base/ | — | — |
| 03 | NLP Processor | services/nlp/ | — | — |
| 04 | NLP Service | services/nlp/ | raw-news, raw-social | enriched-nlp |
| 05 | Risk Scorer | services/risk/ | enriched-nlp | enriched-risk, alerts-high-priority |
| 06 | Misinfo Detector | services/misinfo/ | enriched-nlp | enriched-misinfo |
| 07 | Entity Aggregator | services/entities/ | enriched-nlp | enriched-entities |
| 08 | Vision Service | services/vision/ | raw-social | enriched-vision |
| 09 | QA API | services/qa_api/ | enriched-nlp (read) | — |
| 10 | docker-compose | root | — | — |
| 11 | Tests | tests/ | — | — |
| 12 | Observability | shared/, monitoring/ | — | — |
