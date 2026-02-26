"""
run_producer.py
Entry point: Start the unified GNews + Mediastack → Kafka producer.

Usage:
    python run_producer.py

Required in .env:
    GNEWS_API_KEY      - get free key at https://gnews.io
    MEDIASTACK_API_KEY - get free key at https://mediastack.com

At least one API key must be set; the other is optional.
"""

from shared.logging_config import get_logger
from producer.config import GNewsConfig, MediastackConfig, KafkaProducerConfig
from producer.news_producer import run_news_producer

logger = get_logger("main.producer")

if __name__ == "__main__":
    logger.info("sentinelx_producer_starting", extra={"sources": ["gnews", "mediastack"]})
    try:
        kafka_cfg = KafkaProducerConfig.from_env()

        # Load each source independently — missing key just disables that source
        gnews_cfg = None
        mediastack_cfg = None

        try:
            gnews_cfg = GNewsConfig.from_env()
            logger.info("gnews_enabled", extra={"topics": gnews_cfg.topics})
        except ValueError:
            logger.warning("gnews_disabled", extra={"reason": "GNEWS_API_KEY not set"})

        try:
            mediastack_cfg = MediastackConfig.from_env()
            logger.info("mediastack_enabled", extra={"topics": mediastack_cfg.topics})
        except ValueError:
            logger.warning("mediastack_disabled", extra={"reason": "MEDIASTACK_API_KEY not set"})

        if gnews_cfg is None and mediastack_cfg is None:
            logger.error("no_sources_configured", extra={"msg": "Set at least one API key in .env"})
            raise SystemExit(1)

        run_news_producer(gnews_cfg, mediastack_cfg, kafka_cfg)

    except KeyboardInterrupt:
        logger.info("producer_interrupted_by_user")
