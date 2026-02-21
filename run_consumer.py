"""
run_consumer.py
Entry point: Start the Kafka tweet consumer + processor.

Usage:
    python run_consumer.py
"""

from utils.logger import get_logger
from producer.config import KafkaConsumerConfig, KafkaProducerConfig
from consumer.tweet_consumer import run_consumer

logger = get_logger("main.consumer")

if __name__ == "__main__":
    logger.info("sentinelx_consumer_starting")
    try:
        consumer_cfg = KafkaConsumerConfig.from_env()
        producer_cfg = KafkaProducerConfig.from_env()
        logger.info(
            "config_loaded",
            input_topic=consumer_cfg.topic_raw,
            output_topic=consumer_cfg.topic_processed,
            group=consumer_cfg.group_id,
            broker=consumer_cfg.bootstrap_servers,
        )
        run_consumer(consumer_cfg, producer_cfg)
    except KeyboardInterrupt:
        logger.info("consumer_interrupted_by_user")
