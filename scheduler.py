import json
import logging
import pika
import time
from typing import Optional, List
from pika.exceptions import AMQPConnectionError
from utils.redis_client import RedisClient
from deduplicator import Deduplicator
from config import (
    RABBITMQ_HOST,
    RABBITMQ_PORT,
    RABBITMQ_USER,
    RABBITMQ_PASSWORD,
    RABBITMQ_VHOST,
    QUEUE_HIGH,
    QUEUE_NORMAL,
    QUEUE_LOW,
    SCHEDULED_SET_KEY,
)

logger = logging.getLogger(__name__)


class Priority:
    HIGH = 0
    NORMAL = 1
    LOW = 2


QUEUE_MAP = {
    Priority.HIGH: QUEUE_HIGH,
    Priority.NORMAL: QUEUE_NORMAL,
    Priority.LOW: QUEUE_LOW,
}

PRIORITY_NAMES = {
    Priority.HIGH: "HIGH",
    Priority.NORMAL: "NORMAL",
    Priority.LOW: "LOW",
}


class Scheduler:
    def __init__(
        self,
        redis_client: RedisClient = None,
        deduplicator: Deduplicator = None,
        scheduled_key: str = SCHEDULED_SET_KEY,
    ):
        self.redis = redis_client or RedisClient()
        self.deduplicator = deduplicator or Deduplicator(redis_client=self.redis)
        self.scheduled_key = scheduled_key
        self._connection: Optional[pika.BlockingConnection] = None
        self._channel: Optional[pika.channel.Channel] = None

    def _connect_rabbitmq(self) -> None:
        credentials = pika.PlainCredentials(RABBITMQ_USER, RABBITMQ_PASSWORD)
        params = pika.ConnectionParameters(
            host=RABBITMQ_HOST,
            port=RABBITMQ_PORT,
            virtual_host=RABBITMQ_VHOST,
            credentials=credentials,
            heartbeat=600,
            blocked_connection_timeout=300,
        )
        self._connection = pika.BlockingConnection(params)
        self._channel = self._connection.channel()

        for queue_name in [QUEUE_HIGH, QUEUE_NORMAL, QUEUE_LOW]:
            self._channel.queue_declare(
                queue=queue_name,
                durable=True,
                arguments={"x-max-priority": 10},
            )

        logger.info("Connected to RabbitMQ and declared queues")

    def _ensure_connection(self) -> None:
        if self._connection is None or self._connection.is_closed:
            for attempt in range(3):
                try:
                    self._connect_rabbitmq()
                    return
                except AMQPConnectionError as e:
                    logger.warning(
                        f"RabbitMQ connection attempt {attempt + 1} failed: {e}"
                    )
                    time.sleep(2 ** attempt)
            raise AMQPConnectionError("Failed to connect to RabbitMQ after 3 attempts")

    def add_url(
        self,
        url: str,
        priority: int = Priority.NORMAL,
        metadata: Optional[dict] = None,
        depth: int = 0,
        force: bool = False,
    ) -> bool:
        if not force and not self.deduplicator.check_and_mark(url):
            logger.debug(f"Duplicate URL skipped: {url}")
            return False

        queue_name = QUEUE_MAP.get(priority, QUEUE_NORMAL)
        task = {
            "url": url,
            "priority": priority,
            "depth": depth,
            "metadata": metadata or {},
            "timestamp": time.time(),
        }
        task_id = f"{self.deduplicator._url_hash(url)}_{int(time.time() * 1000)}"
        task["task_id"] = task_id

        self._ensure_connection()
        self._channel.basic_publish(
            exchange="",
            routing_key=queue_name,
            body=json.dumps(task, ensure_ascii=False),
            properties=pika.BasicProperties(
                delivery_mode=2,
                priority=10 - priority * 3,
            ),
        )

        self.redis.sadd(self.scheduled_key, self.deduplicator._url_hash(url))
        logger.info(
            f"URL enqueued [{PRIORITY_NAMES.get(priority, 'NORMAL')}]: {url}"
        )
        return True

    def add_urls(
        self,
        urls: List[str],
        priority: int = Priority.NORMAL,
        metadata: Optional[dict] = None,
        depth: int = 0,
    ) -> int:
        count = 0
        for url in urls:
            if self.add_url(url, priority, metadata, depth):
                count += 1
        return count

    def add_url_with_check(
        self,
        url: str,
        priority: int = Priority.NORMAL,
        metadata: Optional[dict] = None,
        depth: int = 0,
    ) -> bool:
        if self.deduplicator.is_duplicate(url):
            return False
        return self.add_url(url, priority, metadata, depth, force=True)

    def get_scheduled_count(self) -> int:
        return len(self.redis.smembers(self.scheduled_key))

    def clear_scheduled(self) -> None:
        self.redis.delete(self.scheduled_key)
        logger.info("Scheduled set cleared")

    def close(self) -> None:
        if self._connection and self._connection.is_open:
            self._connection.close()
            logger.info("Scheduler connection closed")
