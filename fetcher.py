import json
import logging
import time
import random
import pika
import requests
from typing import Optional, Callable, List, Dict, Any
from pika.exceptions import AMQPConnectionError
from utils.redis_client import RedisClient
from utils.proxy_pool import ProxyPool, ProxyRotator
from parse_rule_manager import ParseRuleManager, HTMLParser
from config import (
    RABBITMQ_HOST,
    RABBITMQ_PORT,
    RABBITMQ_USER,
    RABBITMQ_PASSWORD,
    RABBITMQ_VHOST,
    QUEUE_HIGH,
    QUEUE_NORMAL,
    QUEUE_LOW,
    FETCH_TIMEOUT,
    FETCH_RETRY,
    FETCH_DELAY,
    DEFAULT_HEADERS,
)

logger = logging.getLogger(__name__)


class FetchResult:
    def __init__(
        self,
        url: str,
        success: bool,
        status_code: Optional[int] = None,
        content: Optional[str] = None,
        error: Optional[str] = None,
        headers: Optional[dict] = None,
        proxy_used: Optional[str] = None,
        response_time: float = 0.0,
        extracted_data: Optional[List[Dict[str, Any]]] = None,
    ):
        self.url = url
        self.success = success
        self.status_code = status_code
        self.content = content
        self.error = error
        self.headers = headers or {}
        self.proxy_used = proxy_used
        self.response_time = response_time
        self.timestamp = time.time()
        self.extracted_data = extracted_data or []

    def to_dict(self) -> dict:
        return {
            "url": self.url,
            "success": self.success,
            "status_code": self.status_code,
            "content_length": len(self.content) if self.content else 0,
            "error": self.error,
            "proxy_used": self.proxy_used,
            "response_time": self.response_time,
            "timestamp": self.timestamp,
            "extracted_data": self.extracted_data,
        }


class Fetcher:
    def __init__(
        self,
        redis_client: RedisClient = None,
        proxy_pool: ProxyPool = None,
        callback: Optional[Callable[[FetchResult], None]] = None,
        use_proxy: bool = True,
        parse_rule_manager: ParseRuleManager = None,
    ):
        self.redis = redis_client or RedisClient()
        self.proxy_pool = proxy_pool or ProxyPool(redis_client=self.redis)
        self.proxy_rotator = ProxyRotator(self.proxy_pool) if use_proxy else None
        self.callback = callback
        self.use_proxy = use_proxy
        self.parse_rule_manager = parse_rule_manager
        self.html_parser = HTMLParser() if parse_rule_manager else None
        self._connection: Optional[pika.BlockingConnection] = None
        self._channel: Optional[pika.channel.Channel] = None
        self._running = False
        self._stats = {
            "total": 0,
            "success": 0,
            "failed": 0,
            "parsed": 0,
        }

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

        self._channel.basic_qos(prefetch_count=1)
        logger.info("Fetcher connected to RabbitMQ")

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

    def _fetch_url(self, url: str, timeout: int = FETCH_TIMEOUT) -> FetchResult:
        start_time = time.time()
        last_error = None
        current_proxy = None

        for attempt in range(FETCH_RETRY):
            proxies = None

            if self.use_proxy and self.proxy_rotator:
                if attempt == 0 or current_proxy is None:
                    proxy = self.proxy_rotator.get_proxy()
                else:
                    proxy = self.proxy_rotator.get_proxy(exclude=current_proxy.get("url"))

                if proxy:
                    proxies = {
                        "http": proxy["url"],
                        "https": proxy["url"],
                    }
                    current_proxy = proxy

            try:
                response = requests.get(
                    url,
                    headers=DEFAULT_HEADERS,
                    proxies=proxies,
                    timeout=timeout,
                    allow_redirects=True,
                )

                response_time = time.time() - start_time
                result = FetchResult(
                    url=url,
                    success=200 <= response.status_code < 400,
                    status_code=response.status_code,
                    content=response.text,
                    headers=dict(response.headers),
                    proxy_used=proxies["http"] if proxies else None,
                    response_time=response_time,
                )

                if result.success and self.proxy_rotator:
                    self.proxy_rotator.mark_success()
                elif not result.success and self.proxy_rotator:
                    self.proxy_rotator.mark_failure()

                return result

            except requests.exceptions.ProxyError as e:
                last_error = f"Proxy error: {e}"
                if self.proxy_rotator and proxies:
                    self.proxy_rotator.mark_failure()
                    self.proxy_rotator.reset()
                    if current_proxy:
                        self.proxy_pool.mark_bad(current_proxy["url"])
                        current_proxy = None
                if attempt < FETCH_RETRY - 1:
                    delay = FETCH_DELAY * (attempt + 1)
                    logger.warning(f"Proxy failed, switching proxy and retrying in {delay:.1f}s (attempt {attempt + 1}/{FETCH_RETRY})")
                    time.sleep(delay)

            except requests.exceptions.Timeout:
                last_error = f"Timeout after {timeout}s"
                if attempt < FETCH_RETRY - 1:
                    delay = FETCH_DELAY * (attempt + 1)
                    logger.warning(f"Timeout, retrying in {delay:.1f}s (attempt {attempt + 1}/{FETCH_RETRY})")
                    time.sleep(delay)

            except requests.exceptions.ConnectionError as e:
                last_error = f"Connection error: {e}"
                if self.proxy_rotator and proxies:
                    self.proxy_rotator.mark_failure()
                if attempt < FETCH_RETRY - 1:
                    delay = FETCH_DELAY * (attempt + 1)
                    logger.warning(f"Connection error, retrying in {delay:.1f}s (attempt {attempt + 1}/{FETCH_RETRY})")
                    time.sleep(delay)

            except requests.exceptions.RequestException as e:
                last_error = f"Request error: {e}"
                if attempt < FETCH_RETRY - 1:
                    delay = FETCH_DELAY * (attempt + 1)
                    logger.warning(f"Request error, retrying in {delay:.1f}s (attempt {attempt + 1}/{FETCH_RETRY})")
                    time.sleep(delay)

        response_time = time.time() - start_time
        return FetchResult(
            url=url,
            success=False,
            error=last_error or "Unknown error",
            proxy_used=proxies["http"] if proxies else None,
            response_time=response_time,
        )

    def fetch(self, url: str) -> FetchResult:
        result = self._fetch_url(url)
        self._stats["total"] += 1
        if result.success:
            self._stats["success"] += 1
            logger.info(f"Fetched: {url} (status={result.status_code}, time={result.response_time:.2f}s)")

            if result.content and self.parse_rule_manager and self.html_parser:
                extracted_data = self._parse_content(url, result.content)
                result.extracted_data = extracted_data
                if extracted_data:
                    self._stats["parsed"] += 1
        else:
            self._stats["failed"] += 1
            logger.warning(f"Failed to fetch: {url} - {result.error}")
        return result

    def _parse_content(self, url: str, content: str) -> List[Dict[str, Any]]:
        if not self.parse_rule_manager or not self.html_parser:
            return []

        try:
            matching_rule_sets = self.parse_rule_manager.get_matching_rule_sets(url)
            if not matching_rule_sets:
                return []

            extracted_data = []
            for rule_set in matching_rule_sets:
                parsed = self.html_parser.extract_data(content, rule_set)
                extracted_data.append(parsed)
                if parsed.get("errors"):
                    self._stats["parse_errors"] = self._stats.get("parse_errors", 0) + len(parsed["errors"])

            return extracted_data

        except Exception as e:
            logger.error(f"Parse error for {url}: {e}")
            return []

    def _on_message(self, channel, method, properties, body):
        try:
            task = json.loads(body)
            url = task.get("url")

            if not url:
                channel.basic_ack(delivery_tag=method.delivery_tag)
                return

            result = self.fetch(url)
            task["result"] = result.to_dict()

            if self.callback:
                try:
                    self.callback(task)
                except Exception as e:
                    logger.error(f"Callback error: {e}")

            channel.basic_ack(delivery_tag=method.delivery_tag)

        except json.JSONDecodeError as e:
            logger.error(f"Invalid message body: {e}")
            channel.basic_ack(delivery_tag=method.delivery_tag)
        except Exception as e:
            logger.error(f"Message processing error: {e}")
            channel.basic_nack(
                delivery_tag=method.delivery_tag,
                requeue=True,
            )

    def start_consuming(self, queues: Optional[List[str]] = None) -> None:
        self._ensure_connection()
        self._running = True

        if queues is None:
            queues = [QUEUE_HIGH, QUEUE_NORMAL, QUEUE_LOW]

        for queue_name in queues:
            self._channel.basic_consume(
                queue=queue_name,
                on_message_callback=self._on_message,
            )

        logger.info(f"Started consuming from queues: {queues}")
        print(f"Fetcher started. Consuming from {queues}. Press Ctrl+C to stop.")

        try:
            while self._running:
                try:
                    self._connection.process_data_events(time_limit=1)
                except pika.exceptions.ConnectionClosed:
                    logger.warning("Connection closed, reconnecting...")
                    self._connect_rabbitmq()
                    for queue_name in queues:
                        self._channel.basic_consume(
                            queue=queue_name,
                            on_message_callback=self._on_message,
                        )
        except KeyboardInterrupt:
            logger.info("Received keyboard interrupt, stopping...")
        finally:
            self.stop()

    def stop(self) -> None:
        self._running = False
        if self._connection and self._connection.is_open:
            self._connection.close()
        logger.info(f"Fetcher stopped. Stats: {self._stats}")

    @property
    def stats(self) -> dict:
        return self._stats.copy()

    def reload_parse_rules(self) -> None:
        if self.parse_rule_manager:
            self.parse_rule_manager.reload_rules()
            logger.info("Parse rules reloaded")
