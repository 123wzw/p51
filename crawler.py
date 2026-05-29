import json
import logging
import signal
import sys
import time
from typing import Optional, Callable, List
from utils.redis_client import RedisClient
from utils.bloom_filter import BloomFilter
from utils.proxy_pool import ProxyPool
from deduplicator import Deduplicator
from scheduler import Scheduler, Priority
from fetcher import Fetcher, FetchResult
from parse_rule_manager import ParseRuleManager
from api_server import CrawlerAPI
from config import PROGRESS_KEY, LOG_LEVEL

logging.basicConfig(
    level=getattr(logging, LOG_LEVEL, logging.INFO),
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger(__name__)


class CrawlerProgress:
    def __init__(self, redis_client: RedisClient = None, key: str = PROGRESS_KEY):
        self.redis = redis_client or RedisClient()
        self.key = key

    def save(self, state: dict) -> None:
        state["saved_at"] = time.time()
        self.redis.set(self.key, state)
        logger.info("Progress saved to Redis")

    def load(self) -> Optional[dict]:
        state = self.redis.get(self.key)
        if state:
            logger.info(f"Progress loaded from Redis: {state.get('saved_at')}")
        return state

    def clear(self) -> None:
        self.redis.delete(self.key)
        logger.info("Progress cleared")


class DistributedCrawler:
    def __init__(
        self,
        start_urls: Optional[List[str]] = None,
        callback: Optional[Callable[[FetchResult], None]] = None,
        use_proxy: bool = True,
        api_host: str = "0.0.0.0",
        api_port: int = 5000,
    ):
        self.redis = RedisClient()
        self.bloom_filter = BloomFilter(redis_client=self.redis)
        self.proxy_pool = ProxyPool(redis_client=self.redis)
        self.deduplicator = Deduplicator(
            redis_client=self.redis, bloom_filter=self.bloom_filter
        )
        self.parse_rule_manager = ParseRuleManager(redis_client=self.redis)
        self.scheduler = Scheduler(
            redis_client=self.redis, deduplicator=self.deduplicator
        )
        self.fetcher = Fetcher(
            redis_client=self.redis,
            proxy_pool=self.proxy_pool,
            callback=callback,
            use_proxy=use_proxy,
            parse_rule_manager=self.parse_rule_manager,
        )
        self.progress = CrawlerProgress(redis_client=self.redis)
        self.start_urls = start_urls or []
        self._running = False
        self.api_server = CrawlerAPI(
            redis_client=self.redis,
            deduplicator=self.deduplicator,
            scheduler=self.scheduler,
            fetcher=self.fetcher,
            parse_rule_manager=self.parse_rule_manager,
            host=api_host,
            port=api_port,
        )
        self._setup_signal_handlers()

    def _setup_signal_handlers(self) -> None:
        def signal_handler(signum, frame):
            logger.info(f"Received signal {signum}, shutting down gracefully...")
            self.stop()
            sys.exit(0)

        signal.signal(signal.SIGINT, signal_handler)
        signal.signal(signal.SIGTERM, signal_handler)

    def _save_progress(self) -> None:
        state = {
            "visited_count": self.deduplicator.get_visited_count(),
            "scheduled_count": self.scheduler.get_scheduled_count(),
            "fetcher_stats": self.fetcher.stats,
            "start_urls": self.start_urls,
            "bloom_filter_key": self.bloom_filter.key,
            "visited_set_key": self.deduplicator.visited_key,
            "scheduled_key": self.scheduler.scheduled_key,
        }
        self.progress.save(state)

    def _restore_progress(self) -> Optional[dict]:
        return self.progress.load()

    def run_scheduler(self, urls: Optional[List[str]] = None, priority: int = Priority.NORMAL) -> int:
        target_urls = urls or self.start_urls
        if not target_urls:
            logger.warning("No URLs provided to scheduler")
            return 0

        count = 0
        for url in target_urls:
            if self.scheduler.add_url(url, priority=priority):
                count += 1

        logger.info(f"Scheduler enqueued {count}/{len(target_urls)} URLs")
        return count

    def run_fetcher(self, queues: Optional[List[str]] = None) -> None:
        logger.info("Starting fetcher...")
        self.fetcher.start_consuming(queues)

    def run_api(self) -> None:
        logger.info(f"Starting API server on {self.api_server.host}:{self.api_server.port}")
        self.api_server.run()

    def run(self, mode: str = "both") -> None:
        if mode not in ("both", "scheduler", "fetcher", "api_only"):
            raise ValueError(f"Invalid mode: {mode}. Use 'both', 'scheduler', 'fetcher', or 'api_only'.")

        logger.info(f"Starting crawler in '{mode}' mode...")
        self._running = True

        if mode == "api_only":
            try:
                self.run_api()
            except KeyboardInterrupt:
                logger.info("Interrupted by user")
            finally:
                self.stop()
            return

        progress = self._restore_progress()
        if progress:
            logger.info(f"Resuming from previous run. Visited: {progress.get('visited_count', 0)}")
        else:
            logger.info("Starting fresh crawl")

        import threading
        api_thread = threading.Thread(target=self.run_api, daemon=True)
        api_thread.start()

        try:
            if mode in ("both", "scheduler"):
                self.run_scheduler()

            if mode in ("both", "fetcher"):
                self.run_fetcher()

        except KeyboardInterrupt:
            logger.info("Interrupted by user")
        finally:
            self.stop()

    def run_with_progress(self, check_interval: int = 60) -> None:
        import threading

        def save_progress_loop():
            while self._running:
                time.sleep(check_interval)
                if self._running:
                    self._save_progress()

        progress_thread = threading.Thread(target=save_progress_loop, daemon=True)
        progress_thread.start()

        logger.info("Starting crawler with auto-save progress...")
        self._running = True

        api_thread = threading.Thread(target=self.run_api, daemon=True)
        api_thread.start()

        progress = self._restore_progress()
        if progress:
            logger.info(f"Resuming from previous run. Visited: {progress.get('visited_count', 0)}")

        try:
            self.run_scheduler()
            self.run_fetcher()
        except KeyboardInterrupt:
            logger.info("Interrupted by user")
        finally:
            self.stop()

    def reset(self) -> None:
        self.progress.clear()
        self.deduplicator.clear()
        self.scheduler.clear_scheduled()
        logger.info("Crawler state reset")

    def stop(self) -> None:
        self._running = False
        self._save_progress()
        self.scheduler.close()
        self.fetcher.stop()
        self.api_server.stop()
        logger.info("Crawler stopped")

    def get_status(self) -> dict:
        return {
            "running": self._running,
            "visited_count": self.deduplicator.get_visited_count(),
            "scheduled_count": self.scheduler.get_scheduled_count(),
            "fetcher_stats": self.fetcher.stats,
            "proxy_count": self.proxy_pool.count,
        }


def demo_callback(task: dict) -> None:
    result = task.get("result", {})
    url = result.get("url", task.get("url", "unknown"))
    if result.get("success"):
        extracted = result.get("extracted_data", [])
        extracted_info = f", {len(extracted)} rule sets matched" if extracted else ""
        print(f"[SUCCESS] {url} -> {result.get('status_code')} ({len(task.get('result', {}).get('content', ''))} bytes{extracted_info})")
        if extracted:
            for rule_set_data in extracted:
                print(f"  Rule Set: {rule_set_data.get('rule_set_name')}")
                for field, value in rule_set_data.get('data', {}).items():
                    print(f"    {field}: {value}")
    else:
        print(f"[FAILED] {url} -> {result.get('error', 'unknown error')}")


if __name__ == "__main__":
    start_urls = [
        "https://example.com",
        "https://httpbin.org/get",
        "https://httpbin.org/status/200",
        "https://httpbin.org/delay/2",
    ]

    crawler = DistributedCrawler(
        start_urls=start_urls,
        callback=demo_callback,
        use_proxy=False,
        api_host="127.0.0.1",
        api_port=5000,
    )

    print("=" * 60)
    print("Distributed Crawler Scheduler")
    print("=" * 60)
    print(f"Mode: both (scheduler + fetcher + api)")
    print(f"Start URLs: {len(start_urls)}")
    print(f"Use proxy: False")
    print(f"API Server: http://127.0.0.1:5000")
    print(f"  - GET  /rules          List all parse rules")
    print(f"  - POST /rules          Add new parse rule")
    print(f"  - PUT  /rules/<id>     Update parse rule")
    print(f"  - DELETE /rules/<id>   Delete parse rule")
    print(f"  - GET  /stats          Get crawler statistics")
    print(f"  - POST /urls           Add URLs to crawl queue")
    print(f"  - GET  /health         Health check")
    print("=" * 60)
    print()
    print("Starting crawl... Press Ctrl+C to stop.")
    print()

    crawler.run_with_progress(check_interval=30)
