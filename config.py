import os

REDIS_HOST = os.getenv("REDIS_HOST", "127.0.0.1")
REDIS_PORT = int(os.getenv("REDIS_PORT", 6379))
REDIS_PASSWORD = os.getenv("REDIS_PASSWORD", None)
REDIS_DB = int(os.getenv("REDIS_DB", 0))

RABBITMQ_HOST = os.getenv("RABBITMQ_HOST", "127.0.0.1")
RABBITMQ_PORT = int(os.getenv("RABBITMQ_PORT", 5672))
RABBITMQ_USER = os.getenv("RABBITMQ_USER", "guest")
RABBITMQ_PASSWORD = os.getenv("RABBITMQ_PASSWORD", "guest")
RABBITMQ_VHOST = os.getenv("RABBITMQ_VHOST", "/")

QUEUE_HIGH = "crawler.high"
QUEUE_NORMAL = "crawler.normal"
QUEUE_LOW = "crawler.low"

PROGRESS_KEY = "crawler:progress"
BLOOM_FILTER_KEY = "crawler:bloom_filter"
VISITED_SET_KEY = "crawler:visited"
PROXY_POOL_KEY = "crawler:proxy_pool"
SCHEDULED_SET_KEY = "crawler:scheduled"

BLOOM_FILTER_CAPACITY = int(os.getenv("BLOOM_FILTER_CAPACITY", 1_000_000))
BLOOM_FILTER_ERROR_RATE = float(os.getenv("BLOOM_FILTER_ERROR_RATE", 0.001))

FETCH_TIMEOUT = int(os.getenv("FETCH_TIMEOUT", 15))
FETCH_RETRY = int(os.getenv("FETCH_RETRY", 3))
FETCH_DELAY = float(os.getenv("FETCH_DELAY", 1.0))

DEFAULT_HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) "
        "Chrome/120.0.0.0 Safari/537.36"
    ),
    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
    "Accept-Language": "en-US,en;q=0.9,zh-CN;q=0.8,zh;q=0.7",
}

PROXY_LIST = [
    {"host": "127.0.0.1", "port": 7890, "protocol": "http"},
    {"host": "127.0.0.1", "port": 7891, "protocol": "http"},
]

LOG_LEVEL = os.getenv("LOG_LEVEL", "INFO")
