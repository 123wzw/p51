import random
import time
from typing import Optional
from utils.redis_client import RedisClient
from config import PROXY_POOL_KEY, PROXY_LIST


class ProxyPool:
    def __init__(
        self,
        redis_client: RedisClient = None,
        key: str = PROXY_POOL_KEY,
        proxies: list = None,
    ):
        self.redis = redis_client or RedisClient()
        self.key = key
        self._init_proxies(proxies or PROXY_LIST)

    def _init_proxies(self, proxies: list) -> None:
        existing = self.redis.smembers(self.key)
        for proxy in proxies:
            proxy_str = f"{proxy['protocol']}://{proxy['host']}:{proxy['port']}"
            if proxy_str not in existing:
                self.redis.sadd(self.key, proxy_str)

    def add_proxy(self, host: str, port: int, protocol: str = "http") -> None:
        proxy_str = f"{protocol}://{host}:{port}"
        self.redis.sadd(self.key, proxy_str)

    def remove_proxy(self, host: str, port: int, protocol: str = "http") -> None:
        proxy_str = f"{protocol}://{host}:{port}"
        self._delete_from_redis(proxy_str)

    def _delete_from_redis(self, proxy_str: str) -> None:
        import redis

        try:
            self.redis.client.srem(self.key, proxy_str)
        except Exception:
            pass

    def get_proxy(self, exclude: str = None) -> Optional[dict]:
        proxies = self.redis.smembers(self.key)
        if not proxies:
            return None

        proxy_list = [p for p in proxies if p != exclude]
        if not proxy_list:
            return None

        proxy_str = random.choice(proxy_list)
        parts = proxy_str.split("://")
        protocol = parts[0]
        host_port = parts[1].split(":")
        return {
            "protocol": protocol,
            "host": host_port[0],
            "port": int(host_port[1]),
            "url": proxy_str,
        }

    def mark_bad(self, proxy_url: str) -> None:
        self._delete_from_redis(proxy_url)

    @property
    def count(self) -> int:
        return len(self.redis.smembers(self.key))

    def get_all(self) -> list:
        return list(self.redis.smembers(self.key))


class ProxyRotator:
    def __init__(self, proxy_pool: ProxyPool):
        self.pool = proxy_pool
        self._current_proxy = None
        self._consecutive_failures = 0
        self._fail_threshold = 3

    def get_proxy(self, exclude: str = None) -> Optional[dict]:
        if self._current_proxy and self._consecutive_failures < self._fail_threshold:
            if exclude is None or self._current_proxy.get("url") != exclude:
                return self._current_proxy

        new_proxy = self.pool.get_proxy(
            exclude=exclude or (self._current_proxy["url"] if self._current_proxy else None)
        )
        if new_proxy:
            self._current_proxy = new_proxy
            self._consecutive_failures = 0
        return self._current_proxy

    def mark_success(self) -> None:
        self._consecutive_failures = 0

    def mark_failure(self) -> None:
        self._consecutive_failures += 1
        if self._consecutive_failures >= self._fail_threshold and self._current_proxy:
            self.pool.mark_bad(self._current_proxy["url"])
            self._current_proxy = None
            self._consecutive_failures = 0

    def reset(self) -> None:
        self._current_proxy = None
        self._consecutive_failures = 0
