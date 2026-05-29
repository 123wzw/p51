import hashlib
import logging
from typing import Optional
from utils.redis_client import RedisClient
from utils.bloom_filter import BloomFilter
from config import VISITED_SET_KEY

logger = logging.getLogger(__name__)


class Deduplicator:
    def __init__(
        self,
        redis_client: RedisClient = None,
        bloom_filter: BloomFilter = None,
        visited_key: str = VISITED_SET_KEY,
    ):
        self.redis = redis_client or RedisClient()
        self.bloom = bloom_filter or BloomFilter(redis_client=self.redis)
        self.visited_key = visited_key
        self._lock_key = f"lock:{visited_key}"

    @staticmethod
    def _normalize_url(url: str) -> str:
        from urllib.parse import urlparse, urlunparse, parse_qsl, urlencode

        url = url.strip().rstrip("/")
        if not url.startswith(("http://", "https://")):
            url = "http://" + url

        parsed = urlparse(url)
        scheme = parsed.scheme.lower()
        netloc = parsed.netloc.lower()
        if ":" in netloc:
            host, port = netloc.split(":")
            if (scheme == "http" and port == "80") or (
                scheme == "https" and port == "443"
            ):
                netloc = host

        path = parsed.path or "/"
        query = urlencode(sorted(parse_qsl(parsed.query)))

        return urlunparse((scheme, netloc, path, "", query, ""))

    @staticmethod
    def _url_hash(url: str) -> str:
        return hashlib.md5(url.encode("utf-8")).hexdigest()

    def _get_bloom_offsets(self, item: str) -> list:
        import mmh3
        import math

        offsets = []
        for i in range(self.bloom.hash_count):
            offset = mmh3.hash(item, i) % self.bloom.bit_size
            offsets.append(offset)
        return offsets

    def is_duplicate(self, url: str) -> bool:
        normalized = self._normalize_url(url)
        url_hash = self._url_hash(normalized)

        offsets = self._get_bloom_offsets(url_hash)

        check_script = """
        local bloom_key = KEYS[1]
        local visited_key = KEYS[2]
        local url_hash = ARGV[1]

        for i = 3, #ARGV do
            if redis.call("GETBIT", bloom_key, tonumber(ARGV[i])) == 0 then
                return 0
            end
        end

        if redis.call("SISMEMBER", visited_key, url_hash) == 1 then
            return 1
        end

        return 0
        """

        keys = [self.bloom.key, self.visited_key]
        args = [url_hash] + offsets
        result = self.redis.eval_lua(check_script, keys, args)

        return result == 1

    def mark_visited(self, url: str) -> None:
        normalized = self._normalize_url(url)
        url_hash = self._url_hash(normalized)

        with self.redis.distributed_lock(self._lock_key, timeout=10, max_wait=5.0):
            self.bloom.add(url_hash)
            self.redis.sadd(self.visited_key, url_hash)

        logger.debug(f"Marked as visited: {normalized}")

    def mark_batch_visited(self, urls: list) -> None:
        hashes = []
        for url in urls:
            normalized = self._normalize_url(url)
            url_hash = self._url_hash(normalized)
            hashes.append(url_hash)
            self.bloom.add(url_hash)

        if hashes:
            self.redis.sadd(self.visited_key, *hashes)

    def check_and_mark(self, url: str) -> bool:
        normalized = self._normalize_url(url)
        url_hash = self._url_hash(normalized)
        offsets = self._get_bloom_offsets(url_hash)

        check_and_mark_script = """
        local bloom_key = KEYS[1]
        local visited_key = KEYS[2]
        local url_hash = ARGV[1]
        local all_bits_set = true

        for i = 3, #ARGV do
            if redis.call("GETBIT", bloom_key, tonumber(ARGV[i])) == 0 then
                all_bits_set = false
                break
            end
        end

        if all_bits_set and redis.call("SISMEMBER", visited_key, url_hash) == 1 then
            return 0
        end

        for i = 3, #ARGV do
            redis.call("SETBIT", bloom_key, tonumber(ARGV[i]), 1)
        end

        redis.call("SADD", visited_key, url_hash)

        return 1
        """

        keys = [self.bloom.key, self.visited_key]
        args = [url_hash] + offsets

        with self.redis.distributed_lock(self._lock_key, timeout=10, max_wait=5.0):
            result = self.redis.eval_lua(check_and_mark_script, keys, args)

        if result == 1:
            logger.debug(f"URL marked as new: {normalized}")
            return True
        else:
            logger.debug(f"Duplicate URL detected: {normalized}")
            return False

    def get_visited_count(self) -> int:
        return len(self.redis.smembers(self.visited_key))

    def clear(self) -> None:
        self.bloom.clear()
        self.redis.delete(self.visited_key)
        logger.info("Deduplicator cleared")
