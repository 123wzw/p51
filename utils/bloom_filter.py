import math
import mmh3
from utils.redis_client import RedisClient
from config import BLOOM_FILTER_CAPACITY, BLOOM_FILTER_ERROR_RATE, BLOOM_FILTER_KEY


class BloomFilter:
    def __init__(
        self,
        capacity: int = BLOOM_FILTER_CAPACITY,
        error_rate: float = BLOOM_FILTER_ERROR_RATE,
        redis_client: RedisClient = None,
        key: str = BLOOM_FILTER_KEY,
    ):
        self.capacity = capacity
        self.error_rate = error_rate
        self.redis = redis_client or RedisClient()
        self.key = key

        self.bit_size = self._calc_bit_size(capacity, error_rate)
        self.hash_count = self._calc_hash_count(self.bit_size, capacity)

    @staticmethod
    def _calc_bit_size(capacity: int, error_rate: float) -> int:
        return int(-capacity * math.log(error_rate) / (math.log(2) ** 2))

    @staticmethod
    def _calc_hash_count(bit_size: int, capacity: int) -> int:
        return int(bit_size / capacity * math.log(2))

    def _get_offsets(self, item: str) -> list:
        offsets = []
        for i in range(self.hash_count):
            offset = mmh3.hash(item, i) % self.bit_size
            offsets.append(offset)
        return offsets

    def add(self, item: str) -> None:
        offsets = self._get_offsets(item)
        for offset in offsets:
            self.redis.set_bit(self.key, offset, 1)

    def contains(self, item: str) -> bool:
        offsets = self._get_offsets(item)
        for offset in offsets:
            if not self.redis.get_bit(self.key, offset):
                return False
        return True

    def clear(self) -> None:
        self.redis.delete(self.key)

    @property
    def estimated_count(self) -> float:
        bits_set = self.redis.bit_count(self.key)
        if bits_set == 0:
            return 0.0
        return -self.bit_size / self.hash_count * math.log(
            1 - bits_set / self.bit_size
        )

    def __contains__(self, item: str) -> bool:
        return self.contains(item)
