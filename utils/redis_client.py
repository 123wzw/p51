import redis
from typing import Optional, Any, List, Set
import json
import time
import uuid
from contextlib import contextmanager
from config import REDIS_HOST, REDIS_PORT, REDIS_PASSWORD, REDIS_DB


class RedisClient:
    _instance: Optional["RedisClient"] = None

    def __new__(cls, *args, **kwargs):
        if cls._instance is None:
            cls._instance = super().__new__(cls)
            cls._instance._initialized = False
        return cls._instance

    def __init__(
        self,
        host: str = REDIS_HOST,
        port: int = REDIS_PORT,
        password: Optional[str] = REDIS_PASSWORD,
        db: int = REDIS_DB,
    ):
        if self._initialized:
            return
        self._pool = redis.ConnectionPool(
            host=host,
            port=port,
            password=password,
            db=db,
            decode_responses=True,
            max_connections=50,
        )
        self._client = redis.Redis(connection_pool=self._pool)
        self._initialized = True

    @property
    def client(self) -> redis.Redis:
        return self._client

    def set(self, key: str, value: Any, ex: Optional[int] = None) -> None:
        if isinstance(value, (dict, list)):
            value = json.dumps(value, ensure_ascii=False)
        self._client.set(key, value, ex=ex)

    def get(self, key: str, default: Any = None) -> Any:
        value = self._client.get(key)
        if value is None:
            return default
        try:
            return json.loads(value)
        except (json.JSONDecodeError, TypeError):
            return value

    def hset(self, name: str, key: str, value: Any) -> None:
        if isinstance(value, (dict, list)):
            value = json.dumps(value, ensure_ascii=False)
        self._client.hset(name, key, value)

    def hget(self, name: str, key: str, default: Any = None) -> Any:
        value = self._client.hget(name, key)
        if value is None:
            return default
        try:
            return json.loads(value)
        except (json.JSONDecodeError, TypeError):
            return value

    def hgetall(self, name: str) -> dict:
        raw = self._client.hgetall(name)
        result = {}
        for k, v in raw.items():
            try:
                result[k] = json.loads(v)
            except (json.JSONDecodeError, TypeError):
                result[k] = v
        return result

    def sadd(self, name: str, *values: Any) -> None:
        self._client.sadd(name, *values)

    def sismember(self, name: str, value: Any) -> bool:
        return self._client.sismember(name, value)

    def smembers(self, name: str) -> Set[str]:
        return self._client.smembers(name)

    def zadd(self, name: str, mapping: dict) -> None:
        self._client.zadd(name, mapping)

    def zpopmin(self, name: str, count: int = 1) -> List:
        return self._client.zpopmin(name, count)

    def zcard(self, name: str) -> int:
        return self._client.zcard(name)

    def delete(self, *keys: str) -> None:
        self._client.delete(*keys)

    def incr(self, key: str, amount: int = 1) -> int:
        return self._client.incr(key, amount)

    def exists(self, key: str) -> bool:
        return self._client.exists(key) > 0

    def bit_count(self, key: str) -> int:
        return self._client.bitcount(key)

    def set_bit(self, key: str, offset: int, value: int) -> None:
        self._client.setbit(key, offset, value)

    def get_bit(self, key: str, offset: int) -> int:
        return self._client.getbit(key, offset)

    def flushdb(self) -> None:
        self._client.flushdb()

    def close(self) -> None:
        if self._pool:
            self._pool.disconnect()

    def acquire_lock(self, lock_key: str, timeout: int = 10) -> Optional[str]:
        lock_value = str(uuid.uuid4())
        acquired = self._client.set(
            lock_key,
            lock_value,
            nx=True,
            ex=timeout,
        )
        return lock_value if acquired else None

    def release_lock(self, lock_key: str, lock_value: str) -> bool:
        release_script = """
        if redis.call("get", KEYS[1]) == ARGV[1] then
            return redis.call("del", KEYS[1])
        else
            return 0
        end
        """
        result = self._client.eval(release_script, 1, lock_key, lock_value)
        return result == 1

    @contextmanager
    def distributed_lock(self, lock_key: str, timeout: int = 10, max_wait: float = 5.0):
        start_time = time.time()
        lock_value = None

        while True:
            lock_value = self.acquire_lock(lock_key, timeout)
            if lock_value:
                break
            if time.time() - start_time > max_wait:
                raise TimeoutError(f"Failed to acquire lock: {lock_key}")
            time.sleep(0.1)

        try:
            yield
        finally:
            if lock_value:
                self.release_lock(lock_key, lock_value)

    def eval_lua(self, script: str, keys: list = None, args: list = None) -> Any:
        keys = keys or []
        args = args or []
        return self._client.eval(script, len(keys), *keys, *args)
