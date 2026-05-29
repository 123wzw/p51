import json
import logging
import time
from typing import Optional, Dict, Any
from flask import Flask, request, jsonify
from utils.redis_client import RedisClient
from deduplicator import Deduplicator
from scheduler import Scheduler
from fetcher import Fetcher
from parse_rule_manager import ParseRuleManager
from config import QUEUE_HIGH, QUEUE_NORMAL, QUEUE_LOW

logger = logging.getLogger(__name__)


class CrawlerAPI:
    def __init__(
        self,
        redis_client: RedisClient = None,
        deduplicator: Deduplicator = None,
        scheduler: Scheduler = None,
        fetcher: Fetcher = None,
        parse_rule_manager: ParseRuleManager = None,
        host: str = "0.0.0.0",
        port: int = 5000,
    ):
        self.redis = redis_client or RedisClient()
        self.deduplicator = deduplicator or Deduplicator(redis_client=self.redis)
        self.scheduler = scheduler or Scheduler(
            redis_client=self.redis, deduplicator=self.deduplicator
        )
        self.fetcher = fetcher
        self.parse_rule_manager = parse_rule_manager or ParseRuleManager(
            redis_client=self.redis
        )
        self.host = host
        self.port = port

        self.app = Flask(__name__)
        self._register_routes()

    def _register_routes(self) -> None:
        @self.app.route("/rules", methods=["GET"])
        def get_rules():
            rule_sets = self.parse_rule_manager.get_all_rule_sets()
            return jsonify({
                "success": True,
                "version": self.parse_rule_manager.get_rules_version(),
                "count": len(rule_sets),
                "rule_sets": [rs.to_dict() for rs in rule_sets],
            })

        @self.app.route("/rules/<rule_set_id>", methods=["GET"])
        def get_rule(rule_set_id):
            rule_set = self.parse_rule_manager.get_rule_set(rule_set_id)
            if not rule_set:
                return jsonify({"success": False, "error": "Rule set not found"}), 404
            return jsonify({"success": True, "rule_set": rule_set.to_dict()})

        @self.app.route("/rules", methods=["POST"])
        def add_rule():
            data = request.get_json()
            if not data:
                return jsonify({"success": False, "error": "Invalid JSON"}), 400

            try:
                rule_set = self.parse_rule_manager.add_rule_set(data)
                if rule_set:
                    self._notify_fetcher_reload()
                    return jsonify({
                        "success": True,
                        "message": "Rule set added",
                        "rule_set_id": rule_set.id,
                        "version": self.parse_rule_manager.get_rules_version(),
                    }), 201
                else:
                    return jsonify({"success": False, "error": "No valid rules in rule set"}), 400
            except Exception as e:
                logger.error(f"Error adding rule set: {e}")
                return jsonify({"success": False, "error": str(e)}), 500

        @self.app.route("/rules/<rule_set_id>", methods=["PUT"])
        def update_rule(rule_set_id):
            data = request.get_json()
            if not data:
                return jsonify({"success": False, "error": "Invalid JSON"}), 400

            try:
                rule_set = self.parse_rule_manager.update_rule_set(rule_set_id, data)
                if rule_set:
                    self._notify_fetcher_reload()
                    return jsonify({
                        "success": True,
                        "message": "Rule set updated",
                        "rule_set_id": rule_set.id,
                        "version": self.parse_rule_manager.get_rules_version(),
                    })
                else:
                    return jsonify({"success": False, "error": "Rule set not found or invalid"}), 404
            except Exception as e:
                logger.error(f"Error updating rule set: {e}")
                return jsonify({"success": False, "error": str(e)}), 500

        @self.app.route("/rules/<rule_set_id>", methods=["DELETE"])
        def delete_rule(rule_set_id):
            try:
                if self.parse_rule_manager.delete_rule_set(rule_set_id):
                    self._notify_fetcher_reload()
                    return jsonify({
                        "success": True,
                        "message": "Rule set deleted",
                        "version": self.parse_rule_manager.get_rules_version(),
                    })
                else:
                    return jsonify({"success": False, "error": "Rule set not found"}), 404
            except Exception as e:
                logger.error(f"Error deleting rule set: {e}")
                return jsonify({"success": False, "error": str(e)}), 500

        @self.app.route("/rules/reload", methods=["POST"])
        def reload_rules():
            self.parse_rule_manager.reload_rules()
            self._notify_fetcher_reload()
            return jsonify({
                "success": True,
                "message": "Rules reloaded",
                "version": self.parse_rule_manager.get_rules_version(),
            })

        @self.app.route("/urls", methods=["POST"])
        def add_urls():
            data = request.get_json()
            if not data:
                return jsonify({"success": False, "error": "Invalid JSON"}), 400

            urls = data.get("urls", [])
            priority = data.get("priority", 1)
            metadata = data.get("metadata", {})
            depth = data.get("depth", 0)

            if not urls:
                return jsonify({"success": False, "error": "No URLs provided"}), 400

            try:
                count = 0
                for url in urls:
                    if self.scheduler.add_url(url, priority=priority, metadata=metadata, depth=depth):
                        count += 1

                return jsonify({
                    "success": True,
                    "message": f"Added {count}/{len(urls)} URLs",
                    "added": count,
                    "total": len(urls),
                    "priority": priority,
                })
            except Exception as e:
                logger.error(f"Error adding URLs: {e}")
                return jsonify({"success": False, "error": str(e)}), 500

        @self.app.route("/stats", methods=["GET"])
        def get_stats():
            try:
                queue_stats = self._get_queue_stats()
                visited_count = self.deduplicator.get_visited_count()
                scheduled_count = self.scheduler.get_scheduled_count()

                fetcher_stats = {}
                if self.fetcher:
                    fetcher_stats = self.fetcher.stats

                dedup_stats = self._calculate_dedup_stats(visited_count, scheduled_count)

                return jsonify({
                    "success": True,
                    "timestamp": time.time(),
                    "queues": queue_stats,
                    "crawler": {
                        "visited_count": visited_count,
                        "scheduled_count": scheduled_count,
                        "dedup_rate": dedup_stats["dedup_rate"],
                        "dedup_count": dedup_stats["dedup_count"],
                    },
                    "fetcher": fetcher_stats,
                    "proxy_pool": {
                        "count": self._get_proxy_count(),
                    },
                    "parse_rules": {
                        "count": len(self.parse_rule_manager.get_all_rule_sets()),
                        "version": self.parse_rule_manager.get_rules_version(),
                    },
                })
            except Exception as e:
                logger.error(f"Error getting stats: {e}")
                return jsonify({"success": False, "error": str(e)}), 500

        @self.app.route("/health", methods=["GET"])
        def health_check():
            try:
                redis_status = self.redis.exists("health_check") is not None
                return jsonify({
                    "success": True,
                    "status": "healthy",
                    "redis": "connected" if redis_status else "disconnected",
                    "timestamp": time.time(),
                })
            except Exception as e:
                return jsonify({
                    "success": False,
                    "status": "unhealthy",
                    "error": str(e),
                }), 503

    def _get_queue_stats(self) -> Dict[str, Any]:
        try:
            import pika
            from config import RABBITMQ_HOST, RABBITMQ_PORT, RABBITMQ_USER, RABBITMQ_PASSWORD

            credentials = pika.PlainCredentials(RABBITMQ_USER, RABBITMQ_PASSWORD)
            params = pika.ConnectionParameters(
                host=RABBITMQ_HOST,
                port=RABBITMQ_PORT,
                credentials=credentials,
                heartbeat=30,
            )
            connection = pika.BlockingConnection(params)
            channel = connection.channel()

            queues = {
                "high": QUEUE_HIGH,
                "normal": QUEUE_NORMAL,
                "low": QUEUE_LOW,
            }

            stats = {}
            total_messages = 0

            for name, queue_name in queues.items():
                try:
                    result = channel.queue_declare(
                        queue=queue_name,
                        durable=True,
                        passive=True,
                    )
                    message_count = result.method.message_count
                    stats[name] = {
                        "queue": queue_name,
                        "messages": message_count,
                    }
                    total_messages += message_count
                except Exception:
                    stats[name] = {
                        "queue": queue_name,
                        "messages": 0,
                        "error": "Queue not found",
                    }

            stats["total"] = total_messages
            connection.close()
            return stats

        except Exception as e:
            logger.error(f"Error getting queue stats: {e}")
            return {
                "high": {"messages": 0},
                "normal": {"messages": 0},
                "low": {"messages": 0},
                "total": 0,
                "error": str(e),
            }

    def _calculate_dedup_stats(self, visited_count: int, scheduled_count: int) -> Dict[str, Any]:
        total_processed = visited_count + scheduled_count
        dedup_count = scheduled_count
        dedup_rate = (dedup_count / total_processed * 100) if total_processed > 0 else 0.0

        return {
            "dedup_count": dedup_count,
            "dedup_rate": round(dedup_rate, 2),
        }

    def _get_proxy_count(self) -> int:
        try:
            from config import PROXY_POOL_KEY
            proxies = self.redis.smembers(PROXY_POOL_KEY)
            return len(proxies)
        except Exception:
            return 0

    def _notify_fetcher_reload(self) -> None:
        if self.fetcher:
            try:
                self.fetcher.reload_parse_rules()
            except Exception as e:
                logger.error(f"Error notifying fetcher: {e}")

    def run(self) -> None:
        logger.info(f"Starting API server on {self.host}:{self.port}")
        self.app.run(
            host=self.host,
            port=self.port,
            debug=False,
            use_reloader=False,
        )

    def stop(self) -> None:
        logger.info("API server stopped")
