import json
import logging
import re
from typing import Optional, Dict, Any, List
from bs4 import BeautifulSoup
from lxml import etree
from utils.redis_client import RedisClient

logger = logging.getLogger(__name__)

RULES_KEY = "crawler:parse_rules"
RULES_VERSION_KEY = "crawler:parse_rules_version"


class ParseRule:
    def __init__(self, rule_data: dict):
        self.name = rule_data.get("name", "")
        self.selector_type = rule_data.get("type", "css")
        self.selector = rule_data.get("selector", "")
        self.attribute = rule_data.get("attribute", None)
        self.required = rule_data.get("required", False)
        self.default = rule_data.get("default", None)
        self.regex = rule_data.get("regex", None)
        self.multiple = rule_data.get("multiple", False)

    def validate(self) -> bool:
        if not self.selector:
            return False
        if self.selector_type not in ("css", "xpath"):
            return False
        return True

    def to_dict(self) -> dict:
        return {
            "name": self.name,
            "type": self.selector_type,
            "selector": self.selector,
            "attribute": self.attribute,
            "required": self.required,
            "default": self.default,
            "regex": self.regex,
            "multiple": self.multiple,
        }


class ParseRuleSet:
    def __init__(self, rule_set_data: dict):
        self.id = rule_set_data.get("id", "")
        self.name = rule_set_data.get("name", "")
        self.url_pattern = rule_set_data.get("url_pattern", "")
        self.rules: List[ParseRule] = []
        self.enabled = rule_set_data.get("enabled", True)
        self.priority = rule_set_data.get("priority", 0)
        self.created_at = rule_set_data.get("created_at", 0)

        for rule_data in rule_set_data.get("rules", []):
            rule = ParseRule(rule_data)
            if rule.validate():
                self.rules.append(rule)

    def match_url(self, url: str) -> bool:
        if not self.url_pattern:
            return True
        try:
            return bool(re.search(self.url_pattern, url))
        except re.error:
            logger.warning(f"Invalid regex pattern: {self.url_pattern}")
            return False

    def to_dict(self) -> dict:
        return {
            "id": self.id,
            "name": self.name,
            "url_pattern": self.url_pattern,
            "rules": [r.to_dict() for r in self.rules],
            "enabled": self.enabled,
            "priority": self.priority,
            "created_at": self.created_at,
        }


class ParseRuleManager:
    def __init__(self, redis_client: RedisClient = None):
        self.redis = redis_client or RedisClient()
        self._rule_sets: Dict[str, ParseRuleSet] = {}
        self._load_rules()

    def _load_rules(self) -> None:
        raw_data = self.redis.get(RULES_KEY, {})
        if isinstance(raw_data, str):
            try:
                raw_data = json.loads(raw_data)
            except json.JSONDecodeError:
                raw_data = {}

        if isinstance(raw_data, dict):
            for rule_set_id, rule_set_data in raw_data.items():
                rule_set = ParseRuleSet(rule_set_data)
                self._rule_sets[rule_set_id] = rule_set

        logger.info(f"Loaded {len(self._rule_sets)} parse rule sets")

    def _save_rules(self) -> None:
        data = {rs_id: rs.to_dict() for rs_id, rs in self._rule_sets.items()}
        self.redis.set(RULES_KEY, data)
        version = self.redis.incr(RULES_VERSION_KEY)
        logger.info(f"Parse rules saved, version: {version}")

    def add_rule_set(self, rule_set_data: dict) -> Optional[ParseRuleSet]:
        import time

        if not rule_set_data.get("id"):
            rule_set_data["id"] = f"rs_{int(time.time() * 1000)}"

        if not rule_set_data.get("created_at"):
            rule_set_data["created_at"] = time.time()

        rule_set = ParseRuleSet(rule_set_data)
        if not rule_set.rules:
            logger.warning(f"No valid rules in rule set: {rule_set.name}")
            return None

        self._rule_sets[rule_set.id] = rule_set
        self._save_rules()
        logger.info(f"Rule set added: {rule_set.id} ({rule_set.name})")
        return rule_set

    def update_rule_set(self, rule_set_id: str, rule_set_data: dict) -> Optional[ParseRuleSet]:
        if rule_set_id not in self._rule_sets:
            return None

        existing = self._rule_sets[rule_set_id]
        rule_set_data["id"] = rule_set_id
        rule_set_data["created_at"] = existing.created_at

        rule_set = ParseRuleSet(rule_set_data)
        if not rule_set.rules:
            return None

        self._rule_sets[rule_set_id] = rule_set
        self._save_rules()
        logger.info(f"Rule set updated: {rule_set_id}")
        return rule_set

    def delete_rule_set(self, rule_set_id: str) -> bool:
        if rule_set_id not in self._rule_sets:
            return False

        del self._rule_sets[rule_set_id]
        self._save_rules()
        logger.info(f"Rule set deleted: {rule_set_id}")
        return True

    def get_rule_set(self, rule_set_id: str) -> Optional[ParseRuleSet]:
        return self._rule_sets.get(rule_set_id)

    def get_matching_rule_sets(self, url: str) -> List[ParseRuleSet]:
        matched = []
        for rule_set in self._rule_sets.values():
            if rule_set.enabled and rule_set.match_url(url):
                matched.append(rule_set)

        matched.sort(key=lambda rs: rs.priority, reverse=True)
        return matched

    def get_all_rule_sets(self) -> List[ParseRuleSet]:
        return list(self._rule_sets.values())

    def get_rules_version(self) -> int:
        return self.redis.get(RULES_VERSION_KEY, 0)

    def reload_rules(self) -> None:
        self._rule_sets.clear()
        self._load_rules()


class HTMLParser:
    def __init__(self):
        pass

    @staticmethod
    def parse_with_css(html: str, rule: ParseRule) -> Any:
        try:
            soup = BeautifulSoup(html, "lxml")
            elements = soup.select(rule.selector)

            if not elements:
                return rule.default

            if rule.multiple:
                results = []
                for elem in elements:
                    value = elem.get(rule.attribute) if rule.attribute else elem.get_text(strip=True)
                    if value and rule.regex:
                        match = re.search(rule.regex, value)
                        if match:
                            value = match.group(1) if match.groups() else match.group(0)
                    results.append(value)
                return results
            else:
                elem = elements[0]
                value = elem.get(rule.attribute) if rule.attribute else elem.get_text(strip=True)
                if value and rule.regex:
                    match = re.search(rule.regex, value)
                    if match:
                        value = match.group(1) if match.groups() else match.group(0)
                return value

        except Exception as e:
            logger.error(f"CSS selector error: {rule.selector} - {e}")
            return rule.default

    @staticmethod
    def parse_with_xpath(html: str, rule: ParseRule) -> Any:
        try:
            tree = etree.HTML(html)
            elements = tree.xpath(rule.selector)

            if not elements:
                return rule.default

            if rule.multiple:
                results = []
                for elem in elements:
                    if rule.attribute:
                        value = elem.get(rule.attribute)
                    elif isinstance(elem, etree._Element):
                        value = elem.text if elem.text else "".join(elem.itertext())
                    else:
                        value = str(elem)

                    if value and rule.regex:
                        match = re.search(rule.regex, value)
                        if match:
                            value = match.group(1) if match.groups() else match.group(0)
                    results.append(value)
                return results
            else:
                elem = elements[0]
                if rule.attribute:
                    value = elem.get(rule.attribute)
                elif isinstance(elem, etree._Element):
                    value = elem.text if elem.text else "".join(elem.itertext())
                else:
                    value = str(elem)

                if value and rule.regex:
                    match = re.search(rule.regex, value)
                    if match:
                        value = match.group(1) if match.groups() else match.group(0)
                return value

        except Exception as e:
            logger.error(f"XPath selector error: {rule.selector} - {e}")
            return rule.default

    @staticmethod
    def extract_data(html: str, rule_set: ParseRuleSet) -> Dict[str, Any]:
        result = {
            "rule_set_id": rule_set.id,
            "rule_set_name": rule_set.name,
            "data": {},
            "errors": [],
        }

        for rule in rule_set.rules:
            try:
                if rule.selector_type == "css":
                    value = HTMLParser.parse_with_css(html, rule)
                elif rule.selector_type == "xpath":
                    value = HTMLParser.parse_with_xpath(html, rule)
                else:
                    result["errors"].append(f"Unknown selector type: {rule.selector_type}")
                    continue

                if value is None and rule.required:
                    result["errors"].append(f"Required field missing: {rule.name}")

                result["data"][rule.name] = value

            except Exception as e:
                result["errors"].append(f"Rule '{rule.name}' error: {str(e)}")
                if rule.required:
                    result["data"][rule.name] = rule.default

        return result
