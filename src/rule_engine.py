import json
import logging
from datetime import datetime, timezone
from typing import Optional

import redis.asyncio as redis

logger = logging.getLogger(__name__)

CONDITIONS = {
    "gt": lambda v, t: v > t,
    "lt": lambda v, t: v < t,
    "ge": lambda v, t: v >= t,
    "le": lambda v, t: v <= t,
    "eq": lambda v, t: v == t,
    "ne": lambda v, t: v != t,
}


class RuleEngine:
    """规则引擎：从云端拉取阈值规则，实时比对 register 值，触发报警。"""

    def __init__(
        self,
        redis_client: redis.Redis,
        default_cooldown_sec: int = 60,
    ):
        self.redis = redis_client
        self._rules: list[dict] = []
        self._last_triggered: dict[str, datetime] = {}
        self._default_cooldown = default_cooldown_sec
        self._alert_callback = None

    def on_alert(self, callback):
        """设置告警回调，接收 alert dict。"""
        self._alert_callback = callback

    def update_rules(self, rules: list[dict]):
        """热更新规则列表。"""
        self._rules = rules
        logger.info("rules updated: count=%d", len(rules))

    async def evaluate(self, raw_data: dict) -> list[dict]:
        """对一条原始采集数据执行所有规则，返回触发的告警列表。"""
        registers = raw_data.get("registers", {})
        if not self._rules or not registers:
            return []

        triggered = []
        now = datetime.now(timezone.utc)

        for rule in self._rules:
            if not rule.get("enabled", True):
                continue

            register_index = rule.get("register_index")
            register_name = rule.get("register_name")
            condition = rule.get("condition", "gt")
            threshold = rule.get("threshold")
            rule_id = rule.get("id", rule.get("rule_name", ""))

            value = None
            if register_name and register_name in registers:
                value = registers[register_name]
            elif register_index is not None:
                for name, val in registers.items():
                    # 通过 register_index 匹配（备选方案）
                    idx_key = f"reg_{register_index}"
                    if name == idx_key or name.startswith(f"r{register_index}"):
                        value = val
                        break

            if value is None or threshold is None:
                continue

            try:
                value = float(value)
                threshold = float(threshold)
            except (TypeError, ValueError):
                continue

            fn = CONDITIONS.get(condition)
            if fn is None:
                continue

            if fn(value, threshold):
                cooldown_key = f"{rule.get('plc_id','')}:{rule_id}:{register_index}"
                last = self._last_triggered.get(cooldown_key)
                cooldown = rule.get("cooldown_seconds", self._default_cooldown)
                if last and (now - last).total_seconds() < cooldown:
                    continue

                self._last_triggered[cooldown_key] = now

                alert = {
                    "plc_id": raw_data["plc_id"],
                    "alert_rule_id": rule.get("id"),
                    "register_index": register_index,
                    "threshold_value": threshold,
                    "actual_value": value,
                    "alert_type": condition,
                    "severity": rule.get("severity", "warning"),
                    "message": (rule.get("message_template", "").format(
                        value=value, threshold=threshold
                    )),
                    "triggered_at": now.isoformat(),
                }
                triggered.append(alert)

                await self._push_alert(alert)
                if self._alert_callback:
                    await self._alert_callback(alert)

        return triggered

    async def _push_alert(self, alert: dict):
        payload = json.dumps({"type": "alert_record", "data": alert}, ensure_ascii=False)
        await self.redis.rpush("sync:queue", payload)
        logger.info("alert triggered: plc=%s rule=%d val=%.2f thresh=%.2f",
                     alert["plc_id"], alert.get("alert_rule_id"),
                     alert["actual_value"], alert["threshold_value"])
