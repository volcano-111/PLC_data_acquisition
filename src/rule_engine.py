from __future__ import annotations

import json
import logging
from datetime import datetime
from typing import Optional

import redis.asyncio as redis

logger = logging.getLogger(__name__)

COOLDOWN_KEY_PREFIX = "alert:cooldown"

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
        sync_queue_ttl: int = 604800,
    ):
        self.redis = redis_client
        self.sync_queue_ttl = sync_queue_ttl
        self._rules: list[dict] = []
        self._field_index_map: dict[int, str] = {}
        self._last_triggered: dict[str, datetime] = {}
        self._default_cooldown = default_cooldown_sec
        self._last_cooldown_cleanup: Optional[datetime] = None
        self._alert_callback = None

    def on_alert(self, callback):
        """设置告警回调，接收 alert dict。"""
        self._alert_callback = callback

    def update_rules(self, rules: list[dict]):
        """热更新规则列表。"""
        self._rules = rules
        logger.info("rules updated: count=%d", len(rules))

    def update_field_map(self, registers: list[dict]):
        """更新寄存器 index→name 映射。"""
        self._field_index_map = {r["field_index"]: r["field_name"] for r in registers}

    async def evaluate(self, raw_data: dict) -> list[dict]:
        """对一条原始采集数据执行所有规则，返回触发的告警列表。"""
        registers = raw_data.get("registers", {})
        if not self._rules or not registers:
            return []

        triggered = []
        now = datetime.now()

        # 定期清理已过期的 cooldown 记录，防止内存泄漏
        self._cleanup_stale_cooldowns(now)

        for rule in self._rules:
            if not rule.get("enabled", True):
                continue

            register_index = rule.get("register_index")
            condition = rule.get("condition", "gt")
            threshold = rule.get("threshold")
            rule_id = rule.get("id", rule.get("rule_name", ""))

            value = None
            if register_index is not None and register_index in self._field_index_map:
                name = self._field_index_map[register_index]
                value = registers.get(name)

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
                cooldown = rule.get("cooldown_seconds", self._default_cooldown)

                # 先查本地内存，没有再查 Redis（重启后恢复）
                last = self._last_triggered.get(cooldown_key)
                if last is None:
                    last = await self._load_cooldown(cooldown_key)
                    if last is not None:
                        self._last_triggered[cooldown_key] = last

                if last and (now - last).total_seconds() < cooldown:
                    continue

                self._last_triggered[cooldown_key] = now
                await self._save_cooldown(cooldown_key, now, cooldown)

                alert = {
                    "plc_id": raw_data["plc_id"],
                    "alert_rule_id": rule.get("id"),
                    "register_index": register_index,
                    "threshold_value": threshold,
                    "actual_value": value,
                    "alert_type": condition,
                    "severity": rule.get("severity", "warning"),
                    "message": self._format_message(
                        rule.get("message_template"), value, threshold
                    ),
                    "triggered_at": now.isoformat(),
                }
                triggered.append(alert)

                await self._push_alert(alert)
                if self._alert_callback:
                    await self._alert_callback(alert)

        return triggered

    def _cleanup_stale_cooldowns(self, now: datetime):
        """每 5 分钟清理已过期的 cooldown 记录，防止内存泄漏。"""
        if self._last_cooldown_cleanup is not None:
            if (now - self._last_cooldown_cleanup).total_seconds() < 300:
                return
        self._last_cooldown_cleanup = now

        max_cooldown = max(
            (r.get("cooldown_seconds", self._default_cooldown) for r in self._rules),
            default=self._default_cooldown,
        )
        stale = [
            k for k, t in self._last_triggered.items()
            if (now - t).total_seconds() > max_cooldown * 2
        ]
        for k in stale:
            del self._last_triggered[k]

        if stale:
            logger.debug("cleaned %d stale cooldown entries", len(stale))

    @staticmethod
    def _format_message(template: str | None, value: float, threshold: float) -> str:
        if not template:
            return ""
        try:
            return template.format(value=value, threshold=threshold)
        except (KeyError, ValueError):
            return template

    async def _push_alert(self, alert: dict):
        payload = json.dumps({"type": "alert_record", "data": alert}, ensure_ascii=False)
        await self.redis.rpush("sync:queue", payload)
        await self.redis.expire("sync:queue", self.sync_queue_ttl)
        logger.info("alert triggered: plc=%s rule=%d val=%.2f thresh=%.2f",
                     alert["plc_id"], alert.get("alert_rule_id"),
                     alert["actual_value"], alert["threshold_value"])

    def _cooldown_redis_key(self, cooldown_key: str) -> str:
        return f"{COOLDOWN_KEY_PREFIX}:{cooldown_key}"

    async def _save_cooldown(self, cooldown_key: str, now: datetime, cooldown_sec: int):
        """将冷却时间戳写入 Redis，TTL 为冷却时长，重启后可恢复。"""
        try:
            rk = self._cooldown_redis_key(cooldown_key)
            await self.redis.set(rk, now.isoformat(), ex=max(cooldown_sec, 60))
        except Exception:
            logger.debug("failed to save cooldown to redis", exc_info=True)

    async def _load_cooldown(self, cooldown_key: str) -> Optional[datetime]:
        """从 Redis 读取冷却时间戳。"""
        try:
            rk = self._cooldown_redis_key(cooldown_key)
            val = await self.redis.get(rk)
            if val:
                return datetime.fromisoformat(val).replace(tzinfo=None)
        except Exception:
            logger.debug("failed to load cooldown from redis", exc_info=True)
        return None
