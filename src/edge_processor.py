from __future__ import annotations

import json
import logging
from datetime import datetime
from typing import Optional

import redis.asyncio as redis

logger = logging.getLogger(__name__)


class EdgeProcessor:
    """边缘聚合与变化检测服务。

    - register 值: 每 snapshot_interval 秒将 buffer 内原始数据聚合为一行快照
    - coil 值:   每次采集做变化检测，仅在状态翻转时生成事件
    - agg_mode:  'last'=取最新值, 'stats'=取 avg/max/min, 'none'=不写入
    """

    def __init__(
        self,
        redis_client: redis.Redis,
        snapshot_interval: int = 60,
        queue_maxlen: int = 200000,
        queue_warn_ratio: float = 0.8,
        sync_queue_ttl: int = 604800,
    ):
        self.redis = redis_client
        self.snapshot_interval = snapshot_interval
        self.queue_maxlen = queue_maxlen
        self.queue_warn_ratio = queue_warn_ratio
        self.sync_queue_ttl = sync_queue_ttl
        self._raw_buffer: list[dict] = []
        self._prev_coils: dict[str, bool] = {}
        self._agg_modes: dict[str, str] = {}
        self._coil_index_map: dict[str, int] = {}
        self._last_snapshot_time: Optional[datetime] = None
        self._last_pushed_values: Optional[dict] = None
        self._queue_full = False

    @property
    def queue_full(self) -> bool:
        return self._queue_full

    def update_agg_modes(self, registers: list[dict]):
        """从 plc_field_config 同步聚合模式。registers 含 field_name / agg_mode。"""
        self._agg_modes = {}
        for r in registers:
            name = r.get("field_name", "")
            mode = r.get("agg_mode", "last")
            if mode in ("last", "stats", "none"):
                self._agg_modes[name] = mode
        logger.debug("agg_modes updated: %d fields", len(self._agg_modes))

    def update_coil_map(self, coils: list[dict]):
        self._coil_index_map = {c["field_name"]: c["field_index"] for c in coils}
        self._prev_coils.clear()
        logger.debug("coil_map updated: %d coils", len(self._coil_index_map))

    async def ingest(self, raw_data: dict) -> None:
        """接收一条采集原始数据。"""
        self._raw_buffer.append(raw_data)
        now = datetime.now()

        # --- 线圈变化检测（每次采集都检查） ---
        coils = raw_data.get("coils", {})
        for coil_name, status in coils.items():
            if isinstance(status, bool):
                prev = self._prev_coils.get(coil_name)
                if prev is not None and prev != status:
                    await self._push_event(
                        {
                            "plc_id": raw_data["plc_id"],
                            "coil_idx": self._coil_index_map.get(coil_name, 0),
                            "coil_name": coil_name,
                            "old_status": prev,
                            "new_status": status,
                            "triggered_at": now.isoformat(),
                        },
                        "status_event",
                    )
                self._prev_coils[coil_name] = status

        # --- 聚合快照（每 snapshot_interval 秒一次） ---
        if (
            self._last_snapshot_time is None
            or (now - self._last_snapshot_time).total_seconds() >= self.snapshot_interval
        ):
            self._last_snapshot_time = now
            snapshot = self._make_snapshot()
            self._raw_buffer = []
            if snapshot:
                reg_values = snapshot["register_values"]
                if reg_values == self._last_pushed_values:
                    return
                self._last_pushed_values = reg_values
                pushed = await self._push_event(snapshot, "production_snapshot")
                if not pushed:
                    return

    def _make_snapshot(self) -> Optional[dict]:
        """将 buffer 内原始数据聚合为一行。

        agg_mode='last': 只保留最新值  → {"产量": {"last": 120}}
        agg_mode='stats': 统计 avg/max/min → {"温度": {"avg": 43.2, "max": 48, "min": 38}}
        agg_mode='none': 跳过不写入
        """
        if not self._raw_buffer:
            return None

        # 按 field_name 收集所有原始值
        reg_data: dict[str, list] = {}
        for raw in self._raw_buffer:
            for name, val in raw.get("registers", {}).items():
                if name not in reg_data:
                    reg_data[name] = []
                reg_data[name].append(val)

        register_values: dict[str, dict] = {}
        raw_count = len(self._raw_buffer)

        for name, vals in reg_data.items():
            mode = self._agg_modes.get(name, "last")
            if mode == "none":
                continue
            elif mode == "stats":
                numeric = [float(v) for v in vals if isinstance(v, (int, float))]
                if numeric:
                    register_values[name] = {
                        "avg": round(sum(numeric) / len(numeric), 2),
                        "max": max(numeric),
                        "min": min(numeric),
                        "raw_count": len(numeric),
                    }
            else:  # 'last' or default
                register_values[name] = {"last": vals[-1]}

        if not register_values:
            return None

        latest = self._raw_buffer[-1]
        return {
            "plc_id": latest["plc_id"],
            "register_values": register_values,
            "collected_at": latest["timestamp"].isoformat(),
            "raw_count": raw_count,
        }

    async def _push_event(self, data: dict, event_type: str) -> bool:
        """将事件推入 sync:queue。成功返回 True，队列满/丢弃返回 False。"""
        if self._queue_full:
            logger.warning("sync queue full, dropping %s", event_type)
            return False

        qlen = await self.redis.llen("sync:queue")
        if qlen >= self.queue_maxlen:
            self._queue_full = True
            logger.error("sync queue reached maxlen=%d, pausing ingestion", self.queue_maxlen)
            return False

        if qlen >= int(self.queue_maxlen * self.queue_warn_ratio):
            logger.warning(
                "sync queue high water: %d/%d (%.0f%%)",
                qlen, self.queue_maxlen, qlen / self.queue_maxlen * 100,
            )

        payload = json.dumps({"type": event_type, "data": data}, ensure_ascii=False)
        await self.redis.rpush("sync:queue", payload)
        await self.redis.expire("sync:queue", self.sync_queue_ttl)
        return True

    async def check_queue_health(self) -> bool:
        """返回 True 表示队列健康可继续采集。"""
        qlen = await self.redis.llen("sync:queue")
        if qlen >= self.queue_maxlen:
            self._queue_full = True
            return False
        self._queue_full = False
        return True

    async def flush(self):
        """shutdown 前将 buffer 中剩余数据强制生成快照，防止丢失。"""
        if not self._raw_buffer:
            return
        snapshot = self._make_snapshot()
        if snapshot:
            payload = json.dumps({"type": "production_snapshot", "data": snapshot}, ensure_ascii=False)
            await self.redis.rpush("sync:queue", payload)
            await self.redis.expire("sync:queue", self.sync_queue_ttl)
            logger.info("shutdown flush: pushed final snapshot (%d raw records)", len(self._raw_buffer))
        self._raw_buffer = []
