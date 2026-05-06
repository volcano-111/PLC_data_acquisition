import json
import logging
from datetime import datetime, timezone
from typing import Optional

import redis.asyncio as redis

logger = logging.getLogger(__name__)


class EdgeProcessor:
    """边缘聚合与变化检测服务。

    - register 值: 1秒窗口聚合，每 N 秒快照一条
    - coil 值:   每次采集做变化检测，仅在状态翻转时生成事件
    - 两类报文按 type 区分写入 sync:queue
    """

    def __init__(
        self,
        redis_client: redis.Redis,
        snapshot_interval: int = 5,
        queue_maxlen: int = 200000,
        queue_warn_ratio: float = 0.8,
    ):
        self.redis = redis_client
        self.snapshot_interval = snapshot_interval
        self.queue_maxlen = queue_maxlen
        self.queue_warn_ratio = queue_warn_ratio
        self._raw_buffer: list[dict] = []
        self._prev_coils: dict[str, bool] = {}
        self._last_snapshot_time: Optional[datetime] = None
        self._queue_full = False

    @property
    def queue_full(self) -> bool:
        return self._queue_full

    async def ingest(self, raw_data: dict) -> None:
        """接收一条采集原始数据。"""
        self._raw_buffer.append(raw_data)
        now = datetime.now(timezone.utc)

        # --- 线圈变化检测（每次采集都检查） ---
        coils = raw_data.get("coils", {})
        for coil_name, status in coils.items():
            if isinstance(status, bool):
                prev = self._prev_coils.get(coil_name)
                if prev is not None and prev != status:
                    await self._push_event(
                        {
                            "plc_id": raw_data["plc_id"],
                            "coil_name": coil_name,
                            "old_status": prev,
                            "new_status": status,
                            "triggered_at": now.isoformat(),
                        },
                        "status_event",
                    )
                self._prev_coils[coil_name] = status

        # --- 产量快照（每 snapshot_interval 秒一次） ---
        if (
            self._last_snapshot_time is None
            or (now - self._last_snapshot_time).total_seconds() >= self.snapshot_interval
        ):
            snapshot = self._make_snapshot()
            if snapshot:
                await self._push_event(snapshot, "production_snapshot")
            self._last_snapshot_time = now
            self._raw_buffer = []

    def _make_snapshot(self) -> Optional[dict]:
        if not self._raw_buffer:
            return None
        latest = self._raw_buffer[-1]
        return {
            "plc_id": latest["plc_id"],
            "register_values": latest.get("registers", {}),
            "collected_at": latest["timestamp"].isoformat(),
        }

    async def _push_event(self, data: dict, event_type: str) -> None:
        """将事件推入 sync:queue。容量超限时拒绝写入并置满标志。"""
        if self._queue_full:
            logger.warning("sync queue full, dropping %s", event_type)
            return

        qlen = await self.redis.llen("sync:queue")
        if qlen >= self.queue_maxlen:
            self._queue_full = True
            logger.error("sync queue reached maxlen=%d, pausing ingestion", self.queue_maxlen)
            return

        if qlen >= int(self.queue_maxlen * self.queue_warn_ratio):
            logger.warning(
                "sync queue high water: %d/%d (%.0f%%)",
                qlen, self.queue_maxlen, qlen / self.queue_maxlen * 100,
            )

        payload = json.dumps({"type": event_type, "data": data}, ensure_ascii=False)
        await self.redis.rpush("sync:queue", payload)

    async def check_queue_health(self) -> bool:
        """返回 True 表示队列健康可继续采集。"""
        qlen = await self.redis.llen("sync:queue")
        if qlen >= self.queue_maxlen:
            self._queue_full = True
            return False
        self._queue_full = False
        return True
