import asyncio
import json
import logging
from datetime import datetime, timezone
from typing import Optional

import asyncpg
import redis.asyncio as redis

logger = logging.getLogger(__name__)


class DataSyncService:
    """数据同步服务：从 sync:queue 批量读取，写入云端 PostgreSQL。"""

    def __init__(
        self,
        redis_client: redis.Redis,
        pg_pool: asyncpg.Pool,
        raspi_id: str,
        batch_size: int = 100,
        sync_interval: int = 5,
    ):
        self.redis = redis_client
        self.pg = pg_pool
        self.raspi_id = raspi_id
        self.batch_size = batch_size
        self.sync_interval = sync_interval
        self._running = False
        self._online = True

    @property
    def online(self) -> bool:
        return self._online

    async def sync_loop(self):
        """主同步循环。"""
        self._running = True

        while self._running:
            await asyncio.sleep(self.sync_interval)
            try:
                count = await self._flush_batch()
                if count > 0:
                    logger.debug("synced %d records", count)
                await self.redis.set("sync:status", "ok", ex=60)
                self._online = True
            except (OSError, asyncpg.PostgresError) as e:
                logger.error("sync failed (offline): %s", e)
                await self.redis.set("sync:status", "offline", ex=60)
                self._online = False
            except Exception:
                logger.exception("sync unexpected error")
                self._online = False

    async def _flush_batch(self) -> int:
        """拉取并写入一批数据。"""
        items: list[dict] = []
        for _ in range(self.batch_size):
            raw = await self.redis.lpop("sync:queue")
            if raw is None:
                break
            try:
                items.append(json.loads(raw))
            except json.JSONDecodeError:
                logger.warning("invalid json in sync queue")
                continue

        if not items:
            return 0

        async with self.pg.acquire() as conn:
            await self._write_batch(conn, items)

        await self._log_sync(len(items), "ok")
        return len(items)

    async def _write_batch(self, conn: asyncpg.Connection, items: list[dict]):
        """分类写入三个表。"""
        snapshots = []
        status_events = []
        alerts = []

        for item in items:
            t = item.get("type")
            d = item.get("data", {})
            if t == "production_snapshot":
                snapshots.append(d)
            elif t == "status_event":
                status_events.append(d)
            elif t == "alert_record":
                alerts.append(d)

        if snapshots:
            await conn.executemany(
                """INSERT INTO production_snapshot (plc_id, register_values, collected_at)
                   VALUES ($1, $2::jsonb, $3::timestamp)""",
                [
                    (
                        s["plc_id"],
                        json.dumps(s.get("register_values", {})),
                        s.get("collected_at", datetime.now(timezone.utc).isoformat()),
                    )
                    for s in snapshots
                ],
            )

        if status_events:
            await conn.executemany(
                """INSERT INTO status_events (plc_id, coil_idx, coil_name, old_status, new_status, triggered_at)
                   VALUES ($1, $2, $3, $4, $5, $6::timestamp)""",
                [
                    (
                        e["plc_id"],
                        e.get("coil_idx", 0),
                        e.get("coil_name", ""),
                        e.get("old_status"),
                        e.get("new_status"),
                        e.get("triggered_at", datetime.now(timezone.utc).isoformat()),
                    )
                    for e in status_events
                ],
            )

        if alerts:
            await conn.executemany(
                """INSERT INTO alert_records
                   (plc_id, alert_rule_id, register_index, threshold_value, actual_value,
                    alert_type, severity, message, triggered_at)
                   VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9::timestamp)""",
                [
                    (
                        a["plc_id"],
                        a.get("alert_rule_id"),
                        a.get("register_index"),
                        a.get("threshold_value"),
                        a.get("actual_value"),
                        a.get("alert_type"),
                        a.get("severity", "warning"),
                        a.get("message", ""),
                        a.get("triggered_at", datetime.now(timezone.utc).isoformat()),
                    )
                    for a in alerts
                ],
            )

    async def _log_sync(self, count: int, status: str):
        try:
            async with self.pg.acquire() as conn:
                await conn.execute(
                    """INSERT INTO sync_records (raspi_id, sync_type, records_count, status, started_at, completed_at)
                       VALUES ($1, 'batch', $2, $3, NOW(), NOW())""",
                    self.raspi_id, count, status,
                )
        except Exception:
            logger.debug("sync record log failed", exc_info=True)

    async def heartbeat_loop(self, interval: int = 30):
        """心跳上报：写入 cluster_status 表。"""
        while self._running:
            await asyncio.sleep(interval)
            try:
                qlen = await self.redis.llen("sync:queue")
                async with self.pg.acquire() as conn:
                    await conn.execute(
                        """INSERT INTO cluster_status
                           (raspi_id, online_status, sync_queue_length, last_heartbeat, updated_at)
                           VALUES ($1, true, $2, NOW(), NOW())
                           ON CONFLICT (raspi_id) DO UPDATE SET
                           online_status = EXCLUDED.online_status,
                           sync_queue_length = EXCLUDED.sync_queue_length,
                           last_heartbeat = EXCLUDED.last_heartbeat,
                           updated_at = NOW()""",
                        self.raspi_id, qlen,
                    )
            except Exception:
                logger.debug("heartbeat failed", exc_info=True)

    async def stop(self):
        self._running = False
