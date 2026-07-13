from __future__ import annotations

import asyncio
import json
import logging
from datetime import datetime
from typing import Optional

import asyncpg
import redis.asyncio as redis

logger = logging.getLogger(__name__)


def _parse_ts(val):
    if isinstance(val, datetime):
        return val.replace(tzinfo=None)
    if isinstance(val, str):
        try:
            return datetime.fromisoformat(val.replace("Z", "+00:00")).replace(tzinfo=None)
        except (ValueError, TypeError):
            pass
    return datetime.now().replace(tzinfo=None)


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
        self.plc_id: str = ""
        self.raspi_name: str = ""
        self.batch_size = batch_size
        self.sync_interval = sync_interval
        self._running = True
        self._online = True
        self._backoff = 0

    def update_identity(self, plc_id: str = "", raspi_name: str = ""):
        self.plc_id = plc_id or ""
        self.raspi_name = raspi_name or ""

    @property
    def online(self) -> bool:
        return self._online

    async def sync_loop(self):
        """主同步循环。队列积压时自动增大批次加速追赶。PG 断开时指数退避。"""
        self._running = True

        while self._running:
            try:
                # 自适应批次大小：队列越深，一次处理越多
                qlen = await self.redis.llen("sync:queue")
                if qlen > 5000:
                    effective_batch = min(self.batch_size * 5, 500)
                elif qlen > 1000:
                    effective_batch = min(self.batch_size * 2, 300)
                else:
                    effective_batch = self.batch_size

                count = await self._flush_batch(effective_batch)
                if count > 0:
                    logger.debug("synced %d records (qlen=%d)", count, qlen)
                if qlen > 1000:
                    logger.warning("sync queue backlog: %d items, catchup in progress", qlen)
                await self.redis.set("sync:status", "ok", ex=60)
                self._online = True
                self._backoff = 0
                await asyncio.sleep(self.sync_interval)
            except (OSError, asyncpg.PostgresError) as e:
                self._online = False
                self._backoff = min(self._backoff + 1, 6)
                wait = self.sync_interval * (2 ** self._backoff)
                logger.error("sync failed (offline): %s — retry in %ds", e, wait)
                try:
                    await self.redis.set("sync:status", "offline", ex=60)
                except Exception:
                    pass
                await asyncio.sleep(wait)
            except Exception:
                logger.exception("sync unexpected error")
                self._online = False
                await asyncio.sleep(self.sync_interval)

    async def _flush_batch(self, batch_limit: Optional[int] = None) -> int:
        """拉取并写入一批数据。先窥视再写库，写库成功后才出队，防止数据丢失。"""
        if batch_limit is None:
            batch_limit = self.batch_size
        raw_items = await self.redis.lrange("sync:queue", 0, batch_limit - 1)
        if not raw_items:
            return 0

        items: list[dict] = []
        invalid_count = 0
        for raw in raw_items:
            try:
                items.append(json.loads(raw))
            except json.JSONDecodeError:
                invalid_count += 1
                logger.warning("invalid json in sync queue (%d in this batch)", invalid_count)

        if invalid_count:
            logger.error(
                "dropped %d invalid json entries from sync queue (total batch=%d)",
                invalid_count, len(raw_items),
            )

        if not items:
            # 全是无效 JSON，直接从队列删除，避免无限循环
            try:
                await self.redis.ltrim("sync:queue", len(raw_items), -1)
            except OSError:
                logger.warning("failed to trim invalid entries from sync queue")
            return 0

        # 写库成功后才从队列移除
        async with self.pg.acquire() as conn:
            await self._write_batch(conn, items)

        # ltrim 失败不抛异常：数据已写入 PG，队列残留只会导致重复（at-least-once 可接受）
        try:
            await self.redis.ltrim("sync:queue", len(raw_items), -1)
        except OSError:
            logger.error(
                "ltrim failed after pg write: %d items will be re-synced next cycle (duplicates possible)",
                len(items),
            )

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
                "INSERT INTO production_snapshot (plc_id, register_values, collected_at) VALUES ($1,$2::jsonb,$3::timestamp)",
                [(s["plc_id"], json.dumps(s.get("register_values", {})), _parse_ts(s.get("collected_at"))) for s in snapshots],
            )
        if status_events:
            await conn.executemany(
                "INSERT INTO status_events (plc_id, coil_idx, coil_name, old_status, new_status, triggered_at) VALUES ($1,$2,$3,$4,$5,$6::timestamp)",
                [(e["plc_id"], e.get("coil_idx", 0), e.get("coil_name", ""), e.get("old_status"), e.get("new_status"), _parse_ts(e.get("triggered_at"))) for e in status_events],
            )
        if alerts:
            await conn.executemany(
                "INSERT INTO alert_records (plc_id, alert_rule_id, register_index, threshold_value, actual_value, alert_type, severity, message, triggered_at) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9::timestamp)",
                [(a["plc_id"], a.get("alert_rule_id"), a.get("register_index"), a.get("threshold_value"), a.get("actual_value"), a.get("alert_type"), a.get("severity", "warning"), a.get("message", ""), _parse_ts(a.get("triggered_at"))) for a in alerts],
            )

    async def heartbeat_loop(self, interval: int = 30):
        """心跳上报：写入 cluster_status 表。"""
        fail_count = 0
        while self._running:
            await asyncio.sleep(interval)
            try:
                qlen = await self.redis.llen("sync:queue")
                async with self.pg.acquire() as conn:
                    await conn.execute(
                        """INSERT INTO cluster_status
                           (raspi_id, raspi_name, plc_id, online_status, sync_queue_length, last_heartbeat, updated_at)
                           VALUES ($1, $2, $3, true, $4, NOW(), NOW())
                           ON CONFLICT (raspi_id) DO UPDATE SET
                           raspi_name = EXCLUDED.raspi_name,
                           plc_id = EXCLUDED.plc_id,
                           online_status = EXCLUDED.online_status,
                           sync_queue_length = EXCLUDED.sync_queue_length,
                           last_heartbeat = EXCLUDED.last_heartbeat,
                           updated_at = NOW()""",
                        self.raspi_id, self.raspi_name or None, self.plc_id or None, qlen,
                    )
                fail_count = 0
            except Exception:
                fail_count += 1
                if fail_count == 1:
                    logger.warning("heartbeat failed", exc_info=True)
                elif fail_count % 10 == 0:
                    logger.warning("heartbeat failed (%d consecutive failures)", fail_count)

    async def drain(self):
        """shutdown 前尽量清空队列，最多尝试 30 秒。"""
        loop = asyncio.get_running_loop()
        deadline = loop.time() + 30
        total = 0
        while loop.time() < deadline:
            try:
                count = await self._flush_batch(batch_limit=500)
                total += count
                if count == 0:
                    break
            except Exception:
                break
        if total:
            logger.info("shutdown drain: synced %d remaining records", total)

    async def stop(self):
        self._running = False
