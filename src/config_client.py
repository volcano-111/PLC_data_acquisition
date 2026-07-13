import asyncio
import logging
from typing import Optional

import asyncpg
import redis.asyncio as redis

logger = logging.getLogger(__name__)


class ConfigClient:
    """配置管理客户端：30秒轮询 config_version，版本变更时热更新寄存器/线圈配置。"""

    def __init__(
        self,
        pg_pool: asyncpg.Pool,
        redis_client: redis.Redis,
        raspi_id: str,
        poll_interval: int = 30,
    ):
        self.pg = pg_pool
        self.redis = redis_client
        self.raspi_id = raspi_id
        self.poll_interval = poll_interval
        self._local_version: int = 0
        self._running = False
        self._backoff = 0
        self._on_config_update = None

    @property
    def local_version(self) -> int:
        return self._local_version

    def on_update(self, callback):
        """配置更新回调，接收 (config, fields) 两个 dict。"""
        self._on_config_update = callback

    async def poll_loop(self):
        self._running = True

        # 启动时立即拉取一次，然后获取本地版本用于后续比较
        await self._initial_load()

        while self._running:
            await asyncio.sleep(self.poll_interval)
            try:
                await self._check_and_reload()
                self._backoff = 0
            except (OSError, asyncpg.PostgresError) as e:
                self._backoff = min(self._backoff + 1, 5)
                wait = self.poll_interval * (2 ** self._backoff)
                logger.warning("config poll failed: %s — retry in %ds", e, wait)
                await asyncio.sleep(wait)
            except Exception:
                logger.exception("config poll unexpected error")

    async def _initial_load(self):
        """启动时强制拉取配置。"""
        try:
            await self._check_and_reload()
        except Exception as e:
            logger.error("initial config load failed: %s", e)

    async def _check_and_reload(self):
        """检查版本号，变更时拉取。单连接事务保证版本号与配置一致。"""
        async with self.pg.acquire() as conn:
            async with conn.transaction():
                row = await conn.fetchrow(
                    "SELECT config_version FROM plc_config WHERE raspi_id = $1",
                    self.raspi_id,
                )
                if row is None:
                    logger.warning("no config found for raspi_id=%s", self.raspi_id)
                    return

                remote_version = row["config_version"]
                if remote_version <= self._local_version:
                    return

                logger.info(
                    "config version changed: %d -> %d, reloading",
                    self._local_version, remote_version,
                )

                config = await conn.fetchrow(
                    """SELECT plc_id, plc_name, ip_address, port, scan_interval_ms
                       FROM plc_config WHERE raspi_id = $1""",
                    self.raspi_id,
                )
                if config is None:
                    return

                plc_id = config["plc_id"]
                field_rows = await conn.fetch(
                    """SELECT field_index, field_type, field_name, unit, description,
                              is_production_field, is_status_field, agg_mode, data_type
                       FROM plc_field_config
                       WHERE plc_id = $1 AND enabled = TRUE
                       ORDER BY field_type, field_index""",
                    plc_id,
                )

        registers = [
            {
                "field_index": r["field_index"],
                "field_name": r["field_name"],
                "unit": r["unit"],
                "is_production_field": r["is_production_field"],
                "agg_mode": r.get("agg_mode", "last"),
                "data_type": r.get("data_type", "uint16"),
            }
            for r in field_rows if r["field_type"] == "register"
        ]
        coils = [
            {
                "field_index": c["field_index"],
                "field_name": c["field_name"],
                "is_status_field": c["is_status_field"],
            }
            for c in field_rows if c["field_type"] == "coil"
        ]

        # 缓存到 Redis，1 小时 TTL 防止永久占用内存
        pipe = self.redis.pipeline()
        cfg_key = f"config:plc:{plc_id}"
        ver_key = f"config:version:{self.raspi_id}"
        for k, v in dict(config).items():
            pipe.hset(cfg_key, k, str(v) if v is not None else "")
        pipe.expire(cfg_key, 3600)
        pipe.set(ver_key, remote_version)
        pipe.expire(ver_key, 3600)
        await pipe.execute()

        # 回调通知
        if self._on_config_update:
            await self._on_config_update(plc_id, dict(config), registers, coils)

        self._local_version = remote_version
        logger.info(
            "config reloaded: plc=%s registers=%d coils=%d version=%d",
            plc_id, len(registers), len(coils), remote_version,
        )

    async def stop(self):
        self._running = False
