#!/usr/bin/env python3
"""PLC Collector 主入口：串联所有模块。"""

import asyncio
import logging
import os
import signal
import sys
import time

import asyncpg
import redis.asyncio as redis
import yaml

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from collector import PLCCollector
from config_client import ConfigClient
from edge_processor import EdgeProcessor
from monitor import SystemMonitor
from ota import OTAService
from rule_engine import RuleEngine
from sync import DataSyncService

logger = logging.getLogger("main")


def load_settings() -> dict:
    cfg_path = os.environ.get("CONFIG_PATH", "/opt/plc-collector/config/settings.yaml")
    with open(cfg_path) as f:
        raw = f.read()
    # 简单环境变量替换 ${KEY}
    for key, val in os.environ.items():
        raw = raw.replace(f"${{{key}}}", val)

    cfg = yaml.safe_load(raw)
    return cfg


def setup_logging(level: str = "INFO", log_dir: str = "/opt/plc-collector/logs"):
    os.makedirs(log_dir, exist_ok=True)
    logging.basicConfig(
        level=getattr(logging, level.upper(), logging.INFO),
        format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
        handlers=[
            logging.StreamHandler(),
            logging.FileHandler(os.path.join(log_dir, "app.log"), encoding="utf-8"),
        ],
    )


class App:
    def __init__(self, cfg: dict):
        self.cfg = cfg
        self.raspi_id = cfg["raspi"]["id"]

        self.redis: redis.Redis = None
        self.pg_pool: asyncpg.Pool = None

        self.collector: PLCCollector = None
        self.processor: EdgeProcessor = None
        self.rule_engine: RuleEngine = None
        self.sync_svc: DataSyncService = None
        self.config_client: ConfigClient = None
        self.monitor: SystemMonitor = None
        self.ota: OTAService = None

        self._tasks: list[asyncio.Task] = []
        self._shutdown_event = asyncio.Event()

    async def setup(self):
        logger.info("starting plc-collector v%s", self.cfg["app"]["version"])

        self.redis = redis.Redis(
            host=self.cfg["redis"]["host"],
            port=self.cfg["redis"]["port"],
            db=self.cfg["redis"]["db"],
            decode_responses=True,
        )
        await self.redis.ping()
        logger.info("redis connected")

        self.pg_pool = await asyncpg.create_pool(
            host=self.cfg["postgres"]["host"],
            port=self.cfg["postgres"]["port"],
            database=self.cfg["postgres"]["database"],
            user=self.cfg["postgres"]["user"],
            password=self.cfg["postgres"]["password"],
            min_size=self.cfg["postgres"]["pool_min_size"],
            max_size=self.cfg["postgres"]["pool_max_size"],
        )
        logger.info("postgres pool created")

        q_maxlen = self.cfg["redis"]["sync_queue_maxlen"]
        q_warn = self.cfg["redis"]["sync_queue_warn_ratio"]

        self.processor = EdgeProcessor(
            redis_client=self.redis,
            snapshot_interval=self.cfg["sync"]["snapshot_interval_sec"],
            queue_maxlen=q_maxlen,
            queue_warn_ratio=q_warn,
        )

        self.rule_engine = RuleEngine(
            redis_client=self.redis,
            default_cooldown_sec=self.cfg["rule_engine"]["default_cooldown_sec"],
        )

        self.sync_svc = DataSyncService(
            redis_client=self.redis,
            pg_pool=self.pg_pool,
            raspi_id=self.raspi_id,
            batch_size=self.cfg["sync"]["batch_size"],
            sync_interval=self.cfg["sync"]["interval_sec"],
        )

        self.monitor = SystemMonitor(
            redis_client=self.redis,
            port=self.cfg["monitor"]["prometheus_port"],
            raspi_id=self.raspi_id,
        )

        self.config_client = ConfigClient(
            pg_pool=self.pg_pool,
            redis_client=self.redis,
            raspi_id=self.raspi_id,
            poll_interval=self.cfg["config_poll"]["interval_sec"],
        )

        self.ota = OTAService(
            pg_pool=self.pg_pool,
            raspi_id=self.raspi_id,
            app_dir=self.cfg["paths"]["app_dir"],
            check_interval=self.cfg["ota"]["check_interval_sec"],
        )
        self.ota.set_current_version(self.cfg["app"]["version"])

        self.collector = PLCCollector(
            plc_id="",   # 由 config 回调填入
            host=self.cfg["plc"]["host"],
            port=self.cfg["plc"]["port"],
            registers=[],
            coils=[],
            redis_client=self.redis,
            scan_interval_ms=self.cfg["plc"]["scan_interval_ms"],
        )

        # --- 连线 ---
        async def on_raw_data(data):
            if self.processor.queue_full:
                return
            await self.processor.ingest(data)
            await self.rule_engine.evaluate(data)

        self.collector.on_collect(on_raw_data)

        async def on_alert(alert):
            logger.warning("ALERT: plc=%s msg=%s", alert["plc_id"], alert.get("message", ""))

        self.rule_engine.on_alert(on_alert)

        async def on_config_update(plc_id, config, registers, coils):
            self.collector.plc_id = plc_id
            self.collector.reconfigure(registers, coils)
            # 拉取规则
            await self._reload_rules(config["plc_id"])

        self.config_client.on_update(on_config_update)

    async def _reload_rules(self, plc_id: str):
        rows = await self.pg_pool.fetch(
            """SELECT id, rule_name, plc_id, register_index, condition,
                      threshold, severity, message_template, cooldown_seconds, enabled
               FROM alert_rules
               WHERE plc_id = $1""",
            plc_id,
        )
        if rows:
            self.rule_engine.update_rules([dict(r) for r in rows])

    async def start(self):
        await self.setup()

        self._tasks = [
            asyncio.create_task(self.config_client.poll_loop(), name="config_poll"),
            asyncio.create_task(self.sync_svc.sync_loop(), name="sync"),
            asyncio.create_task(self.sync_svc.heartbeat_loop(
                interval=self.cfg["heartbeat"]["interval_sec"]
            ), name="heartbeat"),
            asyncio.create_task(self.monitor.start(), name="monitor"),
            asyncio.create_task(self.ota.check_loop(), name="ota"),
        ]

        logger.info("core services started, waiting for config...")
        await asyncio.sleep(2)

        self._tasks.append(
            asyncio.create_task(self.collector.collect_loop(), name="collect"),
        )
        logger.info("collector started, all services running")

        q_health = asyncio.create_task(self._queue_health_loop(), name="queue_health")
        self._tasks.append(q_health)

    async def _queue_health_loop(self):
        while not self._shutdown_event.is_set():
            await asyncio.sleep(5)
            qlen = await self.redis.llen("sync:queue")
            healthy = await self.processor.check_queue_health()
            await self.monitor.update_queue_metrics(qlen, not healthy)

    async def shutdown(self):
        logger.info("shutting down...")
        self._shutdown_event.set()

        for svc in [self.collector, self.sync_svc, self.config_client, self.monitor, self.ota]:
            if svc:
                await svc.stop()

        for task in self._tasks:
            task.cancel()
        await asyncio.gather(*self._tasks, return_exceptions=True)

        if self.redis:
            await self.redis.aclose()
        if self.pg_pool:
            await self.pg_pool.close()

        logger.info("shutdown complete")


async def main():
    cfg = load_settings()
    setup_logging(cfg["app"]["log_level"], cfg["paths"]["log_dir"])

    app = App(cfg)

    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, lambda: asyncio.create_task(app.shutdown()))

    await app.start()

    try:
        await app._shutdown_event.wait()
    except asyncio.CancelledError:
        pass


if __name__ == "__main__":
    asyncio.run(main())
