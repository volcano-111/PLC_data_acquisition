import asyncio
import logging
import os
from typing import Optional

import psutil
import redis.asyncio as redis
from prometheus_client import Counter, Gauge, Histogram, start_http_server

logger = logging.getLogger(__name__)


class SystemMonitor:
    """系统监控：psutil 采集 CPU/内存/温度/磁盘，prometheus_client 暴露指标。

    替代 node_exporter，节省约 50MB 内存。
    """

    def __init__(
        self,
        redis_client: redis.Redis,
        port: int = 9100,
        raspi_id: str = "",
    ):
        self.redis = redis_client
        self.port = port
        self.raspi_id = raspi_id

        self._cpu = Gauge(
            "raspi_cpu_usage",
            "CPU usage percent",
            ["raspi_id"],
        )
        self._mem = Gauge(
            "raspi_memory_usage",
            "Memory usage percent",
            ["raspi_id"],
        )
        self._temp = Gauge(
            "raspi_temperature",
            "CPU temperature Celsius",
            ["raspi_id"],
        )
        self._disk_usage = Gauge(
            "raspi_disk_usage",
            "Disk usage percent",
            ["raspi_id", "mountpoint"],
        )
        self._queue_len = Gauge(
            "sync_queue_length",
            "Current sync queue length",
            ["raspi_id"],
        )
        self._queue_full = Gauge(
            "sync_queue_full",
            "Sync queue full alert (0/1)",
            ["raspi_id"],
        )
        self._modbus_errors = Counter(
            "modbus_read_errors",
            "Modbus read error count",
            ["raspi_id"],
        )
        self._collect_interval = Histogram(
            "collect_interval_ms",
            "Collection interval in milliseconds",
            ["raspi_id"],
            buckets=[50, 75, 100, 125, 150, 200, 300],
        )
        self._running = False

    async def start(self):
        try:
            start_http_server(self.port)
            logger.info("prometheus metrics server started on port %d", self.port)
        except Exception:
            logger.exception("failed to start prometheus http server")

        self._running = True
        while self._running:
            await asyncio.sleep(10)
            try:
                self._update()
            except Exception:
                logger.debug("metrics update failed", exc_info=True)

    def _update(self):
        labels = {"raspi_id": self.raspi_id}

        self._cpu.labels(**labels).set(psutil.cpu_percent())
        self._mem.labels(**labels).set(psutil.virtual_memory().percent)

        for part in psutil.disk_partitions():
            try:
                usage = psutil.disk_usage(part.mountpoint)
                self._disk_usage.labels(raspi_id=self.raspi_id, mountpoint=part.mountpoint).set(
                    usage.percent
                )
            except (PermissionError, OSError):
                pass

        temps = psutil.sensors_temperatures()
        cpu_temp = None
        for name in ("cpu_thermal", "cpu-thermal", "coretemp", "k10temp"):
            if name in temps and temps[name]:
                cpu_temp = temps[name][0].current
                break
        if cpu_temp is not None:
            self._temp.labels(**labels).set(cpu_temp)
        else:
            # fallback: read from sysfs on Raspberry Pi
            try:
                with open("/sys/class/thermal/thermal_zone0/temp") as f:
                    raw = f.read().strip()
                    cpu_temp = int(raw) / 1000.0
                    self._temp.labels(**labels).set(cpu_temp)
            except (FileNotFoundError, ValueError):
                pass

    async def update_queue_metrics(self, qlen: int, queue_full: bool):
        labels = {"raspi_id": self.raspi_id}
        self._queue_len.labels(**labels).set(qlen)
        self._queue_full.labels(**labels).set(1 if queue_full else 0)

    def observe_interval(self, ms: float):
        self._collect_interval.labels(raspi_id=self.raspi_id).observe(ms)

    def inc_modbus_error(self):
        self._modbus_errors.labels(raspi_id=self.raspi_id).inc()

    async def stop(self):
        self._running = False
