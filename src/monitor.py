import asyncio
import json
import logging
import os
import threading
from http.server import HTTPServer, BaseHTTPRequestHandler
from typing import Optional

import psutil
import redis.asyncio as redis
from prometheus_client import Counter, Gauge, Histogram, start_http_server

logger = logging.getLogger(__name__)

_HEALTH_HTML = """<!DOCTYPE html>
<html lang="zh-CN">
<head><meta charset="utf-8"><title>PLC Collector Health</title>
<style>body{{font-family:monospace;max-width:600px;margin:40px auto;padding:0 20px}}
.ok{{color:green}}.bad{{color:red}}table{{border-collapse:collapse;width:100%}}
td{padding:6px 8px;border-bottom:1px solid #ddd}</style></head>
<body><h1>PLC Collector</h1><table>{rows}</table></body></html>"""


class SystemMonitor:
    """系统监控：psutil 采集 CPU/内存/温度/磁盘，prometheus_client 暴露指标。

    替代 node_exporter，节省约 50MB 内存。
    内置健康检查 HTTP 端点 [/health]。
    """

    def __init__(
        self,
        redis_client: redis.Redis,
        port: int = 9100,
        raspi_id: str = "",
        health_port: int = 8080,
    ):
        self.redis = redis_client
        self.port = port
        self.raspi_id = raspi_id
        self.health_port = health_port

        # ---- health state (set by app / async loop) ----
        self._pg_ok: bool = True
        self._collecting: bool = True
        self._redis_ok: bool = False  # cached, updated in _update()

        # ---- prometheus metrics ----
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
        self._health_server: Optional[HealthServer] = None
        self._health_thread: Optional[threading.Thread] = None

    def set_health(self, *, pg_ok: Optional[bool] = None, collecting: Optional[bool] = None):
        """更新健康状态，供 App 回调。"""
        if pg_ok is not None:
            self._pg_ok = pg_ok
        if collecting is not None:
            self._collecting = collecting

    async def start(self):
        from datetime import datetime
        self._started_at = datetime.now().isoformat()

        try:
            start_http_server(self.port, addr="127.0.0.1")
            logger.info("prometheus metrics server started on 127.0.0.1:%d", self.port)
        except Exception:
            logger.exception("failed to start prometheus http server")

        # 健康检查 HTTP 服务器（独立线程）
        self._health_server = HealthServer(self)
        self._health_thread = threading.Thread(
            target=self._health_server.serve_forever,
            name="health-http",
            daemon=True,
        )
        self._health_thread.start()
        logger.info("health endpoint on port %d", self.health_port)

        self._running = True
        while self._running:
            await asyncio.sleep(10)
            try:
                try:
                    await asyncio.wait_for(self.redis.ping(), timeout=3)
                    self._redis_ok = True
                except Exception:
                    self._redis_ok = False
                self._update()
            except Exception:
                logger.warning("metrics update failed", exc_info=True)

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
            except (PermissionError, OSError) as e:
                logger.debug("disk_usage failed for %s: %s", part.mountpoint, e)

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
            except (FileNotFoundError, ValueError, OSError) as e:
                logger.debug("temperature read failed: %s", e)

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
        if self._health_server:
            self._health_server.shutdown()


class HealthServer(HTTPServer):
    """轻量健康检查 HTTP 服务器（独立线程）。"""

    def __init__(self, monitor: SystemMonitor):
        super().__init__(("127.0.0.1", monitor.health_port), _HealthHandler)
        self.monitor = monitor
        self.timeout = 5


class _HealthHandler(BaseHTTPRequestHandler):
    def do_GET(self):
        if self.path == "/health":
            self._handle_health()
        elif self.path == "/metrics":
            self.send_response(302)
            self.send_header("Location", f"http://127.0.0.1:{self.server.monitor.port}/metrics")
            self.end_headers()
        else:
            self._handle_health()

    def _handle_health(self):
        m = self.server.monitor

        status = "ok" if (m._redis_ok and m._pg_ok and m._collecting) else "degraded"

        body = {
            "status": status,
            "version": "1.0.0",
            "checks": {
                "redis": m._redis_ok,
                "postgres": m._pg_ok,
                "collecting": m._collecting,
            },
        }

        accept = self.headers.get("Accept", "*/*")
        if "text/html" in accept:
            rows = "\n".join(
                f'<tr><td>{k}</td><td class="{"ok" if v else "bad"}">{"UP" if v else "DOWN"}</td></tr>'
                for k, v in body["checks"].items()
            )
            html = _HEALTH_HTML.format(rows=rows)
            self.send_response(200 if status == "ok" else 503)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.end_headers()
            self.wfile.write(html.encode())
        else:
            payload = json.dumps(body)
            self.send_response(200 if status == "ok" else 503)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            self.wfile.write(payload.encode())

    def log_message(self, format, *args):
        pass  # suppress access logs
