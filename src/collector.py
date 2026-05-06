import asyncio
import json
import logging
import time
from datetime import datetime, timezone
from typing import Optional

import redis.asyncio as redis
from pymodbus.client import AsyncModbusTcpClient

logger = logging.getLogger(__name__)


class PLCCollector:
    """100ms周期采集基恩士PLC数据（寄存器+线圈），写入Redis实时缓存。"""

    def __init__(
        self,
        plc_id: str,
        host: str,
        port: int = 502,
        registers: Optional[list[dict]] = None,
        coils: Optional[list[dict]] = None,
        redis_client: Optional[redis.Redis] = None,
        scan_interval_ms: int = 100,
    ):
        self.plc_id = plc_id
        self.host = host
        self.port = port
        self.scan_interval = scan_interval_ms / 1000.0
        self.redis = redis_client
        self._registers = registers or []
        self._coils = coils or []
        self._client: Optional[AsyncModbusTcpClient] = None
        self._running = False
        self._collect_count: int = 0
        self._error_count: int = 0
        self._ingest_callback = None

    @property
    def registers(self) -> list[dict]:
        return self._registers

    @property
    def coils(self) -> list[dict]:
        return self._coils

    def reconfigure(self, registers: list[dict], coils: list[dict]):
        """热更新寄存器/线圈配置，不中断采集循环。"""
        self._registers = registers
        self._coils = coils
        logger.info(
            "collector reconfigured: registers=%d coils=%d",
            len(registers), len(coils),
        )

    def on_collect(self, callback):
        """设置采集回调，接收原始数据 dict。"""
        self._ingest_callback = callback

    async def _ensure_client(self):
        if self._client is None or not self._client.connected:
            self._client = AsyncModbusTcpClient(
                host=self.host,
                port=self.port,
                timeout=1,
                retries=2,
            )
            await self._client.connect()
            logger.info("modbus client connected to %s:%d", self.host, self.port)

    async def collect_once(self) -> dict:
        """执行一次完整采集，返回 {plc_id, registers: {name:val}, coils: {name:bool}, timestamp}。"""
        await self._ensure_client()

        registers = {}
        coils = {}
        try:
            reg_cfg = list(self._registers)
            if reg_cfg:
                indices = [r["field_index"] for r in reg_cfg]
                names = [r["field_name"] for r in reg_cfg]

                min_addr = min(indices)
                count = max(indices) - min_addr + 1
                result = await asyncio.wait_for(
                    self._client.read_holding_registers(address=min_addr, count=count, slave=1),
                    timeout=2,
                )
                if not result.isError():
                    raw = result.registers
                    for r in reg_cfg:
                        offset = r["field_index"] - min_addr
                        value = int(raw[offset]) if offset < len(raw) else 0
                        registers[r["field_name"]] = value
                else:
                    self._error_count += 1
                    logger.warning("modbus read registers error: %s", result)

            coil_cfg = list(self._coils)
            if coil_cfg:
                indices = [c["field_index"] for c in coil_cfg]
                names = [c["field_name"] for c in coil_cfg]

                min_addr = min(indices)
                count = max(indices) - min_addr + 1
                result = await asyncio.wait_for(
                    self._client.read_coils(address=min_addr, count=count, slave=1),
                    timeout=2,
                )
                if not result.isError():
                    raw = result.bits
                    for c in coil_cfg:
                        offset = c["field_index"] - min_addr
                        value = bool(raw[offset]) if offset < len(raw) else False
                        coils[c["field_name"]] = value
                else:
                    self._error_count += 1
                    logger.warning("modbus read coils error: %s", result)
        except asyncio.TimeoutError:
            self._error_count += 1
            logger.error("modbus read timeout %s:%d", self.host, self.port)
        except Exception:
            self._error_count += 1
            logger.exception("modbus read exception")
            self._client = None  # 下次重连

        self._collect_count += 1
        data = {
            "plc_id": self.plc_id,
            "registers": registers,
            "coils": coils,
            "timestamp": datetime.now(timezone.utc),
        }

        if self.redis:
            await self._cache_to_redis(data)

        if self._ingest_callback:
            await self._ingest_callback(data)

        return data

    async def _cache_to_redis(self, data: dict):
        """写入 Redis 实时缓存。"""
        try:
            pipeline = self.redis.pipeline()
            ttl = 10
            # 单个寄存器
            for name, val in data["registers"].items():
                pipeline.set(f'plc:{self.plc_id}:register:{name}', val, ex=ttl)
            # Hash 聚合
            if data["registers"]:
                pipeline.hset(f'plc:{self.plc_id}:registers', mapping={
                    k: str(v) for k, v in data["registers"].items()
                })
                pipeline.expire(f'plc:{self.plc_id}:registers', ttl)
            if data["coils"]:
                pipeline.hset(f'plc:{self.plc_id}:coils', mapping={
                    k: str(int(v)) for k, v in data["coils"].items()
                })
                pipeline.expire(f'plc:{self.plc_id}:coils', ttl)
            await pipeline.execute()
        except Exception:
            logger.debug("redis cache write failed", exc_info=True)

    async def collect_loop(self):
        """主采集循环，100ms 间隔。"""
        self._running = True
        logger.info(
            "collector started plc=%s scan_interval=%.0fms",
            self.plc_id, self.scan_interval * 1000,
        )

        while self._running:
            start = time.monotonic()
            await self.collect_once()
            elapsed = time.monotonic() - start
            sleep_time = max(0, self.scan_interval - elapsed)
            await asyncio.sleep(sleep_time)

    async def stop(self):
        self._running = False
        if self._client:
            self._client.close()
            self._client = None
        logger.info("collector stopped plc=%s", self.plc_id)
