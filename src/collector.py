from __future__ import annotations

import asyncio
import json
import logging
import struct
import time
from datetime import datetime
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
        backoff_max_ms: int = 5000,
    ):
        self.plc_id = plc_id
        self.host = host
        self.port = port
        self.scan_interval = scan_interval_ms / 1000.0
        self.backoff_max = backoff_max_ms / 1000.0
        self.redis = redis_client
        self._registers = registers or []
        self._coils = coils or []
        self._client: Optional[AsyncModbusTcpClient] = None
        self._running = False
        self._collect_count: int = 0
        self._error_count: int = 0
        self._ingest_callback = None
        self._backpressure_func = None
        self._monitor = None
        self._connect_deadline: float = 0
        self._connect_backoff: float = 1.0
        self._backed_off = False

    @property
    def registers(self) -> list[dict]:
        return self._registers

    @property
    def coils(self) -> list[dict]:
        return self._coils

    def _inc_error(self):
        self._error_count += 1
        if self._monitor:
            self._monitor.inc_modbus_error()

    def reconfigure(self, registers: list[dict], coils: list[dict]):
        """热更新寄存器/线圈配置，不中断采集循环。"""
        # 一次性替换，防止采集循环读到新旧混合
        self._registers, self._coils = registers, coils
        logger.info(
            "collector reconfigured: registers=%d coils=%d",
            len(registers), len(coils),
        )

    def on_collect(self, callback):
        """设置采集回调，接收原始数据 dict。"""
        self._ingest_callback = callback

    @staticmethod
    def _decode_register(raw: list[int], offset: int, dtype: str):
        """将 raw 寄存器值按 data_type 解码。

        dtype:
          uint16    - 单寄存器 16-bit 无符号 (默认)
          int16     - 单寄存器 16-bit 有符号
          uint32_le - 双寄存器 32-bit 无符号 小端 (offset=低16位, offset+1=高16位)
          int32_le  - 双寄存器 32-bit 有符号 小端
          float32_le- 双寄存器 32-bit 浮点 小端
        """
        if dtype in ("uint16", "int16"):
            val = int(raw[offset])
            if dtype == "int16" and val >= 0x8000:
                val -= 0x10000
            return val

        if dtype not in ("uint32_le", "int32_le", "float32_le"):
            return int(raw[offset])

        if offset + 1 >= len(raw):
            return 0

        lo = int(raw[offset])
        hi = int(raw[offset + 1])

        if dtype == "uint32_le":
            return lo | (hi << 16)
        if dtype == "int32_le":
            val32 = lo | (hi << 16)
            return val32 - 0x100000000 if val32 >= 0x80000000 else val32
        if dtype == "float32_le":
            raw_bytes = struct.pack("<HH", lo, hi)
            return round(struct.unpack("<f", raw_bytes)[0], 4)

        return int(raw[offset])

    def set_backpressure_func(self, func):
        """设置背压检查函数，返回 True 时采集循环降频。"""
        self._backpressure_func = func

    def set_monitor(self, monitor):
        """注入 SystemMonitor 实例，用于上报 Prometheus 指标。"""
        self._monitor = monitor

    async def _ensure_client(self):
        if self._client is not None and self._client.connected:
            self._connect_backoff = 1.0  # 连接正常，重置退避
            return

        now = time.monotonic()
        if now < self._connect_deadline:
            raise ConnectionError(f"modbus reconnect in backoff ({self._connect_deadline - now:.0f}s remaining)")

        if self._client is not None:
            self._client.close()
            self._client = None

        self._client = AsyncModbusTcpClient(
            host=self.host,
            port=self.port,
            timeout=3,
            retries=1,
        )
        for attempt in range(3):
            try:
                await asyncio.wait_for(self._client.connect(), timeout=5)
                if self._client.connected:
                    logger.debug("modbus client connected to %s:%d", self.host, self.port)
                    self._connect_backoff = 1.0  # 连接成功，重置退避
                    return
            except (asyncio.TimeoutError, ConnectionError) as e:
                logger.warning("modbus connect attempt %d/3 failed: %s", attempt + 1, e)
                self._client.close()
                self._client = None
                if attempt < 2:
                    await asyncio.sleep(1)

        # 连续 3 次失败，进入指数退避
        self._connect_deadline = now + self._connect_backoff
        logger.error(
            "modbus connect failed after 3 attempts, backing off %.0fs",
            self._connect_backoff,
        )
        self._connect_backoff = min(self._connect_backoff * 2, 60.0)
        raise ConnectionError(f"cannot connect to modbus {self.host}:{self.port} after 3 attempts")

    async def collect_once(self) -> dict:
        """执行一次完整采集，返回 {plc_id, registers: {name:val}, coils: {name:bool}, timestamp}。"""
        try:
            await self._ensure_client()
        except ConnectionError:
            self._inc_error()
            return {
                "plc_id": self.plc_id,
                "registers": {},
                "coils": {},
                "timestamp": datetime.now(),
            }

        registers = {}
        coils = {}
        try:
            reg_cfg = list(self._registers)
            if reg_cfg:
                # 按 field_index 排序，分组为连续地址块，避免读取 PLC 未映射的空洞地址
                sorted_regs = sorted(reg_cfg, key=lambda r: r["field_index"])
                blocks = []
                current_block = []
                block_max_end = -1

                for r in sorted_regs:
                    start = r["field_index"]
                    end = start + (1 if r.get("data_type") in ("float32_le", "int32_le", "uint32_le") else 0)

                    if current_block and start > block_max_end + 1:
                        blocks.append(current_block)
                        current_block = []
                        block_max_end = -1

                    current_block.append(r)
                    if end > block_max_end:
                        block_max_end = end

                if current_block:
                    blocks.append(current_block)

                for block_regs in blocks:
                    block_min = block_regs[0]["field_index"]
                    block_end = max(
                        r["field_index"] + (1 if r.get("data_type") in ("float32_le", "int32_le", "uint32_le") else 0)
                        for r in block_regs
                    )
                    count = block_end - block_min + 1
                    result = await asyncio.wait_for(
                        self._client.read_holding_registers(address=block_min, count=count, device_id=1),
                        timeout=2,
                    )
                    if not result.isError():
                        raw = result.registers
                        for r in block_regs:
                            offset = r["field_index"] - block_min
                            if offset >= len(raw):
                                continue
                            dtype = r.get("data_type", "uint16")
                            registers[r["field_name"]] = self._decode_register(raw, offset, dtype)
                    else:
                        self._inc_error()
                        logger.warning("modbus read registers error: %s", result)

            coil_cfg = list(self._coils)
            if coil_cfg:
                sorted_coils = sorted(coil_cfg, key=lambda c: c["field_index"])
                coil_blocks = []
                cur_block = []
                block_end = -1

                for c in sorted_coils:
                    start = c["field_index"]
                    if cur_block and start > block_end + 1:
                        coil_blocks.append(cur_block)
                        cur_block = []
                    cur_block.append(c)
                    block_end = start

                if cur_block:
                    coil_blocks.append(cur_block)

                for block_coils in coil_blocks:
                    cb_min = block_coils[0]["field_index"]
                    cb_max = block_coils[-1]["field_index"]
                    count = cb_max - cb_min + 1
                    result = await asyncio.wait_for(
                        self._client.read_coils(address=cb_min, count=count, device_id=1),
                        timeout=2,
                    )
                    if not result.isError():
                        raw = result.bits
                        for c in block_coils:
                            offset = c["field_index"] - cb_min
                            value = bool(raw[offset]) if offset < len(raw) else False
                            coils[c["field_name"]] = value
                    else:
                        self._inc_error()
                        logger.warning("modbus read coils error: %s", result)
        except asyncio.TimeoutError:
            self._inc_error()
            logger.error("modbus read timeout %s:%d", self.host, self.port)
        except Exception:
            self._inc_error()
            logger.exception("modbus read exception")
            if self._client:
                self._client.close()
            self._client = None  # 下次 collect_once 重连

        self._collect_count += 1
        data = {
            "plc_id": self.plc_id,
            "registers": registers,
            "coils": coils,
            "timestamp": datetime.now(),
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
            logger.warning("redis cache write failed", exc_info=True)

    async def collect_loop(self):
        """主采集循环，100ms 间隔。队列满时自动降频。"""
        self._running = True
        logger.info(
            "collector started plc=%s scan_interval=%.0fms",
            self.plc_id, self.scan_interval * 1000,
        )

        while self._running:
            # 配置未加载时跳过采集
            if not self.plc_id:
                await asyncio.sleep(1)
                continue

            start = time.monotonic()
            await self.collect_once()
            elapsed = time.monotonic() - start

            if self._monitor:
                self._monitor.observe_interval(elapsed * 1000)

            # 背压：队列满时降频到 1s 检查一次
            if self._backpressure_func and self._backpressure_func():
                if not self._backed_off:
                    self._backed_off = True
                    logger.warning("backpressure: sync queue full, reducing collect rate")
                sleep_time = 1.0
            else:
                if self._backed_off:
                    self._backed_off = False
                    logger.info("backpressure cleared, resuming normal rate")
                sleep_time = max(0, self.scan_interval - elapsed)

            await asyncio.sleep(sleep_time)

    async def stop(self):
        self._running = False
        if self._client:
            self._client.close()
            self._client = None
        logger.info("collector stopped plc=%s", self.plc_id)
