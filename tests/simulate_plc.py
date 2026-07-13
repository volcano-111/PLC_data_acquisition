#!/usr/bin/env python3
"""Modbus TCP PLC 模拟器 — pymodbus 3.13 SimDevice + SimAction 回调。

启动: python tests/simulate_plc.py [--host 0.0.0.0] [--port 1502]
"""

from __future__ import annotations

import argparse, asyncio, logging, random

from pymodbus.server import StartAsyncTcpServer
from pymodbus.simulator import SimData, SimDevice
from pymodbus.simulator.simdata import DataType
from pymodbus.simulator.simutils import SimUtils

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
logger = logging.getLogger("plc-sim")

_tick = 0
_regs = [0, 60, 1000, 45]
_coils = [True, False, False]


async def updater_action(fc, start_addr, req_addr, count, reg_values, ret_values):
    """SimAction 回调：每次 Modbus 请求时更新模拟数据。
    签名: action(func_code, start_address, address, count, registers, values)
    ret_values 是返回给客户端的数据（可原地修改）。"""
    global _tick, _regs, _coils
    _tick += 1

    if _tick % 30 == 0:
        _regs[0] += 1
    if _tick % 5 == 0:
        _regs[1] = random.randint(55, 65)
    if _tick % 10 == 0:
        _regs[3] = max(20, min(85, _regs[3] + random.choice([-2, -1, 0, 1, 2])))
    if _tick % 100 == 0:
        _coils[0] = True
    if _tick % 500 == 0:
        _coils[0] = False
    if _tick % 300 == 0 and random.random() < 0.05:
        _coils[1] = True
    elif _tick % 300 == 50:
        _coils[1] = False
    if _tick % 2000 == 0 and random.random() < 0.02:
        _coils[2] = True
    elif _tick % 2000 == 20:
        _coils[2] = False

    if _tick % 50 == 0:
        logger.info(
            "reg[%d %d %d %d] coil[%s %s %s]",
            _regs[0], _regs[1], _regs[2], _regs[3],
            "ON" if _coils[0] else "OFF",
            "ALARM" if _coils[1] else "OK",
            "STOP" if _coils[2] else "RUN",
        )

    if fc == 3:
        # holding registers: 写回 reg_values
        for i in range(min(count, 4)):
            if req_addr + i < 4:
                reg_values[req_addr + i - start_addr] = _regs[req_addr + i]
    elif fc == 1:
        # coils (bit addressing): 转 bits → 更新 → 写回 reg_values
        reg_bit_len = len(reg_values) * 16
        bits = SimUtils.registersToBits(reg_values)
        for i in range(min(count, 3)):
            if req_addr + i < 3:
                bits[req_addr + i] = _coils[req_addr + i]
        reg_values[:] = SimUtils.bitsToRegisters(bits[:reg_bit_len])


def build():
    di = SimData(address=0, count=16, values=[False] * 16, datatype=DataType.BITS)
    co = SimData(address=0, count=3, values=[True, False, False], datatype=DataType.BITS)
    ir = SimData(address=0, count=16, values=[0] * 16, datatype=DataType.REGISTERS)
    hr = SimData(address=0, count=4, values=[0, 60, 1000, 45], datatype=DataType.REGISTERS)

    device = SimDevice(id=1, simdata=([di], [co], [ir], [hr]), action=updater_action)
    return device


async def main_async(host, port):
    device = build()
    logger.info("PLC Simulator on %s:%d", host, port)
    logger.info("Regs: [0]=产量 [1]=节拍 [2]=目标 [3]=温度")
    logger.info("Coils: [0]=运行 [1]=报警 [2]=急停")
    await StartAsyncTcpServer(device, address=(host, port), ignore_missing_devices=True)


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--host", default="0.0.0.0")
    p.add_argument("--port", type=int, default=1502)
    a = p.parse_args()
    try:
        asyncio.run(main_async(a.host, a.port))
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
