#!/usr/bin/env python3
"""直读 Modbus PLC — 诊断工具，不经过采集链路。

用法: python tests/read_plc.py [--host 127.0.0.1] [--port 1502] [--count 20]
"""

import argparse, time
from datetime import datetime
from pymodbus.client import ModbusTcpClient


def main():
    p = argparse.ArgumentParser(description="Direct Modbus Reader")
    p.add_argument("--host", default="192.168.0.10")
    p.add_argument("--port", type=int, default=502)
    p.add_argument("--count", type=int, default=20)
    a = p.parse_args()

    c = ModbusTcpClient(a.host, port=a.port, timeout=2)
    if not c.connect():
        print(f"Cannot connect to {a.host}:{a.port}")
        return 1

    print(f"Connected to {a.host}:{a.port}, reading {a.count} times...")
    print(f"{'#':>3}  {'time':>12}  {'产量':>5}  {'节拍':>5}  {'目标':>5}  {'温度':>4}  {'运行':>5}  {'报警':>5}  {'急停':>5}")
    print("-" * 74)

    for i in range(a.count):
        rr = c.read_holding_registers(0, count=4, device_id=1)
        rc = c.read_coils(0, count=3, device_id=1)
        regs = rr.registers if not rr.isError() else [-1] * 4
        coils = rc.bits[:3] if not rc.isError() else [-1] * 3
        now = datetime.now().strftime("%H:%M:%S")
        run = "ON" if coils[0] else "OFF"
        alm = "!!" if coils[1] else "--"
        estop = "!!" if coils[2] else "--"
        print(f"{i+1:>3}  {now:>12}  {regs[0]:>5}  {regs[1]:>5}  {regs[2]:>5}  {regs[3]:>4}  {run:>5}  {alm:>5}  {estop:>5}")
        time.sleep(0.2)

    c.close()
    return 0


if __name__ == "__main__":
    exit(main())
