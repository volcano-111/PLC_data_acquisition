#!/usr/bin/env python3
"""Collector + PLC 模拟器联调测试"""
import asyncio
import json
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "src"))

from datetime import datetime
from unittest.mock import AsyncMock, MagicMock, patch

from collector import PLCCollector


def _make_mock_redis():
    """创建支持 pipeline 链式调用的 mock Redis。"""
    mock_redis = MagicMock()
    mock_pipeline = MagicMock()
    mock_pipeline.set.return_value = mock_pipeline
    mock_pipeline.hset.return_value = mock_pipeline
    mock_pipeline.expire.return_value = mock_pipeline
    mock_pipeline.execute = AsyncMock()
    mock_redis.pipeline.return_value = mock_pipeline
    # 异步方法
    mock_redis.ping = AsyncMock()
    mock_redis.llen = AsyncMock(return_value=0)
    mock_redis.lrange = AsyncMock(return_value=[])
    mock_redis.ltrim = AsyncMock()
    mock_redis.rpush = AsyncMock()
    mock_redis.expire = AsyncMock()
    mock_redis.get = AsyncMock(return_value=None)
    mock_redis.set = AsyncMock()
    return mock_redis


async def test_collector_integration():
    """测试 collector 通过 Modbus 读取 PLC 模拟器的真实数据。"""
    mock_redis = _make_mock_redis()
    mock_monitor = MagicMock()

    collector = PLCCollector(
        plc_id="plc_test",
        host="127.0.0.1",
        port=1502,
        registers=[
            {"field_index": 0, "field_name": "产量", "data_type": "uint16"},
            {"field_index": 1, "field_name": "节拍", "data_type": "uint16"},
            {"field_index": 2, "field_name": "目标产量", "data_type": "uint16"},
            {"field_index": 3, "field_name": "设备温度", "data_type": "uint16"},
        ],
        coils=[
            {"field_index": 0, "field_name": "运行"},
            {"field_index": 1, "field_name": "报警"},
            {"field_index": 2, "field_name": "急停"},
        ],
        redis_client=mock_redis,
        scan_interval_ms=100,
    )
    collector.set_monitor(mock_monitor)

    results = []

    async def capture(data):
        results.append(data)

    collector.on_collect(capture)

    # 执行 5 次采集
    for _ in range(5):
        await collector.collect_once()
        await asyncio.sleep(0.15)

    await collector.stop()

    assert len(results) == 5, f"应采集 5 次, 实际: {len(results)}"

    # 验证所有采集都有正确的结构
    for i, r in enumerate(results):
        assert r["plc_id"] == "plc_test", f"第{i}次: plc_id 不匹配"
        assert "registers" in r, f"第{i}次: 缺少 registers"
        assert "coils" in r, f"第{i}次: 缺少 coils"
        assert len(r["registers"]) == 4, f"第{i}次: 应有 4 个寄存器, 实际: {len(r['registers'])}"
        assert len(r["coils"]) == 3, f"第{i}次: 应有 3 个线圈, 实际: {len(r['coils'])}"

    print(f"  [OK] 采集 {len(results)} 次成功, 数据结构完整")

    # 验证寄存器值合理
    last = results[-1]
    assert isinstance(last["registers"]["产量"], int), f"产量应为 int: {type(last['registers']['产量'])}"
    assert isinstance(last["registers"]["节拍"], int)
    assert isinstance(last["registers"]["目标产量"], int)
    assert isinstance(last["registers"]["设备温度"], int)
    print(f"  [OK] 寄存器值类型正确: 产量={last['registers']['产量']}, "
          f"节拍={last['registers']['节拍']}, "
          f"目标={last['registers']['目标产量']}, "
          f"温度={last['registers']['设备温度']}")

    # 验证线圈值
    assert isinstance(last["coils"]["运行"], bool)
    assert isinstance(last["coils"]["报警"], bool)
    assert isinstance(last["coils"]["急停"], bool)
    print(f"  [OK] 线圈值类型正确: 运行={last['coils']['运行']}, "
          f"报警={last['coils']['报警']}, 急停={last['coils']['急停']}")

    # 验证采集计数
    assert collector._collect_count == 5, f"采集计数应为 5, 实际: {collector._collect_count}"
    assert collector._error_count == 0, f"错误计数应为 0, 实际: {collector._error_count}"
    print(f"  [OK] 采集计数={collector._collect_count}, 错误={collector._error_count}")


async def test_collector_data_decoding():
    """测试 float32 等复杂类型的采集解码。"""
    mock_redis = _make_mock_redis()
    mock_monitor = MagicMock()

    collector = PLCCollector(
        plc_id="plc_test",
        host="127.0.0.1",
        port=1502,
        registers=[
            {"field_index": 0, "field_name": "产量", "data_type": "float32_le"},
            {"field_index": 2, "field_name": "温度", "data_type": "int16"},
        ],
        coils=[],
        redis_client=mock_redis,
        scan_interval_ms=100,
    )
    collector.set_monitor(mock_monitor)

    results = []

    async def capture(data):
        results.append(data)

    collector.on_collect(capture)

    await collector.collect_once()
    await collector.stop()

    assert len(results) == 1
    r = results[0]
    # float32_le: reg[0]=产量, reg[1] is part of double-register
    assert "产量" in r["registers"], "应有产量字段"
    assert "温度" in r["registers"], "应有温度字段"
    chanliang = r["registers"]["产量"]
    assert isinstance(chanliang, float), f"产量应为 float: {type(chanliang)}"
    print(f"  [OK] float32_le 解码: 产量={chanliang}")
    print(f"  [OK] int16 解码: 温度={r['registers']['温度']}")


async def main():
    print("--- Collector Integration Tests ---")
    await test_collector_integration()
    await test_collector_data_decoding()
    print("\nCollector 联调测试全部通过!")


if __name__ == "__main__":
    asyncio.run(main())
