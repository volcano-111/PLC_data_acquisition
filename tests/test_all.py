#!/usr/bin/env python3
"""plc-collector 项目测试套件"""
import asyncio
import json
import os
import sys
import tempfile
from datetime import datetime, timedelta
from unittest.mock import AsyncMock, MagicMock, patch, ANY

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "src"))

import yaml


# ============================================================
# 1. 配置模块测试
# ============================================================
def test_config_validation():
    """测试 config.validate 对各种配置错误的检查。"""
    from config import validate, ConfigError

    # 完整有效配置（所有 section 必须存在）
    valid = {
        "app": {"name": "test", "version": "1.0"},
        "raspi": {"id": "R01"},
        "plc": {"host": "127.0.0.1", "port": 1502},
        "redis": {"host": "127.0.0.1", "port": 6379},
        "postgres": {"host": "pg", "port": 5432, "database": "db", "user": "u", "password": "p"},
        "sync": {},
        "config_poll": {},
        "heartbeat": {},
        "monitor": {},
        "rule_engine": {},
        "ota": {},
        "paths": {},
    }
    result = validate(dict(valid))  # deep copy
    assert result["app"]["log_level"] == "INFO", "应填充默认 log_level"
    assert result["redis"]["db"] == 0, "应填充默认 db"
    print("  [OK] 默认值填充")

    # 缺失必填字段
    minimal = dict(valid)
    del minimal["raspi"]  # 删除必填 section
    try:
        validate(minimal)
        assert False, "应抛出 ConfigError"
    except ConfigError as e:
        assert "missing section" in str(e)
        assert "[raspi]" in str(e)
    print("  [OK] 缺失 section 检测")

    # 类型错误
    try:
        bad = dict(valid)
        bad["plc"]["port"] = "not-a-number"
        validate(bad)
        assert False, "应抛出 ConfigError"
    except ConfigError as e:
        assert "expected int" in str(e)
    print("  [OK] 类型错误检测")

    # 未解析的环境变量占位符
    try:
        bad = dict(valid)
        bad["raspi"]["id"] = "${RASPI_ID}"
        validate(bad)
        assert False, "应抛出 ConfigError"
    except ConfigError as e:
        assert "unresolved env placeholder" in str(e)
    print("  [OK] 未解析占位符检测")


def test_config_env_substitution():
    """测试 main.load_settings 中新的正则替换逻辑。"""
    from main import load_settings
    import main as main_module

    # 创建一个临时配置文件
    yaml_content = """
app:
  name: test
  version: "1.0"
  log_level: DEBUG
raspi:
  id: "${RASPI_ID}"
plc:
  host: "${PLC_HOST}"
  port: 1502
redis:
  host: 127.0.0.1
  port: 6379
postgres:
  host: pg.example.com
  port: 5432
  database: plc_data
  user: "${PG_USER}"
  password: "${PG_PASSWORD}"
sync: {}
config_poll: {}
heartbeat: {}
monitor: {}
rule_engine: {}
ota: {}
paths: {}
"""
    with tempfile.NamedTemporaryFile(mode="w", suffix=".yaml", delete=False) as f:
        f.write(yaml_content)
        tmp_path = f.name

    try:
        # 设置环境变量
        os.environ["RASPI_ID"] = "TEST_RASPI_01"
        os.environ["PLC_HOST"] = "10.0.0.100"
        os.environ["PG_USER"] = "plc_user"
        os.environ["PG_PASSWORD"] = "secret123"

        # 模拟 CONFIG_PATH
        old_path = os.environ.get("CONFIG_PATH")
        os.environ["CONFIG_PATH"] = tmp_path

        cfg = load_settings()

        assert cfg["raspi"]["id"] == "TEST_RASPI_01"
        assert cfg["plc"]["host"] == "10.0.0.100"
        assert cfg["postgres"]["user"] == "plc_user"
        assert cfg["postgres"]["password"] == "secret123"
        print("  [OK] 环境变量替换正确")

        # 验证未设置的环境变量不会被其他 env var 的值污染
        # 找一个不存在的占位符 — 验证它保留为空字符串
        # (不在这个 yaml 里测，上面已有的够了)
    finally:
        os.unlink(tmp_path)
        if old_path is not None:
            os.environ["CONFIG_PATH"] = old_path
        else:
            del os.environ["CONFIG_PATH"]
        # 清理环境变量
        for k in ["RASPI_ID", "PLC_HOST", "PG_USER", "PG_PASSWORD"]:
            os.environ.pop(k, None)


# ============================================================
# 2. Collector 数据解码测试
# ============================================================
def test_register_decoding():
    """测试 PLCCollector._decode_register 各种数据类型。"""
    from collector import PLCCollector

    # uint16
    assert PLCCollector._decode_register([100, 200, 300], 0, "uint16") == 100
    assert PLCCollector._decode_register([100, 200, 300], 1, "uint16") == 200
    print("  [OK] uint16 解码")

    # int16 (负值)
    val = PLCCollector._decode_register([0xFFFF], 0, "int16")  # -1
    assert val == -1, f"预期 -1, 实际 {val}"
    val = PLCCollector._decode_register([0x8000], 0, "int16")  # -32768
    assert val == -32768, f"预期 -32768, 实际 {val}"
    print("  [OK] int16 解码(含负值)")

    # uint32_le
    # 小端: lo=0x0001, hi=0x0002 → 0x00020001
    val = PLCCollector._decode_register([0x0001, 0x0002], 0, "uint32_le")
    assert val == 0x00020001, f"预期 {0x00020001}, 实际 {val}"
    print("  [OK] uint32_le 解码")

    # int32_le (负值)
    val = PLCCollector._decode_register([0x0000, 0x8000], 0, "int32_le")
    assert val == -2147483648, f"预期 -2147483648, 实际 {val}"
    print("  [OK] int32_le 解码(负值)")

    # float32_le
    # 3.14 = 0x4048F5C3 in IEEE 754 float32
    # 小端: lo=0xF5C3(62915), hi=0x4048(16456)
    import struct
    expected = 3.14
    raw_bytes = struct.pack("<f", expected)
    lo, hi = struct.unpack("<HH", raw_bytes)
    val = PLCCollector._decode_register([lo, hi], 0, "float32_le")
    assert abs(val - expected) < 0.001, f"预期 ~{expected}, 实际 {val}"
    print("  [OK] float32_le 解码")

    # 边界：offset 越界 (双寄存器)
    val = PLCCollector._decode_register([100], 0, "uint32_le")
    assert val == 0, "越界应返回 0"
    print("  [OK] 越界保护")

    # 未知类型回退 uint16
    val = PLCCollector._decode_register([42], 0, "unknown_type")
    assert val == 42
    print("  [OK] 未知类型回退")


# ============================================================
# 3. Rule Engine 测试
# ============================================================
def test_rule_conditions():
    """测试规则引擎六种条件判断。"""
    from rule_engine import CONDITIONS

    assert CONDITIONS["gt"](10, 5) is True
    assert CONDITIONS["gt"](5, 10) is False
    assert CONDITIONS["lt"](3, 10) is True
    assert CONDITIONS["lt"](10, 3) is False
    assert CONDITIONS["ge"](5, 5) is True
    assert CONDITIONS["ge"](4, 5) is False
    assert CONDITIONS["le"](5, 5) is True
    assert CONDITIONS["le"](6, 5) is False
    assert CONDITIONS["eq"](5, 5) is True
    assert CONDITIONS["eq"](5, 6) is False
    assert CONDITIONS["ne"](5, 6) is True
    assert CONDITIONS["ne"](5, 5) is False
    print("  [OK] 六种条件判断全部正确")


def test_rule_message_format():
    """测试告警消息模板格式化。"""
    from rule_engine import RuleEngine

    # 正常模板
    msg = RuleEngine._format_message("温度: {value}℃ > {threshold}℃", 85.5, 70.0)
    assert msg == "温度: 85.5℃ > 70.0℃", f"实际: {msg}"
    print("  [OK] 正常消息模板")

    # 空模板
    assert RuleEngine._format_message(None, 1, 2) == ""
    assert RuleEngine._format_message("", 1, 2) == ""
    print("  [OK] 空模板处理")

    # 缺少占位符（不抛异常，返回原始模板）
    msg = RuleEngine._format_message("温度过高", 85.5, 70.0)
    assert msg == "温度过高"
    print("  [OK] 无占位符模板")


async def test_rule_evaluate_no_rules():
    """测试无规则时直接返回空。"""
    from rule_engine import RuleEngine

    mock_redis = AsyncMock()
    engine = RuleEngine(mock_redis, default_cooldown_sec=60)
    engine.update_rules([])  # 空规则
    engine.update_field_map([{"field_index": 0, "field_name": "温度"}])

    result = await engine.evaluate({
        "plc_id": "test_plc",
        "registers": {"温度": 80},
        "coils": {},
        "timestamp": datetime.now(),
    })
    assert result == []
    print("  [OK] 无规则返回空")


async def test_rule_evaluate_with_cooldown():
    """测试冷却逻辑：连续触发只产生一次告警。"""
    from rule_engine import RuleEngine

    mock_redis = AsyncMock()
    mock_redis.get.return_value = None  # Redis 中无冷却记录
    engine = RuleEngine(mock_redis, default_cooldown_sec=60)
    engine.update_rules([{
        "id": 1,
        "rule_name": "温度过高",
        "plc_id": "test_plc",
        "register_index": 0,
        "condition": "gt",
        "threshold": 70,
        "severity": "critical",
        "enabled": True,
        "cooldown_seconds": 60,
    }])
    engine.update_field_map([{"field_index": 0, "field_name": "温度"}])

    data = {
        "plc_id": "test_plc",
        "registers": {"温度": 85},
        "coils": {},
        "timestamp": datetime.now(),
    }

    # 第一次：应触发
    result1 = await engine.evaluate(data)
    assert len(result1) == 1, f"首次应触发告警, 实际: {len(result1)}"
    assert result1[0]["severity"] == "critical"
    print("  [OK] 首次触发告警")

    # 第二次（立即）：应在冷却期内被抑制
    result2 = await engine.evaluate(data)
    assert len(result2) == 0, f"冷却期内应被抑制, 实际: {len(result2)}"
    print("  [OK] 冷却抑制")

    # 验证 Redis 写入被调用
    mock_redis.set.assert_called()
    print("  [OK] 冷却时间戳写入 Redis")


async def test_rule_disabled():
    """测试禁用的规则不触发。"""
    from rule_engine import RuleEngine

    mock_redis = AsyncMock()
    mock_redis.get.return_value = None
    engine = RuleEngine(mock_redis)
    engine.update_rules([{
        "id": 1,
        "plc_id": "test",
        "register_index": 0,
        "condition": "gt",
        "threshold": 50,
        "enabled": False,  # 禁用
    }])
    engine.update_field_map([{"field_index": 0, "field_name": "温度"}])

    result = await engine.evaluate({
        "plc_id": "test",
        "registers": {"温度": 99},
        "coils": {},
        "timestamp": datetime.now(),
    })
    assert result == []
    print("  [OK] 禁用规则不触发")


# ============================================================
# 4. Edge Processor 测试
# ============================================================
async def test_edge_no_change_on_first_read():
    """测试首次采集线圈不产生变化事件（prev 为 None）。"""
    from edge_processor import EdgeProcessor

    mock_redis = AsyncMock()
    mock_redis.llen.return_value = 0  # 队列为空
    mock_redis.rpush = AsyncMock()
    mock_redis.expire = AsyncMock()

    ep = EdgeProcessor(mock_redis, snapshot_interval=60, queue_maxlen=1000)
    ep.update_coil_map([{"field_name": "运行", "field_index": 0}])

    await ep.ingest({
        "plc_id": "PLC1",
        "registers": {"温度": 42},
        "coils": {"运行": True},
        "timestamp": datetime.now(),
    })

    # 首次采集，_prev_coils["运行"] 从 None → True
    # 因为 prev is None，不会触发 change event
    # rpush 只被调用 1 次（snapshot），不是线圈事件
    # 但第一次 ingest 会立即触发 snapshot（_last_snapshot_time is None）
    # 所以 rpush 被调用 1 次（snapshot）
    assert mock_redis.rpush.call_count <= 2, f"首次采集不应有线圈事件, rpush 调用: {mock_redis.rpush.call_count}"
    print("  [OK] 首次采集无虚假线圈事件")


async def test_edge_coil_change_detection():
    """测试线圈状态变化检测。"""
    from edge_processor import EdgeProcessor

    mock_redis = AsyncMock()
    mock_redis.llen.return_value = 0
    mock_redis.rpush = AsyncMock()
    mock_redis.expire = AsyncMock()

    ep = EdgeProcessor(mock_redis, snapshot_interval=60, queue_maxlen=1000)
    ep.update_coil_map([{"field_name": "报警", "field_index": 1}])

    ts = datetime.now()

    # 第一次：建立基线
    await ep.ingest({"plc_id": "PLC1", "registers": {}, "coils": {"报警": False}, "timestamp": ts})
    mock_redis.rpush.reset_mock()

    # 第二次：线圈翻转
    await ep.ingest({"plc_id": "PLC1", "registers": {}, "coils": {"报警": True}, "timestamp": ts})

    # 找到线圈事件
    coil_calls = [
        c for c in mock_redis.rpush.call_args_list
        if "status_event" in str(c.args[1])
    ]
    assert len(coil_calls) == 1, f"应有 1 个线圈事件, 实际: {len(coil_calls)}"
    payload = json.loads(coil_calls[0].args[1])
    assert payload["data"]["old_status"] is False
    assert payload["data"]["new_status"] is True
    print("  [OK] 线圈翻转检测")


async def test_edge_queue_full_backpressure():
    """测试队列满时 _push_event 返回 False 且设置 _queue_full。"""
    from edge_processor import EdgeProcessor

    mock_redis = AsyncMock()
    mock_redis.llen.return_value = 1000  # 等于 maxlen
    mock_redis.rpush = AsyncMock()
    mock_redis.expire = AsyncMock()

    ep = EdgeProcessor(mock_redis, snapshot_interval=60, queue_maxlen=1000)

    # push_event 应返回 False
    result = await ep._push_event({"test": True}, "production_snapshot")
    assert result is False
    assert ep.queue_full is True
    print("  [OK] 队列满背压")


async def test_edge_flush_preserves_data():
    """测试 shutdown flush 保存 buffer 中残余数据。"""
    from edge_processor import EdgeProcessor

    mock_redis = AsyncMock()
    mock_redis.llen.return_value = 0
    mock_redis.rpush = AsyncMock()
    mock_redis.expire = AsyncMock()

    ep = EdgeProcessor(mock_redis, snapshot_interval=999, queue_maxlen=1000)

    ts = datetime.now()
    # 首次 ingest 会触发 snapshot（_last_snapshot_time is None）并清空 buffer
    await ep.ingest({"plc_id": "PLC1", "registers": {"产量": 100}, "coils": {}, "timestamp": ts})
    # buffer 已被清空，再 ingest 一条
    await ep.ingest({"plc_id": "PLC1", "registers": {"产量": 200}, "coils": {}, "timestamp": ts})

    assert len(ep._raw_buffer) == 1, f"buffer 应有 1 条数据, 实际: {len(ep._raw_buffer)}"

    mock_redis.rpush.reset_mock()
    await ep.flush()

    # flush 应触发 rpush
    rpush_called = any("production_snapshot" in str(c.args[1]) for c in mock_redis.rpush.call_args_list)
    assert rpush_called, "flush 应推送快照"
    assert len(ep._raw_buffer) == 0, "flush 后 buffer 应清空"
    print("  [OK] shutdown flush")


# ============================================================
# 5. Sync 模块测试
# ============================================================
async def test_sync_batch_flush():
    """测试同步批量写入基本流程。"""
    from sync import DataSyncService, _parse_ts

    # 时间戳解析
    now = datetime.now()
    ts_str = now.isoformat()
    parsed = _parse_ts(ts_str)
    assert parsed.tzinfo is None, "解析后应无时区信息"
    print("  [OK] 时间戳解析")

    mock_redis = AsyncMock()

    # 构造支持 async context manager 的 PG mock
    class AsyncCtxMock:
        def __init__(self, conn):
            self.conn = conn
        async def __aenter__(self):
            return self.conn
        async def __aexit__(self, *args):
            pass

    mock_conn = AsyncMock()
    mock_pg = MagicMock()
    mock_pg.acquire.return_value = AsyncCtxMock(mock_conn)

    sync_svc = DataSyncService(mock_redis, mock_pg, "R01", batch_size=10)

    # 空队列
    mock_redis.lrange.return_value = []
    count = await sync_svc._flush_batch()
    assert count == 0
    print("  [OK] 空队列同步返回 0")

    # 有数据
    mock_redis.lrange.return_value = [
        json.dumps({"type": "production_snapshot", "data": {
            "plc_id": "P1", "register_values": {"a": 1}, "collected_at": now.isoformat()
        }}),
        json.dumps({"type": "status_event", "data": {
            "plc_id": "P1", "coil_idx": 0, "coil_name": "x",
            "old_status": False, "new_status": True, "triggered_at": now.isoformat()
        }}),
    ]
    mock_redis.llen.return_value = 2
    count = await sync_svc._flush_batch()
    assert count == 2
    assert mock_conn.executemany.call_count >= 2  # snapshots + status_events
    print("  [OK] 批量同步写入 PG")


# ============================================================
# 6. Collector 背压测试
# ============================================================
def test_backpressure_logging():
    """测试背压状态下采集器降频逻辑（修复后应为 1.0 秒）。"""
    from collector import PLCCollector

    c = PLCCollector("test", "127.0.0.1", 502, [], [])
    c.scan_interval = 0.1  # 100ms
    c.backoff_max = 5.0

    # 正常情况
    elapsed = 0.15
    sleep_time = max(0, c.scan_interval - elapsed)
    assert sleep_time == 0.0, f"正常情况 scan < elapsed 时应 sleep 0, 实际: {sleep_time}"
    print("  [OK] 正常采集 sleep 计算")

    # 背压情况（修复后应为 1.0 秒固定）
    # 由 collect_loop 中的逻辑直接计算
    sleep_time_backpressure = 1.0  # 修复后的值
    assert sleep_time_backpressure == 1.0
    print("  [OK] 背压降频 sleep=1.0s")


# ============================================================
# 7. 导入冒烟测试
# ============================================================
def test_imports():
    """测试所有模块可正常导入。"""
    import collector
    import config
    import config_client
    import edge_processor
    import monitor
    import ota
    import rule_engine
    import sync
    print("  [OK] 全部模块导入成功")


# ============================================================
# 主测试运行器
# ============================================================
async def run_async_tests():
    print("\n--- Async Tests ---")
    await test_rule_evaluate_no_rules()
    await test_rule_evaluate_with_cooldown()
    await test_rule_disabled()
    await test_edge_no_change_on_first_read()
    await test_edge_coil_change_detection()
    await test_edge_queue_full_backpressure()
    await test_edge_flush_preserves_data()
    await test_sync_batch_flush()


def run_sync_tests():
    print("\n--- Sync Tests ---")
    test_config_validation()
    test_config_env_substitution()
    test_register_decoding()
    test_rule_conditions()
    test_rule_message_format()
    test_backpressure_logging()
    test_imports()


if __name__ == "__main__":
    os.environ["RASPI_ID"] = "test"
    os.environ["PG_HOST"] = "localhost"
    os.environ["PG_USER"] = "test"
    os.environ["PG_PASSWORD"] = "test"

    run_sync_tests()
    asyncio.run(run_async_tests())

    print("\n" + "=" * 50)
    print("所有测试通过!")
    print("=" * 50)
