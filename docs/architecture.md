# PLC 数据采集与边缘计算系统架构设计文档

**版本**：V2.1
**日期**：2026-05-18
**状态**：已评审修订

---

## 一、项目概述

### 1.1 项目背景

基于树莓派的 PLC 数据采集与边缘计算系统，通过 Modbus TCP 协议采集基恩士 (Keyence) PLC 数据，在边缘侧完成聚合、规则判断和数据缓冲，通过 WiFi 将数据同步至阿里云 PostgreSQL，供帆软 BI 分析展示。

### 1.2 系统规模

| 指标 | 参数 |
|------|------|
| PLC 数量 | 50 台以内 |
| PLC 型号 | 基恩士 KV 系列（32E20T） |
| 单台 PLC 配置 | 动态寄存器/线圈（不固定数量） |
| 采集频率 | 100ms 原始采集，边缘聚合为秒级 |
| 树莓派集群 | 每台树莓派 1:1 对应一台 PLC |
| 树莓派配置 | 4B 4GB |
| 网络环境 | 以太网口直连 PLC + WiFi 连公网 |

### 1.3 核心需求

| 需求类型 | 描述 |
|---------|------|
| 数据采集 | 100ms 级 Modbus TCP 采集寄存器 (holding registers) 和线圈 (coils) |
| 边缘聚合 | 寄存器每 5-60 秒聚合快照，线圈仅变化时生成事件 |
| 聚合模式 | `last` 取最新值 / `stats` 统计 avg/max/min / `none` 不写入 |
| 数据类型 | uint16 / int16 / uint32_le / int32_le / float32_le |
| 规则引擎 | 6 种条件 (gt/lt/ge/le/eq/ne) + cooldown 抑制 + Redis 持久化 |
| 离线缓冲 | Redis List 队列，200,000 条上限（约 55 小时），80% 告警 |
| 配置热更新 | 30 秒版本号轮询，无需重启 |
| OTA 更新 | 定期检查 → 下载 tar.gz → SHA256 校验 → 替换重启 |
| 运维监控 | CPU/内存/温度/磁盘 + Prometheus 指标 + HTTP 健康检查 |
| 数据保留 | 云端定时清理 90 天前数据 (pg_cron / cron) |

---

## 二、整体架构

### 2.1 系统架构图

```
┌──────────────────────────────────────────────────────────────────┐
│                        阿里云 PostgreSQL                         │
│  ┌──────────┐ ┌────────────────┐ ┌───────────┐ ┌──────────────┐ │
│  │plc_config│ │production_     │ │status_    │ │cluster_      │ │
│  ├──────────┤ │  snapshot      │ │events     │ │status        │ │
│  │plc_field │ ├────────────────┤ ├───────────┤ ├──────────────┤ │
│  │_config   │ │alert_records   │ │alert_rules│ │sync_records  │ │
│  ├──────────┤ └────────────────┘ └───────────┘ ├──────────────┤ │
│  │ota_      │                                  │system_config │ │
│  │releases  │                                  └──────────────┘ │
│  └──────────┘                                                    │
└────────────────────────────────┬─────────────────────────────────┘
                                 ▲
                                 │ 批量同步 (5s) / 心跳 (30s) / 配置轮询 (30s)
                                 │
                    ┌────────────┴────────────┐
                    │      WiFi 网络层          │
                    └────────────┬────────────┘
                                 │
┌────────────────────────────────┴─────────────────────────────────┐
│                   树莓派集群 (每台独立部署，最多 50 台)               │
├──────────────────────────────────────────────────────────────────┤
│                                                                    │
│  ┌──────────────┐   ┌──────────────┐   ┌──────────────┐          │
│  │  PLCCollector │──▶│ EdgeProcessor│──▶│  RuleEngine  │          │
│  │  (100ms)     │   │  聚合+变化检测 │   │  阈值判断     │          │
│  └──────┬───────┘   └──────┬───────┘   └──────┬───────┘          │
│         │                  │                   │                  │
│         ▼                  ▼                   ▼                  │
│  ┌───────────────────────────────────────────────────────┐       │
│  │                    Redis (本地)                         │       │
│  │  ┌──────────────┐  ┌──────────────┐  ┌──────────────┐ │       │
│  │  │ 实时缓存      │  │ sync:queue   │  │ alert:cooldown│ │       │
│  │  │ (TTL=10s)   │  │ (FIFO List)  │  │:* (TTL=冷却) │ │       │
│  │  └──────────────┘  └──────┬───────┘  └──────────────┘ │       │
│  └───────────────────────────┼───────────────────────────┘       │
│                              │                                    │
│  ┌───────────────────────────┼───────────────────────────┐       │
│  │   DataSyncService         │   ConfigClient  │  OTA    │       │
│  │   批量上传 (5s)            │   版本轮询 (30s) │  远程更新│       │
│  │   心跳 (30s)              │                 │         │       │
│  └───────────────────────────┴─────────────────┴─────────┘       │
│                                                                    │
│  ┌───────────────────────┐  ┌──────────────────────┐             │
│  │  SystemMonitor         │  │  Health HTTP :8080   │             │
│  │  psutil + Prometheus   │  │  /health /metrics    │             │
│  │  :9101                │  │                      │             │
│  └───────────────────────┘  └──────────────────────┘             │
│                                                                    │
└──────────────────────────────────────────────────────────────────┘
                                 │
                                 │ 以太网直连
                                 ▼
                    ┌─────────────────────┐
                    │   基恩士 PLC          │
                    │   (Modbus TCP :502)  │
                    └─────────────────────┘
```

### 2.2 分层架构

| 层级 | 组件 | 职责 |
|-----|-----|------|
| 设备层 | 基恩士 PLC | 提供 holding registers (FC3) 和 coils (FC1) |
| 采集层 | PLCCollector (pymodbus) | 100ms 周期 Modbus TCP 通信，自动重连，多数据类型解码 |
| 缓冲层 | Redis | 实时缓存 (TTL=10s)，离线队列 (FIFO)，配置缓存，冷却状态 |
| 计算层 | EdgeProcessor + RuleEngine | 聚合快照，变化检测，阈值告警，冷却抑制 |
| 同步层 | DataSyncService | 批量写入 PG，心跳上报 |
| 配置层 | ConfigClient | 30 秒版本轮询，热重载，零停机配置变更 |
| 运维层 | SystemMonitor + HealthServer | 系统指标暴露，健康检查端点，Prometheus 集成 |
| 云端层 | PostgreSQL | 持久化存储，配置管理，分析视图 |

---

## 三、技术选型

| 类别 | 技术 | 版本 | 说明 |
|-----|------|------|-----|
| 语言 | Python | 3.8+ | asyncio 异步框架 |
| Modbus 库 | pymodbus | >=3.0 | AsyncModbusTcpClient |
| 本地存储 | Redis | >=6.0 | 实时缓存 + 离线队列 + 配置缓存 |
| 云端数据库 | PostgreSQL | 13+ | 阿里云 RDS |
| 异步 DB 驱动 | asyncpg | >=0.29 | 连接池 + 批量写入 |
| 系统监控 | psutil | >=5.9 | CPU/内存/磁盘/温度 |
| 指标暴露 | prometheus_client | >=0.17 | 替代 node_exporter 节省 50MB |
| HTTP 客户端 | aiohttp | >=3.9 | OTA 下载 |
| 配置解析 | PyYAML | >=6.0 | settings.yaml |

---

## 四、数据库设计

### 4.1 云端表结构

```sql
-- PLC 基础配置表
CREATE TABLE plc_config (
    id SERIAL PRIMARY KEY,
    plc_id VARCHAR(50) UNIQUE NOT NULL,
    plc_name VARCHAR(100),
    raspi_id VARCHAR(50),
    ip_address VARCHAR(50) NOT NULL,
    port INT DEFAULT 502,
    scan_interval_ms INT DEFAULT 100,
    enabled BOOLEAN DEFAULT TRUE,
    config_version INT DEFAULT 1,
    created_at TIMESTAMP DEFAULT NOW(),
    updated_at TIMESTAMP DEFAULT NOW()
);
CREATE INDEX idx_plc_config_raspi ON plc_config(raspi_id);

-- 字段配置表
-- field_type: 'register'=保持寄存器, 'coil'=线圈
-- agg_mode: 'last'=最新值, 'stats'=avg/max/min, 'none'=不写入
-- data_type: uint16/int16/uint32_le/int32_le/float32_le
CREATE TABLE plc_field_config (
    id SERIAL PRIMARY KEY,
    plc_id VARCHAR(50) NOT NULL,
    field_index INT NOT NULL,
    field_type VARCHAR(20) NOT NULL CHECK (field_type IN ('register','coil')),
    field_name VARCHAR(50) NOT NULL,
    unit VARCHAR(20),
    description VARCHAR(255),
    is_production_field BOOLEAN DEFAULT FALSE,
    is_status_field BOOLEAN DEFAULT FALSE,
    agg_mode VARCHAR(10) DEFAULT 'last',
    data_type VARCHAR(20) DEFAULT 'uint32_le',
    enabled BOOLEAN DEFAULT TRUE,
    created_at TIMESTAMP DEFAULT NOW(),
    updated_at TIMESTAMP DEFAULT NOW(),
    UNIQUE(plc_id, field_type, field_index)
);

-- 产量快照表（寄存器聚合结果）
CREATE TABLE production_snapshot (
    id BIGSERIAL PRIMARY KEY,
    plc_id VARCHAR(50) NOT NULL,
    register_values JSONB NOT NULL,
    collected_at TIMESTAMP NOT NULL
);
CREATE INDEX idx_prod_plc_time ON production_snapshot(plc_id, collected_at DESC);

-- 状态事件表（仅线圈变化时写入）
CREATE TABLE status_events (
    id BIGSERIAL PRIMARY KEY,
    plc_id VARCHAR(50) NOT NULL,
    coil_idx INT NOT NULL,
    coil_name VARCHAR(50),
    old_status BOOLEAN,
    new_status BOOLEAN,
    triggered_at TIMESTAMP NOT NULL
);
CREATE INDEX idx_status_plc_time ON status_events(plc_id, triggered_at DESC);

-- 报警记录表
CREATE TABLE alert_records (
    id BIGSERIAL PRIMARY KEY,
    plc_id VARCHAR(50) NOT NULL,
    alert_rule_id INT,
    register_index INT,
    threshold_value DECIMAL(20,4),
    actual_value DECIMAL(20,4),
    alert_type VARCHAR(20),
    severity VARCHAR(10) DEFAULT 'warning',
    message TEXT,
    triggered_at TIMESTAMP NOT NULL,
    acknowledged_at TIMESTAMP,
    acknowledged_by VARCHAR(50),
    created_at TIMESTAMP DEFAULT NOW()
);
CREATE INDEX idx_alert_plc_time ON alert_records(plc_id, triggered_at);

-- 告警规则配置表
CREATE TABLE alert_rules (
    id SERIAL PRIMARY KEY,
    rule_name VARCHAR(100) NOT NULL,
    plc_id VARCHAR(50),
    register_index INT,
    condition VARCHAR(20) CHECK (condition IN ('gt','lt','ge','le','eq','ne')),
    threshold DECIMAL(20,4),
    severity VARCHAR(10) DEFAULT 'warning',
    enabled BOOLEAN DEFAULT TRUE,
    message_template VARCHAR(255),
    cooldown_seconds INT DEFAULT 60,
    created_at TIMESTAMP DEFAULT NOW(),
    updated_at TIMESTAMP DEFAULT NOW()
);

-- 树莓派集群状态表
CREATE TABLE cluster_status (
    id SERIAL PRIMARY KEY,
    raspi_id VARCHAR(50) UNIQUE NOT NULL,
    raspi_name VARCHAR(100),
    plc_id VARCHAR(50),
    sync_queue_length INT DEFAULT 0,
    online_status BOOLEAN DEFAULT FALSE,
    last_heartbeat TIMESTAMP,
    created_at TIMESTAMP DEFAULT NOW(),
    updated_at TIMESTAMP DEFAULT NOW()
);

-- 同步审计记录表
CREATE TABLE sync_records (
    id BIGSERIAL PRIMARY KEY,
    raspi_id VARCHAR(50) NOT NULL,
    sync_type VARCHAR(20),
    records_count INT,
    status VARCHAR(20),
    error_message TEXT,
    started_at TIMESTAMP,
    completed_at TIMESTAMP,
    created_at TIMESTAMP DEFAULT NOW()
);

-- OTA 发布表
CREATE TABLE ota_releases (
    id SERIAL PRIMARY KEY,
    version VARCHAR(20) NOT NULL,
    release_notes TEXT,
    download_url VARCHAR(500),
    file_hash VARCHAR(64),
    file_size BIGINT,
    is_mandatory BOOLEAN DEFAULT FALSE,
    is_stable BOOLEAN DEFAULT TRUE,
    target_raspis VARCHAR[],
    created_at TIMESTAMP DEFAULT NOW()
);

-- 系统配置表
CREATE TABLE system_config (
    id SERIAL PRIMARY KEY,
    config_key VARCHAR(100) UNIQUE NOT NULL,
    config_value TEXT,
    description VARCHAR(255),
    updated_at TIMESTAMP DEFAULT NOW()
);
```

### 4.2 分析视图

```sql
-- 今日产能明细
CREATE VIEW daily_output AS
SELECT
    s.plc_id,
    p.plc_name,
    s.register_values,
    s.collected_at
FROM production_snapshot s
JOIN plc_config p ON p.plc_id = s.plc_id
WHERE s.collected_at >= CURRENT_DATE
ORDER BY s.collected_at DESC;

-- 产线运行率（从 status_events 统计线圈 "运行" 的变化）
CREATE VIEW line_runtime_stats AS
SELECT
    plc_id,
    coil_name,
    DATE(triggered_at) AS date,
    COUNT(*) FILTER (WHERE new_status = TRUE) AS run_count,
    COUNT(*) AS total_changes
FROM status_events
WHERE coil_name = '运行'
  AND triggered_at >= CURRENT_DATE - INTERVAL '7 days'
GROUP BY plc_id, coil_name, DATE(triggered_at);

-- 班次产能
CREATE VIEW shift_output AS
SELECT
    s.plc_id,
    p.plc_name,
    DATE(s.collected_at) AS date,
    CASE WHEN EXTRACT(HOUR FROM s.collected_at) BETWEEN 8 AND 20
         THEN '白班' ELSE '夜班' END AS shift,
    MAX((s.register_values->>'产量')::numeric) AS shift_max_output
FROM production_snapshot s
JOIN plc_config p ON p.plc_id = s.plc_id
WHERE s.collected_at >= CURRENT_DATE - INTERVAL '1 day'
  AND s.register_values ? '产量'
GROUP BY s.plc_id, p.plc_name, DATE(s.collected_at),
    CASE WHEN EXTRACT(HOUR FROM s.collected_at) BETWEEN 8 AND 20
         THEN '白班' ELSE '夜班' END;
```

### 4.3 本地 Redis Key 设计

| Key 模式 | 类型 | 用途 | TTL |
|---------|------|------|-----|
| `plc:{id}:register:{name}` | String | 单个寄存器最新值 | 10s |
| `plc:{id}:registers` | Hash | 全部寄存器最新值 | 10s |
| `plc:{id}:coils` | Hash | 全部线圈最新状态 | 10s |
| `sync:queue` | List | 离线同步队列 (FIFO) | 604800s (7 天) |
| `sync:status` | String | 同步状态标识 (ok/offline) | 60s |
| `config:plc:{id}` | Hash | PLC 配置缓存 | 3600s (1 小时) |
| `config:version:{raspi_id}` | String | 本地配置版本号 | 3600s |
| `alert:cooldown:{plc}:{rule}:{idx}` | String | 规则冷却时间戳 (ISO) | 冷却时长 (≥60s) |

### 4.4 云端数据生命周期

数据清理从边缘设备剥离，统一在云端执行，避免 50 台树莓派各自执行 DELETE 的冗余和资源浪费。

**方案一：pg_cron（推荐，需安装扩展）**

```sql
CREATE EXTENSION pg_cron;

SELECT cron.schedule('cleanup-snapshots', '0 3 * * *',
    'DELETE FROM production_snapshot WHERE collected_at < NOW() - INTERVAL ''90 days''');
SELECT cron.schedule('cleanup-events',    '5 3 * * *',
    'DELETE FROM status_events WHERE triggered_at < NOW() - INTERVAL ''90 days''');
SELECT cron.schedule('cleanup-alerts',    '10 3 * * *',
    'DELETE FROM alert_records WHERE triggered_at < NOW() - INTERVAL ''90 days''');
SELECT cron.schedule('cleanup-sync',      '15 3 * * *',
    'DELETE FROM sync_records WHERE completed_at < NOW() - INTERVAL ''90 days''');
```

**方案二：系统 crontab + Python 脚本（通用，无额外依赖）**

```bash
# 在任意可访问 PG 的服务器上添加 cron
0 3 * * * PG_HOST=xxx PG_USER=xxx PG_PASSWORD=xxx python3 /opt/plc-collector/scripts/cloud_cleanup.py --retention-days 90 >> /var/log/plc-cleanup.log 2>&1
```

详见 `scripts/cloud_cleanup.py` 和 `scripts/cloud_cleanup.sql`。

---

## 五、核心模块设计

### 5.1 数据采集服务 (collector.py)

**PLCCollector** — 100ms 周期 Modbus TCP 采集

- `collect_once()`: 读取 holding registers (FC3) + coils (FC1)，按 plc_field_config 映射为 `{field_name: value}`
- `_decode_register()`: 支持 5 种数据类型解码:
  - `uint16` / `int16` — 单寄存器 (16-bit)
  - `uint32_le` / `int32_le` / `float32_le` — 双寄存器 (32-bit 小端)
  - 未知类型自动回退为 uint16
- `_ensure_client()`: 断连自动重连，指数退避 (1s → 2s → 4s → ... → 60s 上限)
- `_cache_to_redis()`: 采集后立即写入 Redis 实时缓存 (TTL=10s)
- `reconfigure()`: 热更新寄存器/线圈配置，原子替换防止读到新旧混合
- 背压机制: 队列满时采集频率从 100ms 降为 1s，队列恢复后自动提升
- 回调 `on_collect(data)` 将数据送入 EdgeProcessor 和 RuleEngine

### 5.2 边缘聚合与变化检测 (edge_processor.py)

**EdgeProcessor** — 毫秒数据聚合 + 线圈变化检测

- `ingest(raw_data)`: 每次采集数据进入 `_raw_buffer`
- **寄存器快照**: 每 `snapshot_interval` 秒 (默认 60s) 聚合 buffer 内数据:
  - `last` 模式: `{"产量": {"last": 120}}`
  - `stats` 模式: `{"温度": {"avg": 43.2, "max": 48, "min": 38, "raw_count": 600}}`
  - `none` 模式: 跳过不写入
- **线圈变化检测**: 对比 `_prev_coils`，状态翻转时立即生成 `status_event` 推入队列
- 热重载时 `_prev_coils` 清空重建，避免残留状态干扰
- 队列满时暂停新数据入队，`_last_snapshot_time` 持续更新避免死循环重试
- `flush()`: shutdown 时强制将 buffer 内残余数据生成最终快照

### 5.3 规则引擎 (rule_engine.py)

**RuleEngine** — 阈值规则评估 + 告警生成

- 从 `alert_rules` 表加载规则，实时比对寄存器值
- 支持 6 种条件: `gt` / `lt` / `ge` / `le` / `eq` / `ne`
- **冷却抑制**: 同一规则触发后，在 cooldown_seconds 内不会重复告警
- **Redis 持久化**: 冷却时间戳同时写入 Redis (`alert:cooldown:*`)，进程重启后可恢复冷却状态
- **内存清理**: 每 5 分钟清理超过 `max_cooldown * 2` 的过期记录，防止泄漏
- 告警消息模板支持 `{value}` 和 `{threshold}` 占位符
- 触发告警写入 `sync:queue` → `alert_records` 表

### 5.4 数据同步服务 (sync.py)

**DataSyncService** — 批量数据上传 + 心跳

- 每 5 秒从 `sync:queue` 批量读取，按 type 分类写入三张表:
  - `production_snapshot` — 寄存器快照
  - `status_events` — 线圈状态变化
  - `alert_records` — 告警记录
- **at-least-once 语义**: 先写 PG 成功后再 `ltrim` 出队，ltrim 失败时下次重传
- **自适应批次**: 队列深时自动增大批次 (100 → 300 → 500)
- **离线重试**: PG 不可达时指数退避 (5s → 10s → 20s → ... → 320s)
- **无效数据审计**: JSON 解析失败的条目记录到 `sync_records` 表 (status=`dropped_invalid`)
- 每 30 秒心跳写入 `cluster_status` (UPSERT)
- `drain()`: shutdown 前最多 30 秒清空队列

### 5.5 配置管理客户端 (config_client.py)

**ConfigClient** — 30 秒版本轮询 + 零停机热更新

- 启动时立即拉取配置，之后每 30 秒轮询 `plc_config.config_version`
- 版本号变更时在单事务内拉取 plc_config + plc_field_config，保证一致性
- 配置缓存到 Redis，1 小时 TTL 防止永久占用内存
- 回调 `on_update(plc_id, config, registers, coils)` 同时更新:
  - Collector: 寄存器/线圈映射 + 连接参数
  - EdgeProcessor: 聚合模式 + 线圈索引映射
  - RuleEngine: 字段索引映射 + 告警规则重载
- PG 不可达时指数退避重试

### 5.6 系统监控 (monitor.py)

**SystemMonitor** — 系统指标 + 健康检查

- psutil 采集: CPU 使用率 / 内存使用率 / 磁盘使用率 (按挂载点) / CPU 温度
- **温度读取**: 优先 `psutil.sensors_temperatures()` (cpu_thermal/coretemp)，回退 `/sys/class/thermal/thermal_zone0/temp` (树莓派)
- Prometheus 指标 (:9101):
  - `raspi_cpu_usage` / `raspi_memory_usage` / `raspi_temperature` / `raspi_disk_usage` (Gauge)
  - `sync_queue_length` / `sync_queue_full` (Gauge)
  - `modbus_read_errors` (Counter)
  - `collect_interval_ms` (Histogram, buckets: 50/75/100/125/150/200/300)
- **健康检查 HTTP (:8080)**:
  - `/health` — JSON/HTML 健康状态 (redis/pg/collecting)
  - `/metrics` — 302 重定向到 Prometheus 端点
- 替代 node_exporter，节省约 50MB 内存

### 5.7 OTA 服务 (ota.py)

**OTAService** — 远程更新

- 每 300 秒检查 `ota_releases` 表，按 `is_stable` + `target_raspis` 筛选
- 版本号比对 (语义版本)，仅下载新版本
- 下载 tar.gz → SHA256 校验 → 备份旧目录 → 解压替换 → 调用 start.sh restart
- 安装失败自动回滚到备份目录
- 所有 `subprocess.run` 带 `check=True`，错误传播到日志

---

## 六、数据流设计

### 6.1 正常数据流

```
PLC (Modbus TCP)
      │
      ▼ (100ms)
PLCCollector.collect_once()
      │
      ├──▶ Redis 实时缓存 (TTL=10s)
      │
      └──▶ on_collect callback
                │
                ├──▶ EdgeProcessor.ingest()
                │         │
                │         ├── coil 变化? → status_event → sync:queue
                │         │
                │         └── snapshot_interval 到? → production_snapshot → sync:queue
                │
                └──▶ RuleEngine.evaluate()
                          │
                          └── 阈值触发? → alert_record → sync:queue
                                              │
                                              └── on_alert callback → WARNING 日志

DataSyncService (每 5s)
      │
      ├── lrange sync:queue 0 batch-1
      ├── 分类: snapshots / status_events / alerts
      ├── executemany → PostgreSQL
      └── ltrim 出队
```

### 6.2 离线缓冲与恢复

```
网络断开
      │
      ▼
sync:queue 持续增长 (FIFO)
  · 160,000 条 (80%) → WARNING 日志
  · 200,000 条 → queue_full → 采集降频至 1s
      │
网络恢复
      │
      ▼
DataSyncService 自动重连 (指数退避)
  · 自适应批次加速追赶 (100→300→500)
  · 队列清空后恢复正常采集频率
```

### 6.3 配置热更新流程

```
ConfigClient.poll_loop() (每 30s)
      │
      ▼
SELECT config_version FROM plc_config WHERE raspi_id=$1
      │
      ├── 版本未变 → 跳过
      │
      └── 版本变更 →
            │
            ├── 单事务拉取 plc_config + plc_field_config + alert_rules
            ├── 缓存到 Redis (TTL=1h)
            │
            └── on_update 回调:
                  ├── Collector.reconfigure()     → 原子替换寄存器/线圈列表
                  ├── EdgeProcessor.update_agg_modes() → 更新聚合模式
                  ├── EdgeProcessor.update_coil_map()  → 重建线圈索引 + 清空 prev
                  ├── RuleEngine.update_field_map()    → 重建字段索引
                  └── RuleEngine.update_rules()        → 重载告警规则
```

### 6.4 优雅关闭流程

```
SIGINT / SIGTERM
      │
      ▼
1. collector.stop()        — 停采集，防止新数据进入
2. processor.flush()       — buffer 中残余数据强制快照
3. config/monitor/ota.stop() — 停非关键服务
4. sync_svc.drain()        — 最多 30 秒排干队列
5. sync_svc.stop()
6. cancel all tasks        — asyncio.gather(return_exceptions=True)
7. redis.aclose() + pg_pool.close()
```

---

## 七、项目结构

```
plc-collector/
├── config/
│   ├── settings.yaml         # 主配置（支持 ${ENV} 占位符替换）
│   └── redis.conf            # Redis 配置（768MB + volatile-lru + RDB）
├── src/
│   ├── main.py               # 入口：模块串联，信号处理，优雅关闭
│   ├── config.py             # 配置 schema 校验 (validate)
│   ├── config_client.py      # 30s 配置版本轮询热更新
│   ├── collector.py          # Modbus TCP 100ms 采集 + 多类型解码
│   ├── edge_processor.py     # 边缘聚合 (last/stats/none) + 线圈变化检测
│   ├── rule_engine.py        # 阈值规则引擎 + Redis 冷却持久化
│   ├── sync.py               # 批量同步 PG + 心跳
│   ├── monitor.py            # psutil 监控 + Prometheus 指标 + HTTP 健康检查
│   └── ota.py                # OTA 远程更新 (下载→校验→替换→重启)
├── tests/
│   ├── simulate_plc.py       # Modbus PLC 模拟器 (pymodbus SimDevice)
│   ├── read_plc.py           # 直读 PLC 诊断工具
│   ├── init_db.py            # 一键建表 + 种子数据
│   ├── verify_db.py          # 云端数据验证
│   ├── test_all.py           # 单元测试套件 (31 项)
│   └── test_integration.py   # 联调测试 (PLC 模拟器 + Collector)
├── docs/
│   ├── architecture_v2.md    # 架构设计文档 (本文档)
│   └── deploy_guide.md       # 产线部署操作指南
├── scripts/
│   ├── cloud_cleanup.py      # 云端数据清理脚本 (cron)
│   └── cloud_cleanup.sql     # pg_cron 清理 SQL
├── requirements.txt
├── plc-collector.service     # systemd 服务单元文件
└── start.sh                  # 启动/停止/重启/状态脚本
```

---

## 八、性能估算

### 8.1 数据写入量

| 指标 | 原方案 (1s 全量) | 当前方案 (5s 快照 + 变化事件) | 压缩比 |
|------|-----------------|---------------------------|--------|
| 单台 register 日写入 | 86,400 条 | 17,280 条 | 5x |
| 单台 coil 日写入 | 86,400 条 | ~200 条 | 432x |
| 单台日总写入 | 86,400 条 | ~17,480 条 | ~5x |
| 50 台日总写入 | 4,320,000 条 | ~874,000 条 | ~5x |
| 日存储量 | ~0.86 GB | ~0.17 GB | 5x |
| 90 天存储量 | ~77 GB | ~15 GB | 5x |

### 8.2 树莓派资源

| 指标 | 值 | 说明 |
|------|-----|------|
| Redis 内存上限 | 768 MB | maxmemory 配置 |
| 离线队列深度 | 200,000 条 | 约 100 MB |
| 离线支撑时长 | ~55 小时 | 按 1 条/秒 估算 |
| 内存占用 (应用) | ~80 MB | Python + asyncio |
| 内存占用 (Redis) | ~120 MB | 含 200K 队列 |
| 磁盘 I/O | 低 | Redis RDB 每 15 分钟一次 |

---

## 九、容错与异常处理

| 异常场景 | 处理策略 |
|---------|---------|
| PLC 通信中断 | `_ensure_client()` 指数退避重连，采集返回空数据，不崩溃 |
| Modbus 读超时 | 2s 超时，记录 error_count，下次循环自动重试 |
| WiFi 断开 | sync:queue 缓冲，恢复后 FIFO 批量上传 |
| PostgreSQL 不可达 | 指数退避重试，队列积压，80% 告警，100% 采集降频 |
| Redis 不可达 | 采集仍继续，缓存写入静默失败，sync 退避 |
| sync:queue 满 (200K) | 采集降频至 1s，新数据丢弃并记录日志 |
| 无效 JSON 在队列中 | 解析失败条目记录到 sync_records 表 (status=dropped_invalid) |
| 配置错误 | validate() 启动时检查，ConfigError 明确提示缺失字段/类型错误/未解析占位符 |
| 未解析 ${ENV} 占位符 | 正则提取占位符列表，精准替换，未设置的环境变量保留占位符供 validate 检测 |
| OTA 安装失败 | 自动回滚到备份目录，错误记录到日志 |
| 进程重启 | Redis 中冷却状态自动恢复，离线队列不丢失 (RDB 持久化) |

---

## 十、风险与对策

| 风险 | 影响 | 对策 |
|------|------|------|
| SD 卡频繁写入损坏 | 数据丢失 | SSD 外接存储，Redis RDB + logrotate |
| WiFi 网络不稳定 | 数据延迟 | 离线队列 55 小时缓冲，自适应批次追赶 |
| 云端 PG 故障 | 数据积压 | 本地 Redis 缓冲 + 自动重连 |
| Redis 内存溢出 | 数据丢失 / OOM | maxmemory 768MB + volatile-lru + 队列上限 |
| 配置变更未生效 | 新旧配置并存 | 30s 版本轮询，单事务拉取，原子替换 |
| 告警风暴 | 运维疲劳 | cooldown 抑制 (默认 60s) + 冷却 Redis 持久化 |
| 树莓派过热 | 性能下降 | 温度监控 (>80°C 告警)，Prometheus 指标 |
| pymodbus API 变更 | 启动失败 | 3.13 兼容适配 (device_id, connect async) |

---

## 十一、版本历史

| 版本 | 日期 | 变更 |
|------|------|------|
| V1.0 | 2026-04-30 | 初始版本 |
| V2.0 | 2026-05-07 | 新增聚合模式 (last/stats/none)、多数据类型解码、OTA 更新、HTTP 健康检查、系统监控 |
| V2.1 | 2026-05-18 | 规则引擎 Redis 冷却持久化、背压修复、队列满死循环修复、无效数据审计、collector 解码回退修复、测试套件完善 |

---

**文档结束**
