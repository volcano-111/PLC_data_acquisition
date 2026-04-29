# PLC 数据采集与边缘计算系统架构设计文档

**版本**：V1.0
**日期**：2026-04-28
**状态**：草稿

---

## 一、项目概述

### 1.1 项目背景

本项目旨在构建一套基于树莓派的 PLC 数据采集与边缘计算系统，通过 pymodbus 协议采集基恩士 PLC 数据，实现实时显示、历史存储、规则引擎等边缘计算能力，并通过 WiFi 网络将数据上传至阿里云 PostgreSQL 数据库，供帆软 BI 工具进行数据分析展示。

### 1.2 系统规模

- **PLC 数量**：50 台以内
- **单台 PLC 配置**：动态配置（寄存器/线圈数量不固定）
- **采集频率**：毫秒级原始采集，边缘聚合为秒级
- **树莓派集群**：每台树莓派对应一台 PLC
- **网络环境**：WiFi 连接

### 1.3 核心需求

| 需求类型 | 具体描述 |
|---------|---------|
| 数据采集 | 毫秒级采集基恩士 PLC 数据（动态寄存器/线圈数量） |
| 产能计算 | 寄存器瞬时值直接体现当日产能 |
| 产线状态 | 线圈状态（运行/停止/报警）用于状态统计 |
| 边缘聚合 | 毫秒原始数据聚合为秒级数据上传，降低云端压力 |
| 历史存储 | 数据本地缓存 + 云端持久化存储 |
| 规则引擎 | 基于简单阈值判断的报警规则 |
| 离线缓存 | 网络断连时本地缓存，恢复后自动同步 |
| 运维监控 | 监控树莓派运行状态（CPU、内存、温度等） |
| 远程更新 | 支持 OTA 远程部署更新 |
| 配置管理 | 通过云端数据库配置表统一管理动态寄存器/线圈配置 |

---

## 二、整体架构

### 2.1 系统架构图

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                              阿里云 PostgreSQL                               │
│  ┌─────────────┐  ┌─────────────┐  ┌─────────────┐  ┌─────────────┐        │
│  │  plc_config │  │sensor_data  │  │alert_records│  │cluster_status│       │
│  └─────────────┘  └─────────────┘  └─────────────┘  └─────────────┘        │
└─────────────────────────────────────────────────────────────────────────────┘
                                        ▲
                                        │ 数据聚合批量写入
                                        │
    ┌───────────────────────────────────┴───────────────────────────────────┐
    │                         WiFi 网络层 (Internet)                          │
    └───────────────────────────────────┬───────────────────────────────────┘
                                        │
      ┌─────────────────────────────────┴─────────────────────────────────┐
      │                    树莓派集群 (每台独立部署)                         │
      └─────────────────────────────────┬─────────────────────────────────┘
                                        │
┌───────────────────────────────────────┴─────────────────────────────────────┐
│                            单台树莓派内部架构                                 │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                              │
│   ┌──────────────┐     ┌──────────────┐     ┌──────────────┐              │
│   │   pymodbus   │────▶│    Redis     │────▶│   规则引擎   │              │
│   │  采集服务     │     │   实时缓存   │     │   阈值判断   │              │
│   └──────────────┘     └──────────────┘     └──────────────┘              │
│          │                    │                    │                      │
│          │                    │                    ▼                      │
│          │                    │           ┌──────────────┐                │
│          │                    │           │  离线缓存队列  │                │
│          │                    │           │  (Redis List) │                │
│          │                    │           └──────────────┘                │
│          │                    │                    │                      │
│          ▼                    ▼                    ▼                      │
│   ┌──────────────┐     ┌──────────────┐     ┌──────────────┐              │
│   │   数据清洗   │     │   数据同步   │     │   配置管理   │              │
│   │   服务       │     │   服务       │     │   客户端     │              │
│   └──────────────┘     └──────────────┘     └──────────────┘              │
│          │                    │                    │                      │
│          │                    ▼                    │                      │
│          │             ┌──────────────┐           │                      │
│          │             │   上传队列   │           │                      │
│          │             │  (离线缓冲)  │           │                      │
│          │             └──────────────┘           │                      │
│          └───────────────────────────────────────▼──────────────────────┘│
│                                                                              │
│   ┌──────────────┐     ┌──────────────┐     ┌──────────────┐              │
│   │   Prometheus │     │node_exporter│     │  OTA 服务    │              │
│   │   监控客户端  │     │  系统监控   │     │  远程更新    │              │
│   └──────────────┘     └──────────────┘     └──────────────┘              │
│                                                                              │
└─────────────────────────────────────────────────────────────────────────────┘
                                        │
                                        ▼
                              ┌─────────────────┐
                              │   基恩士 PLC     │
                              │  (寄存器+线圈)   │
                              └─────────────────┘
```

### 2.2 分层架构说明

| 层级 | 组件 | 职责 |
|-----|-----|------|
| 设备层 | 基恩士 PLC | 提供寄存器/线圈数据 |
| 采集层 | pymodbus | 协议通信，数据采集 |
| 缓存层 | Redis | 实时数据缓存，离线队列 |
| 计算层 | 规则引擎 | 阈值判断，数据清洗 |
| 传输层 | 上传服务 | 批量数据同步 |
| 运维层 | Prometheus + OTA | 监控与远程更新 |
| 云端层 | PostgreSQL | 持久化存储，配置管理 |

---

## 三、技术选型

### 3.1 技术栈总览

| 类别 | 技术选型 | 版本要求 | 说明 |
|-----|---------|---------|-----|
| 采集框架 | pymodbus | >=3.0 | Modbus TCP/RTU 通信库 |
| 本地缓存 | Redis | >=6.0 | 实时数据 + 离线队列 |
| Python 版本 | Python | 3.9+ | 运行在树莓派上 |
| 异步框架 | asyncio | 内置 | 毫秒级采集支持 |
| 监控采集 | prometheus_client | >=0.17 | 监控数据暴露 |
| 系统监控 | node_exporter | 最新版 | CPU/内存/温度 |
| 云端数据库 | PostgreSQL | 13+ | 阿里云 RDS |
| 配置驱动 | psycopg2 / asyncpg | 最新版 | 数据库连接 |

### 3.2 关键技术说明

#### 3.2.1 pymodbus

```python
# 采集示例
from pymodbus.client import ModbusTcpClient

client = ModbusTcpClient('192.168.1.100', port=502)
result = client.read_holding_registers(address=0, count=8, unit=1)
coils = client.read_coils(address=0, count=8, unit=1)
```

#### 3.2.2 Redis 数据结构设计

| 数据类型 | Key 命名 | 用途 | TTL |
|---------|---------|------|-----|
| String | `plc:{id}:register:{idx}` | 单个寄存器值 | 10s |
| Hash | `plc:{id}:registers` | 8个寄存器哈希 | 10s |
| Hash | `plc:{id}:coils` | 8个线圈状态 | 10s |
| List | `sync:queue` | 离线同步队列 | 永久 |
| String | `sync:status` | 同步状态标识 | 60s |

---

## 四、数据库设计

### 4.1 云端数据库 (PostgreSQL)

```sql
-- ============================================
-- PLC基础配置表（简化）
-- ============================================

CREATE TABLE plc_config (
    id SERIAL PRIMARY KEY,
    plc_id VARCHAR(50) UNIQUE NOT NULL,
    plc_name VARCHAR(100),
    ip_address VARCHAR(50) NOT NULL,
    port INT DEFAULT 502,
    scan_interval_ms INT DEFAULT 100,
    enabled BOOLEAN DEFAULT TRUE,
    created_at TIMESTAMP DEFAULT NOW(),
    updated_at TIMESTAMP DEFAULT NOW()
);

-- ============================================
-- 字段配置表（每个寄存器/线圈单独定义）
-- ============================================

CREATE TABLE plc_field_config (
    id SERIAL PRIMARY KEY,
    plc_id VARCHAR(50) NOT NULL,
    field_index INT NOT NULL,
    field_type VARCHAR(20) NOT NULL,
    field_name VARCHAR(50) NOT NULL,
    unit VARCHAR(20),
    description VARCHAR(255),
    is_production_field BOOLEAN DEFAULT FALSE,
    is_status_field BOOLEAN DEFAULT FALSE,
    enabled BOOLEAN DEFAULT TRUE,
    created_at TIMESTAMP DEFAULT NOW(),
    updated_at TIMESTAMP DEFAULT NOW(),
    UNIQUE(plc_id, field_type, field_index)
);

CREATE INDEX idx_plc_field_production ON plc_field_config(plc_id, is_production_field) WHERE is_production_field = TRUE;
CREATE INDEX idx_plc_field_status ON plc_field_config(plc_id, is_status_field) WHERE is_status_field = TRUE;

-- 示例数据（实际使用时根据PLC具体定义）
-- INSERT INTO plc_field_config (plc_id, field_type, field_index, field_name, unit, description, is_production_field, is_status_field) VALUES
-- ('plc_001', 'register', 0, '产量', '件', '今日累计产量', TRUE, FALSE),
-- ('plc_001', 'register', 1, '节拍', '件/分', '当前生产节拍', FALSE, FALSE),
-- ('plc_001', 'register', 2, '目标产量', '件', '班次目标产量', FALSE, FALSE),
-- ('plc_001', 'register', 3, '设备温度', '℃', '设备当前温度', FALSE, FALSE),
-- ('plc_001', 'coil', 0, '运行', '', '产线运行状态', FALSE, TRUE),
-- ('plc_001', 'coil', 1, '报警', '', '设备报警状态', FALSE, TRUE),
-- ('plc_001', 'coil', 2, '急停', '', '急停按钮', FALSE, TRUE);

-- ============================================
-- 采集数据表
-- ============================================

CREATE TABLE plc_config (
    id SERIAL PRIMARY KEY,
    plc_id VARCHAR(50) UNIQUE NOT NULL,
    plc_name VARCHAR(100),
    ip_address VARCHAR(50) NOT NULL,
    port INT DEFAULT 502,
    register_addresses JSONB NOT NULL,    -- 寄存器地址列表，如 [0,1,2,3]
    coil_addresses JSONB,                    -- 线圈地址列表，如 [0,1,2]
    scan_interval_ms INT DEFAULT 100,
    enabled BOOLEAN DEFAULT TRUE,
    config_version INT DEFAULT 1,
    created_at TIMESTAMP DEFAULT NOW(),
    updated_at TIMESTAMP DEFAULT NOW()
);

CREATE INDEX idx_plc_config_enabled ON plc_config(enabled);

-- ============================================
-- 采集数据表
-- ============================================

CREATE TABLE sensor_data (
    id BIGSERIAL PRIMARY KEY,
    plc_id VARCHAR(50) NOT NULL,
    register_values JSONB,
    coil_values JSONB,
    data_quality VARCHAR(20) DEFAULT 'good',
    collected_at TIMESTAMP NOT NULL,
    created_at TIMESTAMP DEFAULT NOW()
);

CREATE INDEX idx_sensor_data_plc_time ON sensor_data(plc_id, collected_at);
CREATE INDEX idx_sensor_data_time ON sensor_data(collected_at);

-- ============================================
-- 报警��录��
-- ============================================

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

-- ============================================
-- 规则配置表
-- ============================================

CREATE TABLE alert_rules (
    id SERIAL PRIMARY KEY,
    rule_name VARCHAR(100) NOT NULL,
    plc_id VARCHAR(50),
    register_index INT,
    condition VARCHAR(20),
    threshold DECIMAL(20,4),
    severity VARCHAR(10) DEFAULT 'warning',
    enabled BOOLEAN DEFAULT TRUE,
    message_template VARCHAR(255),
    cooldown_seconds INT DEFAULT 60,
    created_at TIMESTAMP DEFAULT NOW(),
    updated_at TIMESTAMP DEFAULT NOW()
);

-- ============================================
-- 树莓派状态表
-- ============================================

CREATE TABLE cluster_status (
    id SERIAL PRIMARY KEY,
    raspi_id VARCHAR(50) UNIQUE NOT NULL,
    raspi_name VARCHAR(100),
    plc_id VARCHAR(50),
    cpu_usage DECIMAL(5,2),
    memory_usage DECIMAL(5,2),
    disk_usage DECIMAL(5,2),
    temperature DECIMAL(5,2),
    network_status VARCHAR(20),
    service_status VARCHAR(20),
    ip_address VARCHAR(50),
    os_version VARCHAR(50),
    app_version VARCHAR(20),
    online_status BOOLEAN DEFAULT FALSE,
    last_heartbeat TIMESTAMP,
    created_at TIMESTAMP DEFAULT NOW(),
    updated_at TIMESTAMP DEFAULT NOW()
);

CREATE INDEX idx_cluster_status_online ON cluster_status(online_status);

-- ============================================
-- 同步记录表
-- ============================================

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

-- ============================================
-- OTA 更新表
-- ============================================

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

-- ============================================
-- 系统配置表
-- ============================================

CREATE TABLE system_config (
    id SERIAL PRIMARY KEY,
    config_key VARCHAR(100) UNIQUE NOT NULL,
    config_value TEXT,
    description VARCHAR(255),
    updated_at TIMESTAMP DEFAULT NOW()
);

INSERT INTO system_config (config_key, config_value, description) VALUES
('sync_batch_size', '100', '每批次同步数据条数'),
('sync_interval_sec', '5', '同步间隔(秒)'),
('redis_cache_ttl', '10', 'Redis缓存TTL(秒)'),
('heartbeat_interval_sec', '30', '心跳间隔(秒)'),
('aggregate_seconds', '1', '边缘聚合窗口(秒)');
```

### 4.2 产能计算与状态统计视图

```sql
-- ============================================
-- 字段配置数据示例
-- ============================================
-- 实际使用时在 plc_field_config 表中配置每个PLC的寄存器/线圈定义

-- 今日产能（从 is_production_field 获取）
CREATE VIEW daily_output AS
SELECT 
    s.plc_id,
    p.plc_name,
    f.field_name,
    f.unit,
    (s.register_values->>(f.field_index::text))::int as value,
    s.collected_at
FROM sensor_data s
JOIN plc_config p ON p.plc_id = s.plc_id
JOIN plc_field_config f ON f.plc_id = s.plc_id 
    AND f.field_type = 'register' 
    AND f.is_production_field = TRUE
WHERE s.collected_at >= CURRENT_DATE
ORDER BY s.collected_at DESC;

-- 产线状态（从 is_status_field 获取）
CREATE VIEW line_status AS
SELECT 
    s.plc_id,
    p.plc_name,
    f.field_name,
    (s.coil_values->>(f.field_index::text))::bool as status,
    s.collected_at
FROM sensor_data s
JOIN plc_config p ON p.plc_id = s.plc_id
JOIN plc_field_config f ON f.plc_id = s.plc_id 
    AND f.field_type = 'coil' 
    AND f.is_status_field = TRUE
ORDER BY s.collected_at DESC;

-- 产线状态统计（运行时间比率）
CREATE VIEW line_status_stats AS
SELECT 
    s.plc_id,
    p.plc_name,
    DATE(s.collected_at) as date,
    COUNT(*) FILTER (WHERE (s.coil_values->>'0') = 'true') as "运行次数",
    COUNT(*) FILTER (WHERE (s.coil_values->>'0') = 'false') as "停止次数",
    ROUND(
        COUNT(*) FILTER (WHERE (s.coil_values->>'0') = 'true')::numeric / 
        NULLIF(COUNT(*), 0) * 100, 2
    ) as "运行率_percent",
    COUNT(*) as "总采集次数"
FROM sensor_data s
JOIN plc_config p ON p.plc_id = s.plc_id
WHERE s.collected_at >= CURRENT_DATE
GROUP BY s.plc_id, p.plc_name, DATE(s.collected_at);

-- 班次产能汇总
CREATE VIEW shift_output AS
SELECT 
    s.plc_id,
    p.plc_name,
    DATE(s.collected_at) as date,
    CASE 
        WHEN EXTRACT(HOUR FROM s.collected_at) BETWEEN 8 AND 20 THEN '白班'
        ELSE '夜班'
    END as shift,
    MAX((s.register_values->>'0')::int) as "班次产能",
    COUNT(*) as "采集次数"
FROM sensor_data s
JOIN plc_config p ON p.plc_id = s.plc_id
JOIN plc_field_config f ON f.plc_id = s.plc_id AND f.is_production_field = TRUE
WHERE s.collected_at >= CURRENT_DATE - INTERVAL '1 day'
GROUP BY s.plc_id, p.plc_name, DATE(s.collected_at), 
    CASE WHEN EXTRACT(HOUR FROM s.collected_at) BETWEEN 8 AND 20 THEN '白班' ELSE '夜班' END;

-- 全部字段最新值视图
CREATE VIEW latest_field_values AS
SELECT DISTINCT ON (s.plc_id, f.field_type, f.field_index)
    s.plc_id,
    p.plc_name,
    f.field_type,
    f.field_index,
    f.field_name,
    f.unit,
    CASE 
        WHEN f.field_type = 'register' THEN (s.register_values->>(f.field_index::text))::text
        WHEN f.field_type = 'coil' THEN (s.coil_values->>(f.field_index::text))::text
    END as value,
    s.collected_at
FROM sensor_data s
JOIN plc_config p ON p.plc_id = s.plc_id
JOIN plc_field_config f ON f.plc_id = s.plc_id AND f.enabled = TRUE
ORDER BY s.plc_id, f.field_type, f.field_index, s.collected_at DESC;
```

### 4.2 本地 Redis Key 设计

| Key 模式 | 类型 | 用途 |
|---------|------|------|
| `plc:{plc_id}:register:{idx}` | String | 单个寄存器值 |
| `plc:{plc_id}:registers` | Hash | 8个寄存器 |
| `plc:{plc_id}:coils` | Hash | 8个线圈 |
| `sync:queue` | List | 离线同步队列 |
| `sync:status` | String | 同步状态 |
| `config:plc:{plc_id}` | Hash | PLC 配置缓存 |

---

## 五、核心模块设计

### 5.1 数据采集服务

**职责**：通过 pymodbus 协议采集 PLC 数据

```python
class PLCCollector:
    def __init__(self, plc_id, host, port, registers, coils):
        self.plc_id = plc_id
        self.client = ModbusTcpClient(host, port=port)
        self.registers = registers
        self.coils = coils

    async def collect_once(self):
        registers = await self.read_registers()
        coils = await self.read_coils()
        return {
            'plc_id': self.plc_id,
            'registers': registers,
            'coils': coils,
            'timestamp': datetime.now()
        }
```

### 5.2 规则引擎

```python
def evaluate_rule(rule: dict, value: float) -> bool:
    conditions = {
        'gt': lambda v, t: v > t,
        'lt': lambda v, t: v < t,
        'ge': lambda v, t: v >= t,
        'le': lambda v, t: v <= t,
        'eq': lambda v, t: v == t,
        'ne': lambda v, t: v != t,
    }
    return conditions[rule['condition']](value, rule['threshold'])
```

### 5.4 边缘聚合服务

**作用**：将毫秒级原始数据聚合为秒级数据，大幅降低云端压力

```python
class DataAggregator:
    def __init__(self, window_size=1.0):
        self.window_size = window_size  # 聚合窗口1秒
        self.buffer = []  # 缓存原始数据

    def aggregate(self, raw_data: dict) -> dict:
        self.buffer.append(raw_data)

        # 每秒计算一次聚合值
        now = datetime.now()
        if (now - self.last_agg_time).total_seconds() >= self.window_size:
            return self._compute_aggregate()

    def _compute_aggregate(self) -> dict:
        if not self.buffer:
            return None

        registers = [d['registers'] for d in self.buffer]
        coils = [d['coils'] for d in self.buffer]

        agg = {
            'plc_id': self.buffer[0]['plc_id'],
            'collected_at': self.buffer[0]['timestamp'],
            'register_count': len(registers[0]),
            'coil_count': len(coils[0]),
            'registers': {
                f'r{i}': registers[-1][i]  # 最新值
                for i in range(len(registers[0]))
            },
            'coils': {
                f'c{i}': coils[-1][i]  # 最新状态
                for i in range(len(coils[0]))
            },
            'raw_count': len(self.buffer),  # 原始数据条数
        }
        self.buffer = []
        return agg
```

**聚合效果**：

| 指标 | 原始数据 | 聚合后 | 降低比例 |
|------|---------|--------|---------|
| 采集频率 | 10次/秒 | 1次/秒 | 90% |
| 日数据量 | 864,000条 | 86,400条 | 90% |
| 50台日总量 | 43,200,000条 | 4,320,000条 | 90% |

### 5.5 离线缓存服务

- Redis List 作为 FIFO 队列
- 队列大小限制（防止内存溢出）
- 批量打包上传

### 5.4 数据同步服务

- 正常状态：定时批量同步（每 5 秒）
- 离线状态：数据暂存队列
- 恢复后：自动同步

### 5.5 监控系统

| 指标名 | 类型 | 说明 |
|-------|------|------|
| raspi_cpu_usage | Gauge | CPU 使用率 % |
| raspi_memory_usage | Gauge | 内存使用率 % |
| raspi_temperature | Gauge | CPU 温度 |
| sync_queue_length | Gauge | 离线队列长度 |

---

## 六、数据流设计

### 6.1 正常数据流

```
PLC → pymodbus → 数据清洗 → Redis → 规则引擎 → 报警表
                                    │
                                    ▼
                              同步队列 → 云端 PostgreSQL
```

### 6.2 离线数据流

```
PLC → pymodbus → 数据清洗 → Redis缓存 → 离线队列(持久化)
                                                   │
                                             (网络断开)
                                                   ▼
                                         本地存储，等待网络恢复
```

---

## 七、部署架构

### 7.1 目录结构

```
/opt/plc-collector/
├── config/settings.yaml
├── logs/app.log
├── src/
│   ├── main.py
│   ├── collector.py
│   ├── cleaner.py
│   ├── rule_engine.py
│   ├── cache.py
│   ├── sync.py
│   ├── config_client.py
│   ├── monitor.py
│   └── ota.py
├── requirements.txt
└── start.sh
```

### 7.2 集群部署

```
部署管理服务器
      │
      │ SSH/GitOps
      ▼
┌─────────────────────────────────┐
│        树莓派集群 (1-50台)       │
├──────────┬──────────┬──────────┤
│ 树莓派1   │ 树莓派2   │ 树莓派N   │
│ PLC采集  │ PLC采集  │ PLC采集  │
│ 关联PLC1 │ 关联PLC2 │ 关联PCLN │
└──────────┴──────────┴──────────┘
```

---

## 八、性能估算（优化后）

| 项目 | 原始数据 | 聚合后 | 说明 |
|------|---------|--------|-------|
| 单台采集频率 | 10次/秒 | 1次/秒 | 边缘聚合 |
| 单台日数据量 | 864,000条 | 86,400条 | 降低90% |
| 50台日数据量 | 43,200,000条 | 4,320,000条 | 90% |
| 日存储量 | ~8.6GB | ~0.86GB | PostgreSQL可承受 |
| 90天存储量 | ~774GB | ~77GB | 需定期清理 |

---

## 九、风险与对策

| 风险 | 对策 |
|-----|------|
| WiFi 网络不稳定 | Redis 离线队列 |
| 树莓派 SD 卡损坏 | 使用 SSD/外接存储 |
| PLC 通信异常 | 自动重连机制 |
| 云端数据库超时 | 离线队列 + 重试 |

---

## 十、后续扩展

1. 时序数据库：InfluxDB 存储历史数据
2. 消息队列：MQTT/Kafka 解耦
3. 容器化：Docker 部署
4. 边缘计算增强：TensorFlow Lite 异常检测

---

**文档结束**