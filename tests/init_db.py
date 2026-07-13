#!/usr/bin/env python3
"""初始化 PostgreSQL 数据库 — 建表 + 种子数据。

用法: python tests/init_db.py

环境变量: PG_HOST, PG_PORT, PG_USER, PG_PASSWORD, PG_DATABASE
"""

import asyncio, os
import asyncpg

SQL = r"""
CREATE TABLE IF NOT EXISTS plc_config (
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
CREATE INDEX IF NOT EXISTS idx_plc_config_raspi ON plc_config(raspi_id);

CREATE TABLE IF NOT EXISTS plc_field_config (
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
    data_type VARCHAR(20) DEFAULT 'float32_le',
    enabled BOOLEAN DEFAULT TRUE,
    created_at TIMESTAMP DEFAULT NOW(),
    updated_at TIMESTAMP DEFAULT NOW(),
    UNIQUE(plc_id, field_type, field_index)
);

CREATE TABLE IF NOT EXISTS production_snapshot (
    id BIGSERIAL PRIMARY KEY,
    plc_id VARCHAR(50) NOT NULL,
    register_values JSONB NOT NULL,
    collected_at TIMESTAMP NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_prod_plc_time ON production_snapshot(plc_id, collected_at DESC);

CREATE TABLE IF NOT EXISTS status_events (
    id BIGSERIAL PRIMARY KEY,
    plc_id VARCHAR(50) NOT NULL,
    coil_idx INT NOT NULL,
    coil_name VARCHAR(50),
    old_status BOOLEAN,
    new_status BOOLEAN,
    triggered_at TIMESTAMP NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_status_plc_time ON status_events(plc_id, triggered_at DESC);

CREATE TABLE IF NOT EXISTS alert_records (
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
CREATE INDEX IF NOT EXISTS idx_alert_plc_time ON alert_records(plc_id, triggered_at);

CREATE TABLE IF NOT EXISTS alert_rules (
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

CREATE TABLE IF NOT EXISTS cluster_status (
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


CREATE TABLE IF NOT EXISTS ota_releases (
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

CREATE TABLE IF NOT EXISTS system_config (
    id SERIAL PRIMARY KEY,
    config_key VARCHAR(100) UNIQUE NOT NULL,
    config_value TEXT,
    description VARCHAR(255),
    updated_at TIMESTAMP DEFAULT NOW()
);

-- ===== Foreign Keys =====
-- All FKs use CASCADE so deleting a PLC from plc_config cleans up fully.
-- alert_records → alert_rules uses SET NULL to retain alert history after rule deletion.

ALTER TABLE plc_field_config DROP CONSTRAINT IF EXISTS fk_field_config_plc;
ALTER TABLE plc_field_config
    ADD CONSTRAINT fk_field_config_plc
    FOREIGN KEY (plc_id) REFERENCES plc_config(plc_id) ON DELETE CASCADE;

ALTER TABLE alert_rules DROP CONSTRAINT IF EXISTS fk_alert_rules_plc;
ALTER TABLE alert_rules
    ADD CONSTRAINT fk_alert_rules_plc
    FOREIGN KEY (plc_id) REFERENCES plc_config(plc_id) ON DELETE CASCADE;

ALTER TABLE alert_records DROP CONSTRAINT IF EXISTS fk_alert_records_plc;
ALTER TABLE alert_records
    ADD CONSTRAINT fk_alert_records_plc
    FOREIGN KEY (plc_id) REFERENCES plc_config(plc_id) ON DELETE CASCADE;

CREATE INDEX IF NOT EXISTS idx_alert_records_rule ON alert_records(alert_rule_id);
ALTER TABLE alert_records DROP CONSTRAINT IF EXISTS fk_alert_records_rule;
ALTER TABLE alert_records
    ADD CONSTRAINT fk_alert_records_rule
    FOREIGN KEY (alert_rule_id) REFERENCES alert_rules(id) ON DELETE SET NULL;

ALTER TABLE status_events DROP CONSTRAINT IF EXISTS fk_status_events_plc;
ALTER TABLE status_events
    ADD CONSTRAINT fk_status_events_plc
    FOREIGN KEY (plc_id) REFERENCES plc_config(plc_id) ON DELETE CASCADE;

ALTER TABLE production_snapshot DROP CONSTRAINT IF EXISTS fk_production_snapshot_plc;
ALTER TABLE production_snapshot
    ADD CONSTRAINT fk_production_snapshot_plc
    FOREIGN KEY (plc_id) REFERENCES plc_config(plc_id) ON DELETE CASCADE;
"""

SEED = r"""
DELETE FROM plc_field_config WHERE plc_id = 'plc_32E20T_1';
DELETE FROM alert_rules WHERE plc_id = 'plc_32E20T_1';
DELETE FROM plc_config WHERE plc_id = 'plc_32E20T_1';

INSERT INTO plc_config (plc_id, plc_name, raspi_id, ip_address, port, scan_interval_ms, enabled, config_version)
VALUES ('plc_32E20T_1', '32E20T_1', 'RASPI_32E20T_01', '192.168.0.10', 502, 100, TRUE, 1)
ON CONFLICT (plc_id) DO UPDATE SET
    plc_name = EXCLUDED.plc_name,
    raspi_id = EXCLUDED.raspi_id,
    ip_address = EXCLUDED.ip_address,
    port = EXCLUDED.port,
    scan_interval_ms = EXCLUDED.scan_interval_ms,
    enabled = EXCLUDED.enabled,
    config_version = plc_config.config_version + 1,
    updated_at = NOW();

INSERT INTO plc_field_config (plc_id, field_index, field_type, field_name, unit, description, is_production_field, is_status_field, agg_mode, data_type) VALUES
('plc_32E20T_1', 0, 'register', '产量',     '件',   '今日累计产量',   TRUE,  FALSE, 'last', 'float32_le'),
('plc_32E20T_1', 1, 'register', '节拍',     '件/分','当前生产节拍',   FALSE, FALSE, 'last','float32_le'),
('plc_32E20T_1', 2, 'register', '目标产量',  '件',   '班次目标产量',   FALSE, FALSE, 'last', 'float32_le'),
('plc_32E20T_1', 3, 'register', '设备温度',  '℃',   '设备当前温度',   FALSE, FALSE, 'last','float32_le'),
('plc_32E20T_1', 0, 'coil',    '运行',     NULL,   '产线运行状态',   FALSE, TRUE,  'last', NULL),
('plc_32E20T_1', 1, 'coil',    '报警',     NULL,   '设备报警状态',   FALSE, TRUE,  'last', NULL),
('plc_32E20T_1', 2, 'coil',    '急停',     NULL,   '急停按钮',       FALSE, TRUE,  'last', NULL)
ON CONFLICT (plc_id, field_type, field_index) DO UPDATE SET
    field_name = EXCLUDED.field_name,
    unit = EXCLUDED.unit,
    description = EXCLUDED.description,
    is_production_field = EXCLUDED.is_production_field,
    is_status_field = EXCLUDED.is_status_field,
    agg_mode = EXCLUDED.agg_mode,
    data_type = EXCLUDED.data_type,
    enabled = EXCLUDED.enabled,
    updated_at = NOW();

INSERT INTO alert_rules (rule_name, plc_id, register_index, condition, threshold, severity, enabled, message_template, cooldown_seconds) VALUES
('温度过高', 'plc_32E20T_1', 3, 'gt', 70, 'critical', TRUE, '温度过高: {value}℃ > {threshold}℃', 60),
('温度偏高', 'plc_32E20T_1', 3, 'gt', 55, 'warning',  TRUE, '温度偏高: {value}℃ > {threshold}℃', 60);

INSERT INTO system_config (config_key, config_value, description) VALUES
('sync_batch_size','100','批次数'), ('sync_interval_sec','5','同步间隔'),
('snapshot_interval_sec','5','快照间隔'), ('redis_cache_ttl','10','缓存TTL'),
('heartbeat_interval_sec','30','心跳'), ('config_poll_interval_sec','30','配置轮询')
ON CONFLICT (config_key) DO NOTHING;
"""


async def main():
    h = os.environ.get("PG_HOST", "127.0.0.1")
    p = int(os.environ.get("PG_PORT", "5432"))
    u = os.environ.get("PG_USER", "postgres")
    pw = os.environ.get("PG_PASSWORD", "postgres")
    db = os.environ.get("PG_DATABASE", "plc_data")

    print(f"Init DB: {h}:{p}/{db} as {u}")

    sysconn = await asyncpg.connect(host=h, port=p, user=u, password=pw, database="postgres")
    if not await sysconn.fetchval("SELECT 1 FROM pg_database WHERE datname=$1", db):
        # 安全引用数据库名（双引号转义为两个双引号）
        safe_db = db.replace('"', '""')
        await sysconn.execute(f'CREATE DATABASE "{safe_db}"')
        print(f"Created: {db}")
    await sysconn.close()

    conn = await asyncpg.connect(host=h, port=p, user=u, password=pw, database=db)
    await conn.execute(SQL)
    print("Schema OK")
    await conn.execute(SEED)
    print("Seed  OK")
    print(f"  plc_config:  {await conn.fetchval('SELECT COUNT(*) FROM plc_config')}")
    print(f"  field_config:{await conn.fetchval('SELECT COUNT(*) FROM plc_field_config')}")
    print(f"  alert_rules: {await conn.fetchval('SELECT COUNT(*) FROM alert_rules')}")
    await conn.close()
    print("Done.")


if __name__ == "__main__":
    asyncio.run(main())
