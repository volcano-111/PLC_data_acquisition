# 产线部署操作指南

## 一、硬件准备

### 1.1 树莓派连线

```
基恩士 PLC (以太网口) ── 网线 ── 树莓派 (以太网口)
                                       │
                                  WiFi ── 互联网 ── 阿里云 PostgreSQL
```

树莓派通过 **以太网口直连 PLC**（无需交换机），通过 **WiFi** 连接互联网访问阿里云。

### 1.2 物料清单

| 物料 | 数量 | 说明 |
|------|------|------|
| 树莓派 4B 4GB | 1 台/产线 | 预烧 Raspbian |
| 网线 | 1 根/产线 | 直连 PLC 以太网口 |
| 电源适配器 | 1 个/产线 | 5V 3A USB-C |
| SSD 优盘 (可选) | 1 个/产线 | 防 SD 卡损坏 |
| PLC Modbus 参数 | — | IP / 端口 / 寄存器地址 / 线圈地址 |

### 1.3 确认 PLC 通信参数

在基恩士 KV STUDIO 软件中确认以下信息：

| 参数 | 示例值 | 说明 |
|------|--------|------|
| PLC IP 地址 | 192.168.0.108 | PLC 以太网模块 IP |
| Modbus 端口 | 502 | Modbus TCP 默认端口 |
| 寄存器起始地址 | DM0 | 保持寄存器起始地址 |
| 线圈起始地址 | R0 | 线圈起始地址 |

在树莓派上验证连通性：
```bash
ping -c 3 192.168.0.108
```

---

## 二、软件部署

### 2.1 系统依赖

```bash
sudo apt update && sudo apt install -y redis-server python3-pip python3-venv git

# 启动 Redis 并设为开机自启
sudo systemctl enable redis-server
sudo systemctl start redis-server
redis-cli ping    # 应返回 PONG
```

### 2.2 部署代码

```bash
# 方式一：git clone
cd /opt
sudo git clone <your-repo-url> plc-collector
sudo chown -R pi:pi /opt/plc-collector

# 方式二：scp 上传
# scp -r plc-collector pi@<树莓派IP>:/opt/

# 安装依赖
cd /opt/plc-collector
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt

# 创建运行时目录
mkdir -p /opt/plc-collector/{data,logs}
```

### 2.3 Redis 配置

项目自带的 `config/redis.conf` 已配置：
- 绑定 127.0.0.1:6379
- maxmemory 768MB
- 淘汰策略 volatile-lru
- RDB 持久化（每 15 分钟 + 1 个 key 变化）

如需使用 SSD 优盘存储 Redis 数据：
```bash
# 修改 config/redis.conf 中的 dir 配置项
# dir /mnt/ssd/redis-data
```

### 2.4 配置环境变量

**方式一：systemd Environment 指令（推荐）**

见 [5.1 systemd 自启动](#51-systemd-自启动)，环境变量直接写在 service 文件里。

**方式二：shell 环境变量（手动启动时）**

```bash
export RASPI_ID="PROD_LINE_01"     # 每台树莓派唯一
export PG_HOST="120.55.93.186"     # 阿里云 PostgreSQL 外网地址
export PG_USER="plc_user"
export PG_PASSWORD="your_password"
```

---

## 三、数据库初始化

### 3.1 创建数据库和表

在能访问 PostgreSQL 的机器上执行：

```bash
cd /opt/plc-collector
source .venv/bin/activate
export PG_HOST=120.55.93.186
export PG_USER=postgres
export PG_PASSWORD=your_password
export PG_DATABASE=plc_data

python tests/init_db.py
```

输出应显示：
```
Schema OK
Seed  OK
  plc_config:  1
  field_config:7
  alert_rules: 2
Done.
```

### 3.2 配置 PLC 寄存器/线圈

```sql
-- 1. 写入 PLC 基本信息
INSERT INTO plc_config (plc_id, plc_name, raspi_id, ip_address, port, scan_interval_ms, config_version)
VALUES ('plc_prod_01', '32E20T_1号产线', 'PROD_LINE_01', '192.168.0.108', 502, 100, 1)
ON CONFLICT (plc_id) DO UPDATE SET
    ip_address = EXCLUDED.ip_address,
    config_version = plc_config.config_version + 1;

-- 2. 写入寄存器定义
INSERT INTO plc_field_config (plc_id, field_index, field_type, field_name, unit, is_production_field, is_status_field, agg_mode, data_type) VALUES
('plc_prod_01', 0, 'register', '产量',     '件',    TRUE,  FALSE, 'last',  'uint32_le'),
('plc_prod_01', 2, 'register', '节拍',     '件', FALSE, FALSE, 'last',  'uint32_le'),
('plc_prod_01', 4, 'register', '目标产量',  '件',    FALSE, FALSE, 'last',  'uint32_le'),
('plc_prod_01', 6, 'register', '设备温度',  '件',    FALSE, FALSE, 'last', 'uint32_le')
ON CONFLICT (plc_id, field_type, field_index) DO UPDATE SET
    field_name = EXCLUDED.field_name,
    agg_mode   = EXCLUDED.agg_mode,
    data_type  = EXCLUDED.data_type;

-- 3. 写入线圈定义
INSERT INTO plc_field_config (plc_id, field_index, field_type, field_name, unit, is_production_field, is_status_field, agg_mode, data_type) VALUES
('plc_prod_01', 0, 'coil', '运行', '', FALSE, TRUE, 'last', 'uint16'),
('plc_prod_01', 1, 'coil', '报警', '', FALSE, TRUE, 'last', 'uint16'),
('plc_prod_01', 2, 'coil', '急停', '', FALSE, TRUE, 'last', 'uint16')
ON CONFLICT (plc_id, field_type, field_index) DO UPDATE SET
    field_name = EXCLUDED.field_name;

-- 4. 写入告警规则
INSERT INTO alert_rules (rule_name, plc_id, register_index, condition, threshold, severity, enabled, message_template, cooldown_seconds) VALUES
('温度过高', 'plc_prod_01', 3, 'gt', 70, 'critical', TRUE, '设备温度过高: {value}℃ > {threshold}℃', 60),
('温度偏高', 'plc_prod_01', 3, 'gt', 55, 'warning',  TRUE, '设备温度偏高: {value}℃ > {threshold}℃', 60);
```

### 3.3 字段说明

| 字段 | 含义 | 可选值 |
|------|------|--------|
| `field_index` | 寄存器/线圈地址 (0-based) | 对应 PLC DM0=0, DM1=1... |
| `field_type` | 类型 | `register` (保持寄存器) / `coil` (线圈) |
| `agg_mode` | 聚合模式 | `last` (最新值) / `stats` (avg/max/min) / `none` (不写入) |
| `data_type` | 数据类型 | `uint16` / `int16` / `uint32_le` / `int32_le` / `float32_le` |
| `is_production_field` | 是否产能字段 | 会在日报视图中聚合 |
| `is_status_field` | 是否状态字段 | 变化时记录到 status_events 表 |

### 3.4 验证配置

配置写入后，若采集器已运行，30 秒内自动热加载。日志确认：
```
config version changed: 0 -> 1, reloading
config reloaded: plc=plc_prod_01 registers=4 coils=3 version=1
collector reconfigured: registers=4 coils=3
```

---

## 四、启动与验证

### 4.1 手动启动测试

```bash
cd /opt/plc-collector && source .venv/bin/activate
./start.sh start
```

### 4.2 关键日志行

```
✔ redis connected                                    # Redis 已连接
✔ postgres pool created                              # PG 连接池就绪
✔ config version changed: 0 -> 1, reloading           # 配置加载成功
✔ modbus client connected to 192.168.0.108:502       # PLC 已连接
✔ collector started, all services running             # 全部服务运行中
✔ synced 5 records (qlen=0)                          # 数据正常同步 (每 5 秒)
```

### 4.3 健康检查端点

```bash
# JSON 格式
curl http://localhost:8080/health
# {"status":"ok","version":"1.0.0","checks":{"redis":true,"postgres":true,"collecting":true}}

# 浏览器查看
curl -H "Accept: text/html" http://localhost:8080/health

# Prometheus 指标
curl http://localhost:9101/metrics
```

### 4.4 Prometheus 接入

在 Prometheus 配置中添加树莓派目标：
```yaml
scrape_configs:
  - job_name: 'plc-collector'
    static_configs:
      - targets:
          - '192.168.1.101:9101'  # 树莓派 WiFi IP
          - '192.168.1.102:9101'
          # ... 每台树莓派一个 target
```

关键告警规则示例：
```yaml
groups:
  - name: plc_collector
    rules:
      - alert: QueueFull
        expr: sync_queue_full{raspi_id!=""} == 1
        for: 5m
        annotations:
          summary: "{{ $labels.raspi_id }} 同步队列已满"

      - alert: CollectorOffline
        expr: time() - (last_heartbeat_timestamp{job="plc-collector"}) > 120
        annotations:
          summary: "{{ $labels.raspi_id }} 心跳超时"

      - alert: HighTemperature
        expr: raspi_temperature{raspi_id!=""} > 80
        annotations:
          summary: "{{ $labels.raspi_id }} CPU 温度 > 80°C"
```

### 4.5 验证云端数据

```bash
# 方式一：psql 查询
PGPASSWORD=your_password psql -h 120.55.93.186 -U plc_user -d plc_data \
  -c "SELECT plc_id, COUNT(*) as cnt, MAX(collected_at) as last_ts
      FROM production_snapshot GROUP BY plc_id;"

# 方式二：验证脚本
python tests/verify_db.py
```

---

## 五、生产环境加固

### 5.1 systemd 自启动

项目自带 `plc-collector.service` 文件，按需修改环境变量后安装：

```bash
# 查看并编辑 service 文件
cat /opt/plc-collector/plc-collector.service

# 复制到 systemd 目录
sudo cp /opt/plc-collector/plc-collector.service /etc/systemd/system/

# 如果环境变量（RASPI_ID 等）未写在 service 文件中，
# 创建 override 文件：
sudo systemctl edit plc-collector
# 添加:
# [Service]
# Environment="RASPI_ID=PROD_LINE_01"
# Environment="PG_HOST=120.55.93.186"
# Environment="PG_USER=plc_user"
# Environment="PG_PASSWORD=your_password"

sudo systemctl daemon-reload
sudo systemctl enable plc-collector
sudo systemctl start plc-collector
sudo systemctl status plc-collector
```

### 5.2 日志轮转

```bash
sudo tee /etc/logrotate.d/plc-collector << 'EOF'
/opt/plc-collector/logs/*.log {
    daily
    rotate 7
    compress
    delaycompress
    missingok
    notifempty
    copytruncate
}
EOF
```

### 5.3 云端数据清理

数据保留 90 天，由云端定时任务统一清理（**不在树莓派上执行**）。

**方案一：pg_cron（推荐）**

```bash
# 在 PostgreSQL 中执行一次
psql -h <PG_HOST> -U <PG_USER> -d plc_data -f scripts/cloud_cleanup.sql
```

**方案二：系统 crontab**

在任意可访问 PG 的服务器上：

```bash
# 复制清理脚本
scp scripts/cloud_cleanup.py user@cloud-server:/opt/plc-cleanup/

# 添加 cron（每天凌晨 3:00）
crontab -e
# 添加:
# 0 3 * * * PG_HOST=xxx PG_USER=xxx PG_PASSWORD=xxx python3 /opt/plc-cleanup/cloud_cleanup.py --retention-days 90 >> /var/log/plc-cleanup.log 2>&1
```

### 5.4 SSD 优盘（防 SD 卡损坏）

```bash
# 格式化 USB SSD
sudo mkfs.ext4 /dev/sda1

# 自动挂载
sudo mkdir -p /mnt/ssd
echo '/dev/sda1 /mnt/ssd ext4 defaults,noatime 0 0' | sudo tee -a /etc/fstab
sudo mount /mnt/ssd

# 将 Redis 数据目录指向 SSD
# 修改 /opt/plc-collector/config/redis.conf:
#   dir /mnt/ssd/redis-data
sudo systemctl restart redis-server
```

---

## 六、多台产线批量部署

50 台产线的差异仅在于：

| 差异项 | 做法 |
|--------|------|
| `RASPI_ID` | 每台唯一，如 `PROD_LINE_01` ~ `PROD_LINE_50` |
| `plc_config.ip_address` | 每台 PLC 的 IP（在云端 PG 中配置） |
| `plc_field_config` | 每台 PLC 的寄存器定义可能不同，按实际配置 |
| 代码 | 完全相同，无需修改 |

### Ansible 批量管理

```bash
# 批量推送代码
ansible raspberry_pis -m synchronize \
  -a "src=./plc-collector/ dest=/opt/plc-collector/ rsync_opts=--exclude=.venv"

# 批量更新依赖
ansible raspberry_pis -m pip \
  -a "requirements=/opt/plc-collector/requirements.txt virtualenv=/opt/plc-collector/.venv"

# 批量重启
ansible raspberry_pis -m systemd -a "name=plc-collector state=restarted"

# 批量检查状态
ansible raspberry_pis -m systemd -a "name=plc-collector state=started"
ansible raspberry_pis -a "curl -s http://localhost:8080/health"
```

---

## 七、日常运维

### 7.1 常用命令

```bash
# 服务管理
sudo systemctl status plc-collector
sudo systemctl restart plc-collector
sudo systemctl stop plc-collector

# 实时日志
tail -f /opt/plc-collector/logs/app.log

# Redis 队列状态
redis-cli LLEN sync:queue           # 队列长度
redis-cli GET sync:status           # 同步状态 (ok/offline)
redis-cli HGETALL plc:plc_prod_01:registers  # 当前寄存器值
redis-cli HGETALL plc:plc_prod_01:coils      # 当前线圈状态

# 检查云端数据量
PGPASSWORD=xxx psql -h <PG_HOST> -U plc_user -d plc_data \
  -c "SELECT plc_id, COUNT(*) FROM production_snapshot
      WHERE collected_at > NOW() - INTERVAL '1 hour' GROUP BY plc_id;"

# 检查心跳
PGPASSWORD=xxx psql -h <PG_HOST> -U plc_user -d plc_data \
  -c "SELECT raspi_id, online_status, last_heartbeat
      FROM cluster_status ORDER BY last_heartbeat DESC;"
```

### 7.2 Prometheus / Grafana 监控面板

推荐 Grafana 面板指标：
- **采集频率**: `rate(collect_interval_ms_count[1m])`
- **Modbus 错误率**: `rate(modbus_read_errors[5m])`
- **队列深度**: `sync_queue_length`
- **队列满告警**: `sync_queue_full`
- **CPU 温度**: `raspi_temperature`
- **内存使用**: `raspi_memory_usage`
- **磁盘使用**: `raspi_disk_usage`

---

## 八、故障排查

### 8.1 启动阶段

| 症状 | 日志关键词 | 排查步骤 |
|------|-----------|---------|
| 启动失败 | `ConfigError` | 检查 config/settings.yaml 格式，确认所有 `${ENV}` 变量已设置 |
| 启动失败 | `FATAL: configuration file not found` | 检查 CONFIG_PATH 环境变量或确认 config/settings.yaml 存在 |
| 启动失败 | `Connection refused` (Redis) | `sudo systemctl start redis-server` |
| 配置加载失败 | `no config found for raspi_id` | 检查 `plc_config` 表 `raspi_id` 是否匹配环境变量 `RASPI_ID` |

### 8.2 采集阶段

| 症状 | 日志关键词 | 排查步骤 |
|------|-----------|---------|
| 连不上 PLC | `modbus connect attempt 1/3 failed` | `ping PLC_IP`，检查网线，确认 PLC 开启 Modbus TCP |
| 读寄存器失败 | `modbus read registers error` | 检查 `plc_field_config` 的 `field_index` 是否在 PLC 实际地址范围内 |
| 读线圈失败 | `modbus read coils error` | 同上，检查线圈地址 |
| 采集超时 | `modbus read timeout` | 检查 PLC 负载和网络延迟，考虑增大 `scan_interval_ms` |
| 采集降频 | `backpressure: sync queue full` | 检查 WiFi 和 PG 连接，队列正在排干 |

### 8.3 同步阶段

| 症状 | 日志关键词 | 排查步骤 |
|------|-----------|---------|
| PG 连接失败 | `sync failed (offline)` | 检查 `PG_HOST`/`PG_USER`/`PG_PASSWORD`，确认防火墙白名单 |
| 队列积压 | `sync queue backlog` | WiFi 或 PG 性能问题，检查网络延迟和 PG 连接数 |
| 无效数据丢弃 | `dropped N invalid json` | 检查 `sync_records` 表，调查数据损坏根因 |
| 重复数据 | `items will be re-synced` | Redis ltrim 失败，检查 Redis 内存和持久化 |

### 8.4 OTA 更新

| 症状 | 日志关键词 | 排查步骤 |
|------|-----------|---------|
| OTA 检查失败 | `ota check failed` | 检查 `ota_releases` 表是否存在，网络是否可达 |
| 下载失败 | `download failed: HTTP` | 检查 `download_url` 可访问性，确认 SSL 证书 |
| 校验失败 | `hash mismatch` | 重新上传正确的 tar.gz 包，确认 `file_hash` 为 SHA256 |
| 安装失败 | `ota extract failed` | 检查 tar.gz 包结构，确认 `--strip-components=1` 后目录正确 |
| 重启失败 | `start.sh restart` 报错 | 手动执行 `/opt/plc-collector/start.sh restart` 排查 |

---

## 九、备份与恢复

### 9.1 需备份的内容

| 内容 | 位置 | 备份方式 |
|------|------|---------|
| Redis 数据 | `/opt/plc-collector/data/dump.rdb` | Redis 自动 RDB，定期 `cp` 到远程 |
| 应用日志 | `/opt/plc-collector/logs/` | logrotate 自动轮转，保留 7 天 |
| 配置文件 | `/opt/plc-collector/config/` | Git 版本控制 |
| 云端数据库 | PostgreSQL | 阿里云 RDS 自动备份 |

### 9.2 树莓派整机恢复

```bash
# 在新树莓派上
cd /opt
git clone <your-repo-url> plc-collector
cd plc-collector
python3 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
mkdir -p data logs

# 设置 RASPI_ID（必须和之前不同，或确保云端配置匹配）
export RASPI_ID="PROD_LINE_01"

# 如果有 Redis 备份
cp /path/to/backup/dump.rdb /opt/plc-collector/data/

# 启动
sudo cp plc-collector.service /etc/systemd/system/
sudo systemctl daemon-reload
sudo systemctl enable --now plc-collector
```

---

## 十、安全检查清单

- [ ] PostgreSQL 密码使用强密码，定期轮换
- [ ] Redis 仅绑定 127.0.0.1，不暴露外网
- [ ] Prometheus 端口 :9101 仅内网可达（或通过防火墙限制）
- [ ] OTA 下载开启 SSL 校验 (`verify_ssl: true`)
- [ ] OTA 包 SHA256 校验必须通过才安装
- [ ] systemd 服务使用非 root 用户运行 (`User=pi`)
- [ ] systemd 安全加固项已启用 (`NoNewPrivileges`, `ProtectSystem`, `PrivateTmp`)
- [ ] 敏感环境变量 (`PG_PASSWORD`) 不在代码仓库中
