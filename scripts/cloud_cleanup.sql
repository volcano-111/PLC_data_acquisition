-- =============================================================================
-- PLC Collector — 云端数据清理 (pg_cron 方案)
-- =============================================================================
-- 前置条件: CREATE EXTENSION pg_cron;
--
-- pg_cron 是 PostgreSQL 内置的定时任务扩展（阿里云 RDS / 自建 PG 均可使用）。
-- 每天凌晨 3:00 (UTC) 自动清理 90 天前的历史数据。
-- 如果 RDS 不支持 pg_cron，请改用 scripts/cloud_cleanup.py + 系统 crontab。
-- =============================================================================

-- 清理生产快照
SELECT cron.schedule(
    'cleanup-production-snapshot',
    '0 3 * * *',
    'DELETE FROM production_snapshot WHERE collected_at < NOW() - INTERVAL ''90 days'''
);

-- 清理状态事件
SELECT cron.schedule(
    'cleanup-status-events',
    '5 3 * * *',
    'DELETE FROM status_events WHERE triggered_at < NOW() - INTERVAL ''90 days'''
);

-- 清理告警记录
SELECT cron.schedule(
    'cleanup-alert-records',
    '10 3 * * *',
    'DELETE FROM alert_records WHERE triggered_at < NOW() - INTERVAL ''90 days'''
);


-- 查看已注册的定时任务
-- SELECT * FROM cron.job;

-- 取消定时任务
-- SELECT cron.unschedule('cleanup-production-snapshot');
