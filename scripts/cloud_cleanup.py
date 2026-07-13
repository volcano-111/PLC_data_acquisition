#!/usr/bin/env python3
"""云端数据清理脚本 —— 通过 cron 在服务端定期执行，统一清理所有树莓派的过期数据。

用法:
  python scripts/cloud_cleanup.py [--retention-days 90]

环境变量:
  PG_HOST      — PostgreSQL 主机 (必需)
  PG_PORT      — PostgreSQL 端口 (默认 5432)
  PG_USER      — 用户名 (必需)
  PG_PASSWORD  — 密码 (必需)
  PG_DATABASE  — 数据库名 (默认 plc_data)

cron 示例 (每天凌晨 3:00):
  0 3 * * * PG_HOST=xxx PG_USER=xxx PG_PASSWORD=xxx python /opt/plc-cleanup/cloud_cleanup.py >> /var/log/plc-cleanup.log 2>&1
"""

from __future__ import annotations

import argparse
import asyncio
import logging
import os
import sys

import asyncpg

logger = logging.getLogger("cloud-cleanup")

TABLES = [
    ("production_snapshot", "collected_at"),
    ("status_events", "triggered_at"),
    ("alert_records", "triggered_at"),
]


async def cleanup(pg_pool: asyncpg.Pool, retention_days: int):
    deleted = {}
    async with pg_pool.acquire() as conn:
        for table, column in TABLES:
            result = await conn.execute(
                f"DELETE FROM {table} WHERE {column} < NOW() - $1::interval",
                f"{retention_days} days",
            )
            # asyncpg execute 返回 "DELETE N" 字符串
            count = int(result.split()[-1]) if result else 0
            deleted[table] = count
            if count > 0:
                logger.info("cleaned %s: %d rows", table, count)
    return deleted


async def main():
    parser = argparse.ArgumentParser(description="PLC Collector 云端数据清理")
    parser.add_argument(
        "--retention-days", type=int, default=90, help="数据保留天数 (默认 90)"
    )
    args = parser.parse_args()

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    )

    pg_host = os.environ.get("PG_HOST")
    pg_user = os.environ.get("PG_USER")
    pg_password = os.environ.get("PG_PASSWORD")
    if not all([pg_host, pg_user, pg_password]):
        logger.fatal("PG_HOST, PG_USER, PG_PASSWORD 必须设置")
        sys.exit(1)

    pg_port = int(os.environ.get("PG_PORT", "5432"))
    pg_database = os.environ.get("PG_DATABASE", "plc_data")

    logger.info(
        "connecting to %s:%d/%s (retention=%d days)",
        pg_host, pg_port, pg_database, args.retention_days,
    )

    pool = await asyncpg.create_pool(
        host=pg_host,
        port=pg_port,
        user=pg_user,
        password=pg_password,
        database=pg_database,
        min_size=1,
        max_size=2,
    )

    try:
        deleted = await cleanup(pool, args.retention_days)
        total = sum(deleted.values())
        logger.info(
            "cleanup complete: total=%d rows (%s)",
            total,
            ", ".join(f"{t}={n}" for t, n in deleted.items()),
        )
    finally:
        await pool.close()


if __name__ == "__main__":
    asyncio.run(main())
