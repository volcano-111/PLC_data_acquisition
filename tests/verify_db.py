#!/usr/bin/env python3
"""验证云端数据写入。

用法: python tests/verify_db.py
"""

import asyncio, json, os
import asyncpg


async def main():
    h = os.environ.get("PG_HOST", "127.0.0.1")
    p = int(os.environ.get("PG_PORT", "5432"))
    u = os.environ.get("PG_USER", "postgres")
    pw = os.environ.get("PG_PASSWORD", "postgres")
    db = os.environ.get("PG_DATABASE", "plc_data")
    conn = await asyncpg.connect(host=h, port=p, user=u, password=pw, database=db)

    print("=" * 60)

    n = await conn.fetchval("SELECT COUNT(*) FROM production_snapshot")
    print(f"production_snapshot: {n} rows")
    rows = await conn.fetch(
        "SELECT plc_id, register_values, collected_at FROM production_snapshot ORDER BY collected_at DESC LIMIT 3"
    )
    for r in rows:
        rv = r["register_values"]
        if isinstance(rv, str):
            rv = json.loads(rv)
        print(f"  {r['collected_at']} | {r['plc_id']} | {rv}")

    n = await conn.fetchval("SELECT COUNT(*) FROM status_events")
    print(f"status_events: {n} rows")
    rows = await conn.fetch(
        "SELECT coil_name, old_status, new_status, triggered_at FROM status_events ORDER BY triggered_at DESC LIMIT 3"
    )
    for r in rows:
        print(f"  {r['triggered_at']} | {r['coil_name']}: {r['old_status']} -> {r['new_status']}")

    n = await conn.fetchval("SELECT COUNT(*) FROM alert_records")
    print(f"alert_records: {n} rows")
    rows = await conn.fetch(
        "SELECT severity, message, triggered_at FROM alert_records ORDER BY triggered_at DESC LIMIT 3"
    )
    for r in rows:
        print(f"  {r['triggered_at']} | [{r['severity']}] {r['message']}")

    n = await conn.fetchval("SELECT COUNT(*) FROM cluster_status")
    print(f"cluster_status: {n} rows")
    rows = await conn.fetch(
        "SELECT raspi_id, online_status, sync_queue_length, last_heartbeat FROM cluster_status ORDER BY last_heartbeat DESC LIMIT 3"
    )
    for r in rows:
        s = "ON" if r["online_status"] else "OFF"
        print(f"  {r['raspi_id']} {s} q_len={r['sync_queue_length']} {r['last_heartbeat']}")

    await conn.close()
    print("=" * 60)


if __name__ == "__main__":
    asyncio.run(main())
