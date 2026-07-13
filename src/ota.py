import asyncio
import hashlib
import logging
import os
import subprocess
import tempfile
from typing import Optional

import aiohttp
import asyncpg

logger = logging.getLogger(__name__)


class OTAService:
    """OTA 远程更新服务：定期检查云端 ota_releases 表，下载并安装更新。"""

    def __init__(
        self,
        pg_pool: asyncpg.Pool,
        raspi_id: str,
        app_dir: str = ".",
        check_interval: int = 300,
        verify_ssl: bool = True,
    ):
        self.pg = pg_pool
        self.raspi_id = raspi_id
        self.app_dir = os.path.abspath(app_dir)
        if self.app_dir == "/":
            raise ValueError("app_dir must not be filesystem root")
        self.check_interval = check_interval
        self.verify_ssl = verify_ssl
        self._current_version: str = ""
        self._running = False

    def set_current_version(self, version: str):
        self._current_version = version

    async def check_loop(self):
        self._running = True
        while self._running:
            await asyncio.sleep(self.check_interval)
            try:
                await self._check_update()
            except Exception as e:
                logger.warning("ota check failed: %s", e)

    async def _check_update(self):
        async with self.pg.acquire() as conn:
            row = await conn.fetchrow(
                """SELECT id, version, download_url, file_hash, file_size, is_mandatory
                   FROM ota_releases
                   WHERE is_stable = TRUE
                     AND ($1 = ANY(target_raspis) OR array_length(target_raspis, 1) IS NULL)
                   ORDER BY created_at DESC
                   LIMIT 1""",
                self.raspi_id,
            )

        if row is None:
            return

        remote_version = row["version"]
        if remote_version <= self._current_version:
            return

        logger.info(
            "new ota release found: %s -> %s (mandatory=%s)",
            self._current_version, remote_version, row["is_mandatory"],
        )

        try:
            await self._download_and_install(
                row["download_url"],
                row["file_hash"],
                row["version"],
            )
        except Exception:
            logger.exception("ota install failed")

    async def _download_and_install(
        self, url: str, expected_hash: str, version: str,
    ):
        """下载更新包，校验 hash，解压替换目标目录。失败时自动回滚。"""
        with tempfile.NamedTemporaryFile(suffix=".tar.gz", delete=False) as tmp:
            tmp_path = tmp.name

        backup_dir = None
        try:
            connector = aiohttp.TCPConnector(ssl=self.verify_ssl if self.verify_ssl else False)
            timeout = aiohttp.ClientTimeout(total=120, connect=30)
            async with aiohttp.ClientSession(connector=connector, timeout=timeout) as session:
                async with session.get(url) as resp:
                    if resp.status != 200:
                        raise RuntimeError(f"download failed: HTTP {resp.status}")
                    content = await resp.read()

            if not expected_hash:
                raise ValueError("ota release missing file_hash — refusing to install")

            actual_hash = hashlib.sha256(content).hexdigest()
            if actual_hash != expected_hash:
                raise ValueError(
                    f"hash mismatch: expected={expected_hash[:16]}... got={actual_hash[:16]}..."
                )

            with open(tmp_path, "wb") as f:
                f.write(content)

            backup_dir = f"{self.app_dir}.bak.{self._current_version}"
            subprocess.run(["mv", self.app_dir, backup_dir], check=True)

            try:
                subprocess.run(["mkdir", "-p", self.app_dir], check=True)
                subprocess.run(
                    ["tar", "-xzf", tmp_path, "-C", self.app_dir, "--strip-components=1"],
                    check=True,
                )
            except subprocess.CalledProcessError:
                # 安装失败，回滚到备份
                logger.error("ota extract failed, rolling back to backup")
                if os.path.exists(self.app_dir):
                    subprocess.run(["rm", "-rf", self.app_dir], check=True)
                subprocess.run(["mv", backup_dir, self.app_dir], check=True)
                raise

            self._current_version = version
            logger.info("ota installed version=%s, restarting...", version)

            subprocess.run(
                ["/bin/bash", f"{self.app_dir}/start.sh", "restart"],
                check=True,
            )
        finally:
            if os.path.exists(tmp_path):
                os.unlink(tmp_path)

    async def stop(self):
        self._running = False
