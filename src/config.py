"""Configuration schema validation.

Produces clear, actionable error messages when settings.yaml is malformed
or missing required keys — preventing cryptic KeyError tracebacks at startup.
"""

from __future__ import annotations

from typing import Any


# Schema: section -> { key: (expected_type, required, default_or_None) }
SCHEMA: dict[str, dict[str, tuple[type, bool, Any]]] = {
    "app": {
        "name": (str, True, None),
        "version": (str, True, None),
        "log_level": (str, False, "INFO"),
    },
    "raspi": {
        "id": (str, True, None),
    },
    "plc": {
        "host": (str, True, None),
        "port": (int, True, None),
        "scan_interval_ms": (int, False, 100),
    },
    "redis": {
        "host": (str, True, None),
        "port": (int, True, None),
        "db": (int, False, 0),
        "password": (str, False, ""),
        "maxmemory": (str, False, "768mb"),
        "maxmemory_policy": (str, False, "volatile-lru"),
        "sync_queue_maxlen": (int, False, 200000),
        "sync_queue_warn_ratio": (float, False, 0.8),
        "sync_queue_ttl": (int, False, 604800),
        "cache_ttl": (int, False, 10),
        "health_check_interval": (int, False, 30),
        "retry_on_timeout": (bool, False, True),
    },
    "postgres": {
        "host": (str, True, None),
        "port": (int, True, None),
        "database": (str, True, None),
        "user": (str, True, None),
        "password": (str, True, None),
        "pool_min_size": (int, False, 2),
        "pool_max_size": (int, False, 5),
        "max_inactive_connection_lifetime": (int, False, 300),
        "keepalive_idle": (int, False, 60),
        "keepalive_interval": (int, False, 10),
        "keepalive_count": (int, False, 5),
    },
    "sync": {
        "batch_size": (int, False, 100),
        "interval_sec": (int, False, 5),
        "snapshot_interval_sec": (int, False, 60),
    },
    "config_poll": {
        "interval_sec": (int, False, 30),
    },
    "heartbeat": {
        "interval_sec": (int, False, 30),
    },
    "monitor": {
        "prometheus_port": (int, False, 9101),
        "health_port": (int, False, 8080),
    },
    "rule_engine": {
        "default_cooldown_sec": (int, False, 60),
    },
    "ota": {
        "check_interval_sec": (int, False, 300),
        "verify_ssl": (bool, False, True),
    },
    "paths": {
        "log_dir": (str, False, "logs"),
        "app_dir": (str, False, "."),
        "log_max_bytes": (int, False, 10_485_760),
        "log_backup_count": (int, False, 5),
    },
}


class ConfigError(Exception):
    """Configuration validation error with human-readable message."""


def validate(cfg: dict) -> dict:
    """Validate configuration dict against schema.

    Returns the validated config (with defaults filled in).
    Raises ConfigError with a clear message on failure.
    """
    errors: list[str] = []

    for section, keys in SCHEMA.items():
        if section not in cfg:
            errors.append(f"missing section [{section}]")
            continue

        section_cfg = cfg[section]
        if not isinstance(section_cfg, dict):
            errors.append(f"[{section}] must be a mapping, got {type(section_cfg).__name__}")
            continue

        for key, (expected_type, required, default) in keys.items():
            if key not in section_cfg:
                if required:
                    errors.append(f"[{section}] {key}: required, not found")
                elif default is not None:
                    section_cfg[key] = default
                continue

            value = section_cfg[key]

            # Allow env placeholder strings for string fields that haven't been resolved
            if isinstance(value, str) and value.startswith("${"):
                errors.append(
                    f"[{section}] {key}: unresolved env placeholder '{value}' — "
                    f"set the corresponding environment variable"
                )
                continue

            if not isinstance(value, expected_type):
                errors.append(
                    f"[{section}] {key}: expected {expected_type.__name__}, "
                    f"got {type(value).__name__} ({value!r})"
                )

    if errors:
        raise ConfigError(
            "configuration errors found:\n  " + "\n  ".join(errors)
        )

    return cfg
