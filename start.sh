#!/bin/bash
set -e

APP_DIR="$(cd "$(dirname "$0")" && pwd)"
cd "$APP_DIR"

export PYTHONPATH="$APP_DIR/src:$PYTHONPATH"

REDIS_CONF="$APP_DIR/config/redis.conf"

start_redis() {
    if pgrep -f "redis-server.*$REDIS_CONF" > /dev/null; then
        echo "Redis already running"
        return 0
    fi
    echo "Starting Redis..."
    mkdir -p "$APP_DIR/data" "$APP_DIR/logs"

    REDIS_ARGS=("$REDIS_CONF" --dir "$APP_DIR/data" --logfile "$APP_DIR/logs/redis.log")
    if [ -n "${REDIS_PASSWORD:-}" ]; then
        REDIS_ARGS+=(--requirepass "$REDIS_PASSWORD")
    fi
    redis-server "${REDIS_ARGS[@]}"
    sleep 1
    echo "Redis started"
}

check_env() {
    if [ -z "$RASPI_ID" ]; then
        echo "ERROR: RASPI_ID environment variable not set"
        exit 1
    fi
    if [ -z "$PG_HOST" ]; then
        echo "ERROR: PG_HOST environment variable not set"
        exit 1
    fi
    if [ -z "$PG_USER" ]; then
        echo "ERROR: PG_USER environment variable not set"
        exit 1
    fi
    if [ -z "$PG_PASSWORD" ]; then
        echo "ERROR: PG_PASSWORD environment variable not set"
        exit 1
    fi
    if [ -z "${REDIS_PASSWORD:-}" ]; then
        echo "WARNING: REDIS_PASSWORD not set — Redis will run without password"
    fi
    echo "Environment OK: RASPI_ID=$RASPI_ID PG_HOST=$PG_HOST"
}

start_app() {
    check_env
    mkdir -p "$APP_DIR/logs"
    export CONFIG_PATH="$APP_DIR/config/settings.yaml"
    echo "Starting PLC Collector..."
    python3 "$APP_DIR/src/main.py" &
    PID=$!
    echo $PID > "$APP_DIR/app.pid"
    echo "PLC Collector started (PID=$PID)"
}

stop_app() {
    if [ -f "$APP_DIR/app.pid" ]; then
        PID=$(cat "$APP_DIR/app.pid")
        if kill -0 "$PID" 2>/dev/null; then
            echo "Stopping PLC Collector (PID=$PID)..."
            kill "$PID" 2>/dev/null || true
            # 等待最多 5 秒
            for i in $(seq 1 5); do
                kill -0 "$PID" 2>/dev/null || break
                sleep 1
            done
            # 仍未退出则强杀
            if kill -0 "$PID" 2>/dev/null; then
                echo "Force killing PID=$PID"
                kill -9 "$PID" 2>/dev/null || true
            fi
        fi
        rm -f "$APP_DIR/app.pid"
        echo "PLC Collector stopped"
    else
        echo "No PID file found, collector not running"
    fi
}

status_app() {
    if [ -f "$APP_DIR/app.pid" ]; then
        PID=$(cat "$APP_DIR/app.pid")
        if kill -0 "$PID" 2>/dev/null; then
            echo "PLC Collector running (PID=$PID)"
            return 0
        fi
    fi
    echo "PLC Collector not running"
    return 1
}

case "${1:-start}" in
    start)
        start_redis
        start_app
        echo "Done. Check logs: $APP_DIR/logs/app.log"
        ;;
    stop)
        stop_app
        ;;
    restart)
        stop_app
        start_redis
        start_app
        echo "Done. Check logs: $APP_DIR/logs/app.log"
        ;;
    status)
        status_app
        ;;
    *)
        echo "Usage: $0 {start|stop|restart|status}"
        exit 1
        ;;
esac
