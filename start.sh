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
    mkdir -p "$APP_DIR/data"
    redis-server "$REDIS_CONF"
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
    echo "Environment OK: RASPI_ID=$RASPI_ID PG_HOST=$PG_HOST"
}

start_app() {
    check_env
    mkdir -p "$APP_DIR/logs"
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
            kill "$PID"
            sleep 3
            if kill -0 "$PID" 2>/dev/null; then
                echo "Force killing..."
                kill -9 "$PID"
            fi
        fi
        rm -f "$APP_DIR/app.pid"
        echo "PLC Collector stopped"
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
