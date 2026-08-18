#!/usr/bin/env bash
# ============================================================
#  wsl-win-sync v2 - WSL 端去中心化启动脚本
#  用法: ./start-wsl.sh <同步目录> [基准端口]
#  示例: ./start-wsl.sh /home/user/project          # 端口从9000自动协商
#        ./start-wsl.sh /home/user/project 9000
#  可选: 第三个参数为 bootstrap 节点 (ip:port)，用于加入已有网络
# ============================================================

set -euo pipefail

ROOT="${1:-}"
BASE_PORT="${2:-9000}"
BOOTSTRAP="${3:-}"

if [[ -z "$ROOT" ]]; then
    echo "用法: $0 <同步目录> [基准端口] [bootstrap ip:port]"
    echo "示例: $0 /home/user/project 9000"
    exit 1
fi

echo "启动 wsl-win-sync v2 (去中心化)"
echo "  目录    : $ROOT"
echo "  基准端口: $BASE_PORT"
if [[ -n "$BOOTSTRAP" ]]; then
    echo "  Bootstrap: $BOOTSTRAP"
    exec python3 "$(dirname "$0")/sync.py" "$ROOT" --base-port "$BASE_PORT" --bootstrap "$BOOTSTRAP"
else
    exec python3 "$(dirname "$0")/sync.py" "$ROOT" --base-port "$BASE_PORT"
fi
