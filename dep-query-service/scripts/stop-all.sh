#!/usr/bin/env bash
# 停止 start-all.sh / 测试残留的全部本地进程
pkill -f 'dist/(mirror|cache|agent|control)/server.js' 2>/dev/null || true
sleep 0.3
pkill -9 -f 'dist/(mirror|cache|agent|control)/server.js' 2>/dev/null || true
echo "已停止全部本地服务"
