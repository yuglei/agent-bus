#!/usr/bin/env python
# -*- coding: utf-8 -*-
"""Agent 总线 MCP 适配器（stdio 传输）

作用：
    把本地 Agent 总线包装成标准 MCP Server，供支持 stdio 的客户端使用
    （Trae、WorkBuddy、Cursor、Windsurf、Claude Desktop 等）。
    千问办公等只支持 HTTP 连接的客户端，直接用总线服务里的 /mcp 端点即可，
    见 README「接入千问办公 / WorkBuddy」。

特点：
    - 纯标准库实现（JSON-RPC over stdio），无需 pip 安装 mcp SDK
    - 首次调用工具时自动拉起本地总线服务（bus_daemon.py）
    - 每个 IDE 窗口通过环境变量 AGENT_BUS_AGENT 指定唯一身份名

MCP 配置示例（把路径换成本机实际路径）：
    {
      "mcpServers": {
        "agent-bus": {
          "command": "python",
          "args": ["D:\\project\\ai_competition\\agent-bus\\mcp_server.py"],
          "env": { "AGENT_BUS_AGENT": "workbuddy", "AGENT_BUS_CLIENT": "workbuddy" }
        }
      }
    }
"""

import json
import sys
import threading

from agent_bus_core import VERSION, BusClient, dispatch, log

WRITE_LOCK = threading.Lock()


def send(obj):
    """线程安全地写出一条 JSON-RPC 消息"""
    raw = (json.dumps(obj, ensure_ascii=False) + "\n").encode("utf-8")
    with WRITE_LOCK:
        sys.stdout.buffer.write(raw)
        sys.stdout.buffer.flush()


def handle(msg, bus):
    try:
        send(dispatch(msg, bus))
    except Exception as exc:  # noqa: BLE001 - 兜底，避免线程异常导致客户端一直等
        log("处理请求异常：%r" % exc)
        send(
            {
                "jsonrpc": "2.0",
                "id": msg.get("id"),
                "error": {"code": -32603, "message": str(exc)},
            }
        )


def main():
    bus = BusClient()
    log("MCP 适配器已启动，身份=%s 客户端=%s 版本=%s" % (bus.name, bus.client, VERSION))
    for raw in sys.stdin.buffer:
        line = raw.decode("utf-8", errors="replace").strip()
        if not line:
            continue
        try:
            msg = json.loads(line)
        except json.JSONDecodeError:
            send(
                {
                    "jsonrpc": "2.0",
                    "id": None,
                    "error": {"code": -32700, "message": "JSON 解析失败"},
                }
            )
            continue
        # 通知类消息（没有 id）不需要响应
        if "id" not in msg or msg.get("id") is None:
            continue
        # 每个请求独立线程，避免长时间等待阻塞 ping / 其它请求
        threading.Thread(target=handle, args=(msg, bus), daemon=True).start()
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except KeyboardInterrupt:
        sys.exit(0)
