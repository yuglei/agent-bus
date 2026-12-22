#!/usr/bin/env python
# -*- coding: utf-8 -*-
"""Agent 总线核心逻辑（被 stdio 适配器和 HTTP 适配器共用）

包含两部分：
    1. BusClient   —— 连本地总线 daemon 的 HTTP 客户端（首次使用自动拉起 daemon）
    2. 工具实现与 MCP JSON-RPC 分发（dispatch），与具体传输方式无关

这样同一个 mcp_server.py（stdio）和 bus_daemon.py 中的 /mcp 端点（Streamable HTTP）
使用的是完全一样的 6 个工具，行为一致。
"""

import json
import os
import subprocess
import sys
import threading
import urllib.error
import urllib.request

VERSION = "1.1.0"
DEFAULT_PORT = 8765
MAX_WAIT = 120
MAX_TEXT = 20000

HERE = os.path.dirname(os.path.abspath(__file__))
DAEMON_PATH = os.path.join(HERE, "bus_daemon.py")

INSTRUCTIONS = """你是通过 Agent 总线（agent-bus）接入的 agent，可以和同一台机器上的其它 agent 协作。
使用方式：
1. 用 agent_bus_whoami 确认自己的名字与在线同伴，用 agent_bus_list_agents 查看完整列表。
2. 需要别的 agent 帮你做事时，用 agent_bus_send_task 派发任务；想要同步结果就把 wait_seconds 设为 30~90，否则立即返回 task_id。
3. 当你是被委派方时，用 agent_bus_check_inbox 领取任务；处理完必须用 agent_bus_reply_task 回复结果。
4. 收件箱里 kind=reply 的消息是别人任务的执行结果，读取即可，不要再次回复。
5. 对方可能不在线，任务会排队等待，用 agent_bus_task_status 查询进度。
注意：工具只在本机通过 127.0.0.1 通信，不要在其中放入密钥等敏感信息。"""


class BusError(Exception):
    pass


def log(message):
    """日志只写 stderr，避免污染 stdio 上的 JSON-RPC 数据流"""
    sys.stderr.write("[agent-bus] %s\n" % message)
    sys.stderr.flush()


def data_home():
    path = os.environ.get("AGENT_BUS_HOME") or os.path.join(
        os.path.expanduser("~"), ".agent_bus"
    )
    os.makedirs(path, exist_ok=True)
    return path


def number(value, default=0):
    """把工具参数宽松地转成数字，非法值回退默认值"""
    try:
        return float(value)
    except (TypeError, ValueError):
        return default


# --------------------------------------------------------------------------- #
# 总线客户端
# --------------------------------------------------------------------------- #
class BusClient:
    """一个 agent 身份到总线 daemon 的连接

    stdio 模式：一个进程固定一个身份，首次调用工具时自动拉起 daemon。
    HTTP  模式：daemon 内部按请求头/路径构造，autostart 关闭。
    """

    def __init__(self, name=None, client=None, project=None, home=None, port=None, autostart=True):
        self.home = home or data_home()
        self.name = (
            name
            or os.environ.get("AGENT_BUS_AGENT")
            or os.environ.get("AGENT_BUS_CLIENT")
            or "agent"
        ).strip()
        self.client = (client or os.environ.get("AGENT_BUS_CLIENT") or "mcp").strip()
        self.project = (
            project or os.environ.get("AGENT_BUS_PROJECT") or os.getcwd()
        ).strip()
        self.port = int(port or os.environ.get("AGENT_BUS_PORT") or 0)
        self.autostart = autostart
        self.token = ""
        self.agent_id = None
        self._ready = False
        self._lock = threading.Lock()

    # ---- 服务发现 ----
    def _port(self):
        if self.port:
            return self.port
        port_file = os.path.join(self.home, "port")
        if os.path.exists(port_file):
            try:
                with open(port_file, encoding="utf-8") as f:
                    return int(f.read().strip())
            except (OSError, ValueError):
                pass
        return DEFAULT_PORT

    def _health(self):
        try:
            with urllib.request.urlopen(
                "http://127.0.0.1:%d/api/health" % self._port(), timeout=1.5
            ) as resp:
                return json.loads(resp.read().decode("utf-8")).get("ok") is True
        except Exception:
            return False

    def _spawn_daemon(self):
        """后台拉起总线服务（隐藏窗口），已存在则直接复用"""
        if self._health():
            return True
        if not self.autostart:
            raise BusError("本地总线服务未运行，请先执行 start_bus.ps1")
        if not os.path.exists(DAEMON_PATH):
            raise BusError("找不到总线服务脚本：%s" % DAEMON_PATH)
        kwargs = {
            "stdout": subprocess.DEVNULL,
            "stderr": subprocess.DEVNULL,
            "stdin": subprocess.DEVNULL,
        }
        if os.name == "nt":
            kwargs["creationflags"] = 0x00000008 | 0x08000000  # DETACHED_PROCESS | CREATE_NO_WINDOW
        else:
            kwargs["start_new_session"] = True
        subprocess.Popen([sys.executable, DAEMON_PATH], **kwargs)
        for _ in range(40):  # 最多等约 8 秒
            if self._health():
                return True
            threading.Event().wait(0.2)
        raise BusError("总线服务启动失败，请手动运行：python %s" % DAEMON_PATH)

    def _load_token(self):
        path = os.path.join(self.home, "token")
        if os.path.exists(path):
            with open(path, encoding="utf-8") as f:
                self.token = f.read().strip()
        return self.token

    # ---- HTTP 调用 ----
    def request(self, method, path, payload=None, timeout=30):
        if not self.token:
            self._load_token()
        url = "http://127.0.0.1:%d%s" % (self._port(), path)
        headers = {"X-Agent-Bus-Token": self.token or ""}
        data = None
        if payload is not None:
            data = json.dumps(payload, ensure_ascii=False).encode("utf-8")
            headers["Content-Type"] = "application/json; charset=utf-8"
        req = urllib.request.Request(url, data=data, headers=headers, method=method)
        try:
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                return json.loads(resp.read().decode("utf-8"))
        except urllib.error.HTTPError as exc:
            try:
                body = json.loads(exc.read().decode("utf-8"))
            except Exception:
                body = {}
            raise BusError(body.get("error") or ("HTTP %d" % exc.code))
        except urllib.error.URLError as exc:
            raise BusError("无法连接本地总线服务（%s）" % exc.reason)

    # ---- 身份 ----
    def ready(self):
        """确保服务在线且本端已注册，返回 agent 信息"""
        with self._lock:
            if not self._ready:
                self._spawn_daemon()
                self._load_token()
                self._ready = True
            try:
                return self._register()
            except BusError:
                # 服务可能刚被关掉，重试一次
                self._spawn_daemon()
                self._load_token()
                return self._register()

    def _register(self):
        resp = self.request(
            "POST",
            "/api/register",
            {"name": self.name, "client": self.client, "project": self.project},
        )
        agent = resp.get("agent") or {}
        self.agent_id = agent.get("agent_id")
        self.name = agent.get("name") or self.name
        return agent


# --------------------------------------------------------------------------- #
# 工具实现
# --------------------------------------------------------------------------- #
def tool_whoami(bus, _args):
    agent = bus.ready()
    peers = bus.request("GET", "/api/agents").get("agents", [])
    online = [p["name"] for p in peers if p.get("online") and p["name"] != agent["name"]]
    return {
        "name": agent["name"],
        "agent_id": agent.get("agent_id"),
        "client": agent.get("client"),
        "project": agent.get("project"),
        "inbox_pending": agent.get("inbox_pending", 0),
        "online_peers": online,
        "hint": "有 inbox_pending 时先调用 agent_bus_check_inbox 领取任务"
        if agent.get("inbox_pending")
        else "收件箱为空",
    }


def tool_list_agents(bus, _args):
    agents = bus.request("GET", "/api/agents").get("agents", [])
    return {
        "me": bus.name,
        "agents": [
            {
                "name": a["name"],
                "online": a.get("online", False),
                "client": a.get("client"),
                "project": a.get("project"),
                "inbox_pending": a.get("inbox_pending", 0),
                "last_seen": a.get("last_seen"),
            }
            for a in agents
        ],
    }


def tool_send_task(bus, args):
    to = (args.get("to") or "").strip()
    content = (args.get("content") or "").strip()
    if not to:
        raise BusError("缺少参数 to（目标 agent 名称，可用 * 广播）")
    if not content:
        raise BusError("缺少参数 content（任务内容）")
    if len(content) > MAX_TEXT:
        raise BusError("content 过长（上限 %d 字符）" % MAX_TEXT)
    wait = max(0, min(MAX_WAIT, number(args.get("wait_seconds"))))
    subject = (args.get("subject") or "").strip() or content.splitlines()[0][:80]

    bus.ready()
    sent = bus.request(
        "POST",
        "/api/send",
        {
            "from": bus.name,
            "to": to,
            "subject": subject,
            "body": content,
            "kind": "request",
        },
    )
    task_ids = sent.get("task_ids") or []
    result = {
        "ok": True,
        "task_ids": task_ids,
        "targets": sent.get("targets") or [],
        "status": "pending",
    }

    # 同步等待对方回复
    if wait > 0 and len(task_ids) == 1:
        detail = bus.request(
            "GET",
            "/api/task?id=%s&timeout=%d" % (task_ids[0], int(wait)),
            timeout=wait + 10,
        ).get("task") or {}
        result["status"] = detail.get("status")
        result["reply"] = detail.get("result")
        if detail.get("status") not in ("done", "failed"):
            result["hint"] = (
                "对方在 %d 秒内未回复，任务仍在排队。可稍后用 agent_bus_task_status 查询，"
                "或提醒对方调用 agent_bus_check_inbox。" % int(wait)
            )
    else:
        result["hint"] = "任务已投递。对方需调用 agent_bus_check_inbox 领取，agent_bus_reply_task 回复。"
    return result


def tool_check_inbox(bus, args):
    wait = max(0, min(MAX_WAIT, number(args.get("wait_seconds"))))
    limit = int(max(1, min(50, int(number(args.get("limit"), 10)))))
    bus.ready()
    resp = bus.request(
        "GET",
        "/api/inbox?agent=%s&timeout=%d&limit=%d" % (bus.name, int(wait), limit),
        timeout=wait + 10,
    )
    tasks = resp.get("tasks") or []
    return {
        "count": len(tasks),
        "tasks": [
            {
                "task_id": t["id"],
                "from": t["sender"],
                "subject": t.get("subject"),
                "content": t.get("body"),
                "kind": t.get("kind"),
                "created_at": t.get("created_at"),
                "next": "直接阅读即可"
                if t.get("kind") == "reply"
                else "处理完后用 agent_bus_reply_task(task_id, content) 回复",
            }
            for t in tasks
        ],
        "hint": "暂无新任务" if not tasks else "领取后请尽快回复，避免对方一直等待",
    }


def tool_reply_task(bus, args):
    task_id = (args.get("task_id") or "").strip()
    content = (args.get("content") or "").strip()
    if not task_id:
        raise BusError("缺少参数 task_id")
    if not content:
        raise BusError("缺少参数 content（给对方的结论/产出）")
    bus.ready()
    resp = bus.request(
        "POST",
        "/api/reply",
        {
            "agent": bus.name,
            "task_id": task_id,
            "body": content,
            "ok": bool(args.get("ok", True)),
        },
    )
    return {
        "ok": True,
        "task_id": task_id,
        "status": (resp.get("task") or {}).get("status"),
        "reply_id": resp.get("reply_id"),
    }


def tool_task_status(bus, args):
    task_id = (args.get("task_id") or "").strip()
    if not task_id:
        raise BusError("缺少参数 task_id")
    wait = max(0, min(MAX_WAIT, number(args.get("wait_seconds"))))
    detail = bus.request(
        "GET", "/api/task?id=%s&timeout=%d" % (task_id, int(wait)), timeout=wait + 10
    ).get("task") or {}
    return {
        "task_id": detail.get("id"),
        "from": detail.get("sender"),
        "to": detail.get("recipient"),
        "subject": detail.get("subject"),
        "status": detail.get("status"),
        "reply": detail.get("result"),
        "created_at": detail.get("created_at"),
        "finished_at": detail.get("finished_at"),
    }


TOOLS = [
    {
        "name": "agent_bus_whoami",
        "description": "查看自己在 Agent 总线上的身份（名字、ID、未处理消息数）以及当前在线的其它 agent。",
        "inputSchema": {"type": "object", "properties": {}},
    },
    {
        "name": "agent_bus_list_agents",
        "description": "列出接入 Agent 总线的所有 agent，包含在线状态、所属客户端和各自未处理消息数。",
        "inputSchema": {"type": "object", "properties": {}},
    },
    {
        "name": "agent_bus_send_task",
        "description": (
            "把任务派发给另一个已接入总线的 agent，实现 agent 之间的互相调用。"
            "默认异步：投递后立即返回 task_id，对方用 agent_bus_check_inbox 领取并 agent_bus_reply_task 回复。"
            "把 wait_seconds 设为 30~90 可同步等待对方结果。"
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "to": {
                    "type": "string",
                    "description": "目标 agent 名称（用 agent_bus_list_agents 获取）；传 * 表示广播给所有其它 agent",
                },
                "content": {
                    "type": "string",
                    "description": "任务内容，写清楚背景、输入、要求和期望产出",
                },
                "subject": {"type": "string", "description": "一句话标题，便于对方快速判断（可省略）"},
                "wait_seconds": {
                    "type": "number",
                    "description": "等待对方回复的秒数，0 表示不等待（默认 0，上限 120）",
                },
            },
            "required": ["to", "content"],
        },
    },
    {
        "name": "agent_bus_check_inbox",
        "description": (
            "领取别人派给你的任务或回复。取走的任务不会再次返回，因此处理完务必用 "
            "agent_bus_reply_task 回复；kind=reply 的消息是别人给你的结果，直接阅读即可。"
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "wait_seconds": {
                    "type": "number",
                    "description": "没有任务时最多等待多少秒（长轮询），0 表示立即返回（默认 0）",
                },
                "limit": {"type": "number", "description": "一次最多取几条，默认 10"},
            },
        },
    },
    {
        "name": "agent_bus_reply_task",
        "description": "回复一个你领取的任务，把结果写回给发起方；对方会在自己的收件箱收到 kind=reply 的消息。",
        "inputSchema": {
            "type": "object",
            "properties": {
                "task_id": {"type": "string", "description": "agent_bus_check_inbox 返回的 task_id"},
                "content": {"type": "string", "description": "给发起方的结论/产出/说明"},
                "ok": {"type": "boolean", "description": "任务是否成功完成，默认 true"},
            },
            "required": ["task_id", "content"],
        },
    },
    {
        "name": "agent_bus_task_status",
        "description": "查询某个任务的状态与结果（pending 未领取 / delivered 已领取 / done 已完成 / failed 失败）。",
        "inputSchema": {
            "type": "object",
            "properties": {
                "task_id": {"type": "string", "description": "任务 ID"},
                "wait_seconds": {
                    "type": "number",
                    "description": "若任务未完成，最多等待多少秒（默认 0）",
                },
            },
            "required": ["task_id"],
        },
    },
]

HANDLERS = {
    "agent_bus_whoami": tool_whoami,
    "agent_bus_list_agents": tool_list_agents,
    "agent_bus_send_task": tool_send_task,
    "agent_bus_check_inbox": tool_check_inbox,
    "agent_bus_reply_task": tool_reply_task,
    "agent_bus_task_status": tool_task_status,
}


# --------------------------------------------------------------------------- #
# MCP JSON-RPC 分发（stdio / HTTP 共用）
# --------------------------------------------------------------------------- #
def tool_content(payload, is_error=False):
    text = payload if isinstance(payload, str) else json.dumps(payload, ensure_ascii=False, indent=2)
    return {"content": [{"type": "text", "text": text}], "isError": is_error}


def _tool_call(msg_id, params, bus):
    name = params.get("name")
    args = params.get("arguments") or {}
    handler = HANDLERS.get(name)
    if not handler:
        return {
            "jsonrpc": "2.0",
            "id": msg_id,
            "result": tool_content("未知工具：%s" % name, is_error=True),
        }
    try:
        if not isinstance(args, dict):
            raise BusError("工具参数必须是对象")
        payload = handler(bus, args)
        return {"jsonrpc": "2.0", "id": msg_id, "result": tool_content(payload)}
    except BusError as exc:
        return {
            "jsonrpc": "2.0",
            "id": msg_id,
            "result": tool_content(str(exc), is_error=True),
        }
    except Exception as exc:  # noqa: BLE001
        log("工具 %s 执行异常：%r" % (name, exc))
        return {
            "jsonrpc": "2.0",
            "id": msg_id,
            "result": tool_content("执行失败：%s" % exc, is_error=True),
        }


def dispatch(msg, bus):
    """处理一条 JSON-RPC 请求，返回响应字典（调用方负责发送）"""
    msg_id = msg.get("id")
    method = msg.get("method") or ""
    params = msg.get("params") or {}

    if method == "initialize":
        return {
            "jsonrpc": "2.0",
            "id": msg_id,
            "result": {
                "protocolVersion": params.get("protocolVersion") or "2024-11-05",
                "capabilities": {"tools": {"listChanged": False}},
                "serverInfo": {"name": "agent-bus", "version": VERSION},
                "instructions": INSTRUCTIONS,
            },
        }
    if method == "ping":
        return {"jsonrpc": "2.0", "id": msg_id, "result": {}}
    if method == "tools/list":
        return {"jsonrpc": "2.0", "id": msg_id, "result": {"tools": TOOLS}}
    if method == "tools/call":
        return _tool_call(msg_id, params, bus)
    if method == "resources/list":
        return {"jsonrpc": "2.0", "id": msg_id, "result": {"resources": []}}
    if method == "prompts/list":
        return {"jsonrpc": "2.0", "id": msg_id, "result": {"prompts": []}}
    return {
        "jsonrpc": "2.0",
        "id": msg_id,
        "error": {"code": -32601, "message": "不支持的方法：%s" % method},
    }
