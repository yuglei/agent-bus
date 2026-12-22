#!/usr/bin/env python
# -*- coding: utf-8 -*-
"""Agent 总线服务（本地消息中转）

用途：
    让同一台机器上的多个 AI Agent（Trae / Cursor / Windsurf 等）相互派发任务、回传结果。
    每个 IDE 各启动一个 mcp_server.py（MCP stdio 适配器），它们统一连接到这里。

设计要点：
    - 纯标准库实现，Python 3.9+ 直接运行，无需 pip 安装任何依赖
    - 只监听 127.0.0.1，所有 /api 请求需携带本地随机 token
    - 数据存放在 %USERPROFILE%\\.agent_bus\\bus.db（SQLite，可随时删库重置）

启动方式：
    python bus_daemon.py            # 前台运行，Ctrl+C 停止
    python bus_daemon.py --port 8765
"""

import hmac
import json
import os
import queue
import secrets
import sqlite3
import subprocess
import sys
import threading
import time
import uuid
from datetime import datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse

from agent_bus_core import BusClient, dispatch

VERSION = "1.2.0"
HERE = os.path.dirname(os.path.abspath(__file__))
DEFAULT_PORT = 8765
ONLINE_WINDOW = 90          # 秒：最近一次心跳在该时间内视为在线
MAX_HTTP_TIMEOUT = 120      # 秒：长轮询上限
MAX_BODY_BYTES = 512 * 1024
MAX_TEXT = 20000            # 单条消息正文长度上限

STATUS_PENDING = "pending"      # 已投递到对方信箱，对方还没取
STATUS_DELIVERED = "delivered"  # 对方已通过 check_inbox 取走
STATUS_DONE = "done"            # 对方已回复（成功）
STATUS_FAILED = "failed"        # 对方已回复（失败）


# --------------------------------------------------------------------------- #
# 基础工具
# --------------------------------------------------------------------------- #
def now_iso():
    """本地时区 ISO 时间戳"""
    return datetime.now().astimezone().isoformat(timespec="seconds")


def data_home():
    """数据目录：环境变量 AGENT_BUS_HOME 优先，否则用户目录下的 .agent_bus"""
    path = os.environ.get("AGENT_BUS_HOME") or os.path.join(
        os.path.expanduser("~"), ".agent_bus"
    )
    os.makedirs(path, exist_ok=True)
    return path


def load_or_create_token(home):
    """读取本地 token；不存在则生成，用于阻止其它本机程序随意调用"""
    path = os.path.join(home, "token")
    if os.path.exists(path):
        with open(path, encoding="utf-8") as f:
            token = f.read().strip()
        if token:
            return token
    token = secrets.token_hex(24)
    with open(path, "w", encoding="utf-8") as f:
        f.write(token + "\n")
    return token


def normalize_name(name):
    """统一 agent 名称：小写、去空格，避免同一个窗口写出多个身份"""
    text = (name or "").strip().lower().replace(" ", "-")
    return "".join(ch for ch in text if ch.isalnum() or ch in "-_.")[:48]


def clamp(value, low, high):
    try:
        number = float(value)
    except (TypeError, ValueError):
        return low
    return max(low, min(high, number))


def is_online(last_seen):
    if not last_seen:
        return False
    try:
        seen = datetime.fromisoformat(last_seen)
    except ValueError:
        return False
    return (datetime.now().astimezone() - seen).total_seconds() <= ONLINE_WINDOW


# --------------------------------------------------------------------------- #
# 存储层：agents（身份） + tasks（消息 / 任务）
# --------------------------------------------------------------------------- #
SCHEMA = """
CREATE TABLE IF NOT EXISTS agents (
    name        TEXT PRIMARY KEY,
    agent_id    TEXT NOT NULL,
    client      TEXT,
    project     TEXT,
    note        TEXT,
    created_at  TEXT NOT NULL,
    last_seen   TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS tasks (
    id           TEXT PRIMARY KEY,
    parent_id    TEXT,
    kind         TEXT NOT NULL,
    sender       TEXT NOT NULL,
    recipient    TEXT NOT NULL,
    subject      TEXT,
    body         TEXT NOT NULL,
    status       TEXT NOT NULL,
    result       TEXT,
    created_at   TEXT NOT NULL,
    delivered_at TEXT,
    finished_at  TEXT
);
CREATE INDEX IF NOT EXISTS idx_tasks_inbox  ON tasks(recipient, status, created_at);
CREATE INDEX IF NOT EXISTS idx_tasks_parent ON tasks(parent_id);
"""


class Store:
    """SQLite 存储，全部读写串行化，保证多线程安全"""

    def __init__(self, db_path):
        self.lock = threading.RLock()
        self.cond = threading.Condition(self.lock)
        self.db = sqlite3.connect(db_path, check_same_thread=False, timeout=15)
        self.db.row_factory = sqlite3.Row
        self.db.execute("PRAGMA journal_mode=WAL")
        self.db.executescript(SCHEMA)
        self.db.commit()
        # 事件回调：由服务端注入，用于 SSE 推送与桌面提醒
        self.on_event = None

    # ---- 内部 ----
    def _tx(self, sql, params=()):
        with self.lock:
            cur = self.db.execute(sql, params)
            self.db.commit()
            return cur

    def _notify(self):
        with self.cond:
            self.cond.notify_all()

    def _emit(self, event):
        """广播事件（新任务 / 状态变化 / 新 agent），失败不影响主流程"""
        if self.on_event:
            try:
                self.on_event(event)
            except Exception as exc:  # noqa: BLE001
                sys.stderr.write("[bus] 事件回调失败：%r\n" % exc)

    # ---- 身份 ----
    def register_agent(self, name, client=None, project=None, note=None):
        """注册或刷新心跳；同名 agent 复用同一条记录（重启后信箱不丢）"""
        now = now_iso()
        created_new = False
        with self.lock:
            row = self.db.execute(
                "SELECT * FROM agents WHERE name = ?", (name,)
            ).fetchone()
            if row:
                self._tx(
                    "UPDATE agents SET last_seen = ?,"
                    " client = COALESCE(?, client),"
                    " project = COALESCE(?, project),"
                    " note = COALESCE(?, note) WHERE name = ?",
                    (now, client, project, note, name),
                )
                agent_id = row["agent_id"]
            else:
                agent_id = uuid.uuid4().hex[:12]
                created_new = True
                self._tx(
                    "INSERT INTO agents(name, agent_id, client, project, note,"
                    " created_at, last_seen) VALUES(?,?,?,?,?,?,?)",
                    (name, agent_id, client, project, note, now, now),
                )
        agent = self.get_agent(name)
        if created_new:
            self._emit({"type": "agent", "agent": agent})
        return agent

    def touch_agent(self, name):
        self._tx("UPDATE agents SET last_seen = ? WHERE name = ?", (now_iso(), name))

    def get_agent(self, name):
        with self.lock:
            row = self.db.execute(
                "SELECT a.*,"
                " (SELECT COUNT(*) FROM tasks t WHERE t.recipient = a.name"
                "  AND t.status IN ('pending','delivered')) AS inbox_pending"
                " FROM agents a WHERE a.name = ?",
                (name,),
            ).fetchone()
        return self._agent_dict(row) if row else None

    def list_agents(self):
        with self.lock:
            rows = self.db.execute(
                "SELECT a.*,"
                " (SELECT COUNT(*) FROM tasks t WHERE t.recipient = a.name"
                "  AND t.status IN ('pending','delivered')) AS inbox_pending"
                " FROM agents a ORDER BY a.last_seen DESC"
            ).fetchall()
        return [self._agent_dict(r) for r in rows]

    @staticmethod
    def _agent_dict(row):
        data = dict(row)
        data["online"] = is_online(data.get("last_seen"))
        return data

    # ---- 任务 ----
    def add_task(self, sender, recipient, kind, subject, body, parent_id=None):
        """写入一条任务；recipient 为 * 时广播给其它所有已注册 agent"""
        body = (body or "").strip()
        subject = (subject or "").strip()[:200] or body.splitlines()[0][:80]
        targets = []
        with self.lock:
            if recipient == "*":
                targets = [
                    r["name"]
                    for r in self.db.execute(
                        "SELECT name FROM agents WHERE name <> ?", (sender,)
                    ).fetchall()
                ]
            else:
                targets = [recipient]
            created = []
            for target in targets:
                task_id = uuid.uuid4().hex[:16]
                self._tx(
                    "INSERT INTO tasks(id, parent_id, kind, sender, recipient,"
                    " subject, body, status, created_at)"
                    " VALUES(?,?,?,?,?,?,?,?,?)",
                    (
                        task_id,
                        parent_id,
                        kind,
                        sender,
                        target,
                        subject,
                        body,
                        STATUS_PENDING,
                        now_iso(),
                    ),
                )
                created.append(self.get_task(task_id))
        self._notify()
        for task in created:
            self._emit({"type": "task", "action": "new", "task": task})
        return created

    def get_task(self, task_id):
        with self.lock:
            row = self.db.execute(
                "SELECT * FROM tasks WHERE id = ?", (task_id,)
            ).fetchone()
        return dict(row) if row else None

    def take_inbox(self, agent, limit=10):
        """取走待处理任务（取走后状态变为 delivered，不会重复返回）"""
        with self.lock:
            rows = self.db.execute(
                "SELECT * FROM tasks WHERE recipient = ? AND status = 'pending'"
                " ORDER BY created_at LIMIT ?",
                (agent, int(limit)),
            ).fetchall()
            if rows:
                stamp = now_iso()
                self.db.executemany(
                    "UPDATE tasks SET status = 'delivered', delivered_at = ?"
                    " WHERE id = ?",
                    [(stamp, r["id"]) for r in rows],
                )
                self.db.commit()
        taken = [dict(r) for r in rows]
        for task in taken:
            task["status"] = STATUS_DELIVERED
            self._emit({"type": "task", "action": "delivered", "task": task})
        return taken

    def recent_tasks(self, limit=50):
        """最近的任务记录，供消息台展示"""
        with self.lock:
            rows = self.db.execute(
                "SELECT * FROM tasks ORDER BY created_at DESC LIMIT ?", (int(limit),)
            ).fetchall()
        return [dict(r) for r in reversed(rows)]

    def claim_task(self, task_id):
        """把任务标记为已领取（自动执行 worker 用），已被领走则返回 None"""
        with self.lock:
            row = self.db.execute(
                "SELECT * FROM tasks WHERE id = ? AND status = 'pending'", (task_id,)
            ).fetchone()
            if not row:
                return None
            self._tx(
                "UPDATE tasks SET status = 'delivered', delivered_at = ? WHERE id = ?",
                (now_iso(), task_id),
            )
        task = self.get_task(task_id)
        self._emit({"type": "task", "action": "delivered", "task": task})
        return task

    def reply(self, agent, task_id, body, ok=True):
        """回复某个任务：原任务置为 done/failed，并在请求方信箱投递一条 reply"""
        body = (body or "").strip()
        with self.lock:
            task = self.get_task(task_id)
            if not task:
                raise ValueError("任务不存在：%s" % task_id)
            if task["recipient"] != agent:
                raise ValueError(
                    "该任务的接收方是 %s，不是 %s，不能由你回复"
                    % (task["recipient"], agent)
                )
            if task["kind"] == "reply":
                raise ValueError("这是一条回复消息，不需要再次回复")
            if task["status"] in (STATUS_DONE, STATUS_FAILED):
                raise ValueError("该任务已经处理过了，无需重复回复")

            self._tx(
                "UPDATE tasks SET status = ?, result = ?, finished_at = ?"
                " WHERE id = ?",
                (STATUS_DONE if ok else STATUS_FAILED, body, now_iso(), task_id),
            )
            reply_id = uuid.uuid4().hex[:16]
            self._tx(
                "INSERT INTO tasks(id, parent_id, kind, sender, recipient,"
                " subject, body, status, created_at, delivered_at)"
                " VALUES(?,?,?,?,?,?,?,?,?,?)",
                (
                    reply_id,
                    task_id,
                    "reply",
                    agent,
                    task["sender"],
                    "RE: " + (task["subject"] or ""),
                    body,
                    STATUS_PENDING,
                    now_iso(),
                    None,
                ),
            )
        self._notify()
        updated = self.get_task(task_id)
        reply_task = self.get_task(reply_id)
        self._emit({"type": "task", "action": updated["status"], "task": updated})
        self._emit({"type": "task", "action": "new", "task": reply_task})
        return {"task": updated, "reply_id": reply_id}

    def wait_for(self, fetch, timeout):
        """长轮询：反复执行 fetch()，直到拿到结果或超时"""
        deadline = time.time() + max(0.0, timeout)
        while True:
            data = fetch()
            if data:
                return data
            remain = deadline - time.time()
            if remain <= 0:
                return None
            with self.cond:
                self.cond.wait(min(0.5, max(0.01, remain)))


# --------------------------------------------------------------------------- #
# 实时事件推送（SSE）
# --------------------------------------------------------------------------- #
class EventHub:
    """极简发布订阅：消息台通过 SSE 订阅，任务一产生就推送"""

    def __init__(self):
        self.lock = threading.Lock()
        self.subscribers = []

    def subscribe(self):
        channel = queue.Queue(maxsize=500)
        with self.lock:
            self.subscribers.append(channel)
        return channel

    def unsubscribe(self, channel):
        with self.lock:
            if channel in self.subscribers:
                self.subscribers.remove(channel)

    def publish(self, event):
        with self.lock:
            targets = list(self.subscribers)
        for channel in targets:
            try:
                channel.put_nowait(event)
            except queue.Full:
                pass


# --------------------------------------------------------------------------- #
# Windows 桌面提醒
# --------------------------------------------------------------------------- #
def send_toast(title, message):
    """调用 notify.ps1 弹系统通知；AGENT_BUS_NOTIFY=0 可关闭"""
    if os.name != "nt" or os.environ.get("AGENT_BUS_NOTIFY", "1") == "0":
        return
    script = os.path.join(HERE, "notify.ps1")
    if not os.path.exists(script):
        return
    shell = os.path.join(
        os.environ.get("SystemRoot", r"C:\Windows"),
        "System32", "WindowsPowerShell", "v1.0", "powershell.exe",
    )
    if not os.path.exists(shell):
        shell = "powershell"
    try:
        subprocess.Popen(
            [
                shell, "-NoProfile", "-WindowStyle", "Hidden", "-ExecutionPolicy", "Bypass",
                "-File", script, "-Title", (title or "Agent Bus")[:80],
                "-Message", (message or "")[:200],
            ],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            stdin=subprocess.DEVNULL,
            creationflags=0x08000000,  # CREATE_NO_WINDOW
        )
    except Exception:  # noqa: BLE001 - 提醒失败不能影响收发
        pass


# --------------------------------------------------------------------------- #
# 自动执行 worker：把任务交给本地命令行 agent
# --------------------------------------------------------------------------- #
class WorkerManager:
    """读取 <数据目录>/workers.json，把发给 worker 的任务交给子进程执行并自动回复"""

    def __init__(self, store, home):
        self.store = store
        self.path = os.path.join(home, "workers.json")

    def workers(self):
        if not os.path.exists(self.path):
            return []
        try:
            with open(self.path, encoding="utf-8") as f:
                data = json.load(f)
        except Exception as exc:  # noqa: BLE001
            sys.stderr.write("[bus] workers.json 解析失败：%r\n" % exc)
            return []
        items = data.get("workers") if isinstance(data, dict) else data
        result = []
        for item in items or []:
            if not isinstance(item, dict):
                continue
            name = normalize_name(item.get("name"))
            command = item.get("command")
            if not name or not command:
                continue
            result.append(
                {
                    "name": name,
                    "command": str(command),
                    "args": [str(arg) for arg in (item.get("args") or [])],
                    "cwd": item.get("cwd") or None,
                    "timeout": clamp(item.get("timeout", 300), 5, 3600),
                    "auto": bool(item.get("auto", True)),
                }
            )
        return result

    def find(self, name):
        for worker in self.workers():
            if worker["name"] == name:
                return worker
        return None

    def register(self):
        """把 worker 注册成 agent，这样别人可以直接按名字派活"""
        for worker in self.workers():
            self.store.register_agent(
                worker["name"],
                client="auto-worker",
                project=worker["cwd"],
                note="自动执行 worker",
            )

    def dispatch(self, task):
        """任务命中 worker 时异步执行；返回是否已接手"""
        if task.get("kind") == "reply":
            return False
        worker = self.find(task["recipient"])
        if not worker or not worker["auto"]:
            return False
        claimed = self.store.claim_task(task["id"])
        if not claimed:
            return False
        threading.Thread(target=self._run, args=(worker, claimed), daemon=True).start()
        return True

    def _run(self, worker, task):
        body = task.get("body") or ""
        subject = task.get("subject") or ""
        # args 里写了 {prompt} 就把任务体拼进参数，否则从 stdin 喂进去
        has_placeholder = any("{prompt}" in arg for arg in worker["args"])
        argv = [worker["command"]] + [
            arg.replace("{prompt}", body)
            .replace("{subject}", subject)
            .replace("{task_id}", task["id"])
            for arg in worker["args"]
        ]
        kwargs = {
            "input": None if has_placeholder else body,
            "capture_output": True,
            "text": True,
            "encoding": "utf-8",
            "errors": "replace",
            "timeout": worker["timeout"],
            "cwd": worker["cwd"] or None,
        }
        if os.name == "nt":
            kwargs["creationflags"] = 0x08000000
        try:
            proc = subprocess.run(argv, **kwargs)
            output = (proc.stdout or "").strip()
            error = (proc.stderr or "").strip()
            ok = proc.returncode == 0
            text = output or error or "（无输出，退出码 %d）" % proc.returncode
        except subprocess.TimeoutExpired:
            ok = False
            text = "自动执行超时（%d 秒）" % worker["timeout"]
        except FileNotFoundError:
            ok = False
            text = "找不到命令：%s" % worker["command"]
        except Exception as exc:  # noqa: BLE001
            ok = False
            text = "自动执行失败：%s" % exc
        try:
            self.store.reply(worker["name"], task["id"], text[:8000], ok=ok)
        except ValueError as exc:
            sys.stderr.write("[bus] worker %s 回复失败：%s\n" % (worker["name"], exc))


# --------------------------------------------------------------------------- #
# HTTP 接口
# --------------------------------------------------------------------------- #
class Handler(BaseHTTPRequestHandler):
    server_version = "AgentBus/" + VERSION
    protocol_version = "HTTP/1.1"

    # ---------------- 通用响应 ----------------
    def _send_json(self, payload, code=200, extra=None):
        raw = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(raw)))
        for key, value in (extra or {}).items():
            self.send_header(key, value)
        self.end_headers()
        self.wfile.write(raw)

    def _send_sse(self, payload, session):
        """以 SSE 形式返回单条 JSON-RPC 响应，兼容只认 text/event-stream 的 MCP 客户端"""
        raw = (
            "event: message\ndata: "
            + json.dumps(payload, ensure_ascii=False)
            + "\n\n"
        ).encode("utf-8")
        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream; charset=utf-8")
        self.send_header("Cache-Control", "no-cache")
        self.send_header("Mcp-Session-Id", session)
        self.send_header("Content-Length", str(len(raw)))
        self.send_header("Connection", "close")
        self.end_headers()
        self.wfile.write(raw)
        self.close_connection = True

    def _error(self, message, code=400):
        self._send_json({"ok": False, "error": message}, code)

    def _read_json(self):
        length = int(self.headers.get("Content-Length") or 0)
        if length <= 0:
            return {}
        if length > MAX_BODY_BYTES:
            raise ValueError("请求体过大")
        return json.loads(self.rfile.read(length).decode("utf-8") or "{}")

    def _authorized(self):
        given = self.headers.get("X-Agent-Bus-Token") or ""
        return hmac.compare_digest(given, self.server.token)

    def _authorized_query(self, query):
        """EventSource 无法自定义 Header，允许用 ?token= 传"""
        given = self.headers.get("X-Agent-Bus-Token") or (query.get("token") or [""])[0]
        return hmac.compare_digest(given, self.server.token)

    # ---------------- 实时消息台 ----------------
    def _serve_console(self):
        path = os.path.join(HERE, "console.html")
        if os.path.exists(path):
            with open(path, encoding="utf-8") as f:
                html = f.read()
            html = html.replace("__TOKEN__", self.server.token)
        else:
            html = "<h1>console.html 缺失</h1>"
        raw = html.encode("utf-8")
        self.send_response(200)
        self.send_header("Content-Type", "text/html; charset=utf-8")
        self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)

    def _handle_events(self, query):
        if not self._authorized_query(query):
            return self._error("鉴权失败：token 不匹配", 401)
        channel = self.server.hub.subscribe()
        self.close_connection = True
        try:
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream; charset=utf-8")
            self.send_header("Cache-Control", "no-cache")
            self.send_header("Connection", "close")
            self.send_header("X-Accel-Buffering", "no")
            self.end_headers()
            self.wfile.write(b": connected\n\n")
            self.wfile.flush()
            last_ping = time.time()
            while True:
                try:
                    event = channel.get(timeout=1.0)
                except queue.Empty:
                    if time.time() - last_ping > 15:
                        self.wfile.write(b": ping\n\n")
                        self.wfile.flush()
                        last_ping = time.time()
                    continue
                payload = json.dumps(event, ensure_ascii=False)
                self.wfile.write(("event: message\ndata: %s\n\n" % payload).encode("utf-8"))
                self.wfile.flush()
                last_ping = time.time()
        except (BrokenPipeError, ConnectionResetError, OSError):
            pass
        finally:
            self.server.hub.unsubscribe(channel)

    def log_message(self, fmt, *args):  # 安静一点，日志写到文件即可
        if self.server.verbose:
            sys.stderr.write("[bus] %s - %s\n" % (self.address_string(), fmt % args))

    # ---------------- MCP over HTTP ----------------
    def _handle_mcp(self, path, query):
        """实现 MCP Streamable HTTP 的最小可用子集（POST + 单次响应）

        身份来源优先级：Header X-Agent-Bus-Agent > 查询参数 agent > 路径 /mcp/<name> > mcp-http。
        """
        if self.command != "POST":
            self.send_response(405)
            self.send_header("Allow", "POST")
            self.send_header("Content-Length", "0")
            self.end_headers()
            return

        try:
            length = int(self.headers.get("Content-Length") or 0)
            if length <= 0:
                raise ValueError("空请求体")
            if length > MAX_BODY_BYTES:
                raise ValueError("请求体过大")
            msg = json.loads(self.rfile.read(length).decode("utf-8"))
        except Exception as exc:
            return self._send_json(
                {
                    "jsonrpc": "2.0",
                    "id": None,
                    "error": {"code": -32700, "message": "JSON 解析失败：%s" % exc},
                },
                400,
            )

        # 通知类消息（如 notifications/initialized）按规范返回 202
        if "id" not in msg or msg.get("id") is None:
            self.send_response(202)
            self.send_header("Content-Length", "0")
            self.end_headers()
            return

        segment = path[len("/mcp"):].strip("/")
        name = (
            self.headers.get("X-Agent-Bus-Agent")
            or (query.get("agent") or [""])[0]
            or segment
            or "mcp-http"
        )
        client = (
            self.headers.get("X-Agent-Bus-Client")
            or (query.get("client") or [""])[0]
            or "http"
        )
        project = self.headers.get("X-Agent-Bus-Project") or (query.get("project") or [""])[0]

        bus = BusClient(
            name=name,
            client=client,
            project=project or None,
            home=self.server.home,
            port=self.server.server_address[1],
            autostart=False,
        )
        try:
            payload = dispatch(msg, bus)
        except Exception as exc:  # noqa: BLE001
            payload = {
                "jsonrpc": "2.0",
                "id": msg.get("id"),
                "error": {"code": -32603, "message": str(exc)},
            }

        session = self.headers.get("Mcp-Session-Id") or "agent-bus-session"
        accept = (self.headers.get("Accept") or "").lower()
        if "text/event-stream" in accept and "application/json" not in accept:
            return self._send_sse(payload, session)
        return self._send_json(payload, extra={"Mcp-Session-Id": session})

    # ---------------- 路由 ----------------
    def do_GET(self):
        self._route("GET")

    def do_POST(self):
        self._route("POST")

    def _route(self, method):
        parsed = urlparse(self.path)
        path = parsed.path.rstrip("/") or "/"
        query = parse_qs(parsed.query)
        store = self.server.store

        if path == "/api/health":
            return self._send_json(
                {
                    "ok": True,
                    "version": VERSION,
                    "agents": len(store.list_agents()),
                    "data_home": self.server.home,
                    "mcp_endpoint": "http://127.0.0.1:%d/mcp" % self.server.server_address[1],
                    "console": "http://127.0.0.1:%d/console" % self.server.server_address[1],
                    "events": "http://127.0.0.1:%d/api/events" % self.server.server_address[1],
                }
            )

        # 实时消息台（页面内已注入 token）
        if path in ("/", "/console") and method == "GET":
            return self._serve_console()

        # SSE 事件流：任务 / 回复 / 新 agent 实时推送
        if path == "/api/events" and method == "GET":
            return self._handle_events(query)

        # MCP over Streamable HTTP：供千问办公、WorkBuddy 等用 URL 接入的客户端使用
        if path == "/mcp" or path.startswith("/mcp/"):
            return self._handle_mcp(path, query)

        if not self._authorized():
            return self._error("鉴权失败：token 不匹配", 401)

        try:
            if method == "POST":
                body = self._read_json()
            else:
                body = {}
        except Exception as exc:  # JSON 解析失败
            return self._error("请求体不是合法 JSON：%s" % exc, 400)

        try:
            # --- 注册 / 心跳 ---
            if path == "/api/register" and method == "POST":
                name = normalize_name(body.get("name"))
                if not name:
                    return self._error("缺少 name")
                agent = store.register_agent(
                    name,
                    client=body.get("client"),
                    project=body.get("project"),
                    note=body.get("note"),
                )
                return self._send_json({"ok": True, "agent": agent})

            if path == "/api/heartbeat" and method == "POST":
                name = normalize_name(body.get("name"))
                if not store.get_agent(name):
                    return self._error("agent 未注册：%s" % name, 404)
                store.touch_agent(name)
                return self._send_json({"ok": True})

            # --- agent 列表 ---
            if path == "/api/agents" and method == "GET":
                return self._send_json({"ok": True, "agents": store.list_agents()})

            # --- 消息台初始数据 / 最近任务 ---
            if path == "/api/console/data" and method == "GET":
                return self._send_json(
                    {
                        "ok": True,
                        "agents": store.list_agents(),
                        "tasks": store.recent_tasks(60),
                        "workers": [w["name"] for w in self.server.workers.workers()],
                    }
                )

            if path == "/api/tasks" and method == "GET":
                limit = int(clamp((query.get("limit") or ["50"])[0], 1, 500))
                return self._send_json({"ok": True, "tasks": store.recent_tasks(limit)})

            # --- 发任务 ---
            if path == "/api/send" and method == "POST":
                # 每次投递前重新加载 worker 配置，新加的 worker 无需重启服务
                self.server.workers.register()
                sender = normalize_name(body.get("from"))
                recipient = body.get("to")
                recipient = "*" if recipient == "*" else normalize_name(recipient)
                text = (body.get("body") or "").strip()
                if not sender or not store.get_agent(sender):
                    return self._error("发送方未注册：%s" % sender, 404)
                if not recipient:
                    return self._error("缺少 to")
                if not text:
                    return self._error("缺少 body")
                if len(text) > MAX_TEXT:
                    return self._error("正文过长（上限 %d 字符）" % MAX_TEXT)
                if recipient != "*" and not store.get_agent(recipient):
                    known = [a["name"] for a in store.list_agents()]
                    return self._error(
                        "接收方不存在：%s。当前已注册 agent：%s"
                        % (recipient, ", ".join(known) or "无")
                    )
                created = store.add_task(
                    sender,
                    recipient,
                    body.get("kind") or "request",
                    body.get("subject"),
                    text,
                    parent_id=body.get("parent_id"),
                )
                if not created:
                    return self._error("没有可投递的目标 agent")
                # 命中自动执行 worker 的任务交给子进程处理，结果自动回复
                for task in created:
                    self.server.workers.dispatch(task)
                return self._send_json(
                    {
                        "ok": True,
                        "task_id": created[0]["id"] if len(created) == 1 else None,
                        "task_ids": [t["id"] for t in created],
                        "targets": [t["recipient"] for t in created],
                    }
                )

            # --- 收件箱（支持长轮询） ---
            if path == "/api/inbox" and method == "GET":
                agent = normalize_name((query.get("agent") or [""])[0])
                if not store.get_agent(agent):
                    return self._error("agent 未注册：%s" % agent, 404)
                store.touch_agent(agent)
                timeout = clamp((query.get("timeout") or ["0"])[0], 0, MAX_HTTP_TIMEOUT)
                limit = int(clamp((query.get("limit") or ["10"])[0], 1, 100))
                tasks = store.wait_for(lambda: store.take_inbox(agent, limit), timeout)
                return self._send_json({"ok": True, "tasks": tasks or []})

            # --- 回复任务 ---
            if path == "/api/reply" and method == "POST":
                agent = normalize_name(body.get("agent"))
                task_id = (body.get("task_id") or "").strip()
                ok = body.get("ok", True)
                if not store.get_agent(agent):
                    return self._error("agent 未注册：%s" % agent, 404)
                result = store.reply(agent, task_id, body.get("body") or "", bool(ok))
                return self._send_json({"ok": True, **result})

            # --- 查询任务（支持等待回复） ---
            if path == "/api/task" and method == "GET":
                task_id = (query.get("id") or [""])[0]
                timeout = clamp((query.get("timeout") or ["0"])[0], 0, MAX_HTTP_TIMEOUT)
                task = store.get_task(task_id)
                if not task:
                    return self._error("任务不存在：%s" % task_id, 404)

                def fetch():
                    current = store.get_task(task_id)
                    if current and current["status"] in (STATUS_DONE, STATUS_FAILED):
                        return current
                    return None

                final = store.wait_for(fetch, timeout) or store.get_task(task_id)
                return self._send_json({"ok": True, "task": final})

            # --- 停止服务 ---
            if path == "/api/shutdown" and method == "POST":
                self._send_json({"ok": True, "message": "服务正在停止"})
                threading.Thread(target=self.server.shutdown, daemon=True).start()
                return

            return self._error("未知接口：%s %s" % (method, path), 404)

        except ValueError as exc:
            return self._error(str(exc), 400)
        except Exception as exc:  # noqa: BLE001 - 兜底避免线程异常导致连接悬挂
            return self._error("服务内部错误：%s" % exc, 500)


# --------------------------------------------------------------------------- #
# 启动入口
# --------------------------------------------------------------------------- #
def health_ok(port):
    import urllib.request

    try:
        with urllib.request.urlopen(
            "http://127.0.0.1:%d/api/health" % port, timeout=1
        ) as resp:
            return json.loads(resp.read().decode("utf-8")).get("ok") is True
    except Exception:
        return False


def main():
    import argparse

    parser = argparse.ArgumentParser(description="Agent 总线服务（本地）")
    parser.add_argument("--port", type=int, default=int(os.environ.get("AGENT_BUS_PORT", DEFAULT_PORT)))
    parser.add_argument("--verbose", action="store_true", help="在控制台打印访问日志")
    args = parser.parse_args()

    home = data_home()
    token = load_or_create_token(home)
    store = Store(os.path.join(home, "bus.db"))
    hub = EventHub()
    workers = WorkerManager(store, home)

    def on_event(event):
        hub.publish(event)
        # 只对"新消息"弹提醒，且不给自动执行 worker 自身弹
        if event.get("type") != "task" or event.get("action") != "new":
            return
        task = event.get("task") or {}
        recipient = task.get("recipient") or ""
        sender = task.get("sender") or ""
        if task.get("kind") == "reply":
            send_toast("Agent Bus · 收到回复", "%s → %s：%s" % (
                sender, recipient, task.get("subject") or ""))
        elif recipient not in {w["name"] for w in workers.workers()}:
            send_toast("Agent Bus · 新任务", "%s → %s：%s" % (
                sender, recipient, task.get("subject") or ""))

    store.on_event = on_event
    workers.register()

    if health_ok(args.port):
        print("[bus] 端口 %d 上已有服务在运行，无需重复启动。" % args.port)
        return 0

    try:
        httpd = ThreadingHTTPServer(("127.0.0.1", args.port), Handler)
    except OSError as exc:
        print("[bus] 无法监听 127.0.0.1:%d（%s）。" % (args.port, exc))
        print("[bus] 请用 --port 指定其它端口，并设置环境变量 AGENT_BUS_PORT。")
        return 1

    httpd.daemon_threads = True
    httpd.store = store
    httpd.token = token
    httpd.home = home
    httpd.verbose = args.verbose
    httpd.hub = hub
    httpd.workers = workers

    with open(os.path.join(home, "port"), "w", encoding="utf-8") as f:
        f.write(str(httpd.server_address[1]))

    print("=" * 64)
    print(" Agent 总线已启动")
    print("   地址    : http://127.0.0.1:%d" % httpd.server_address[1])
    print("   消息台  : http://127.0.0.1:%d/console" % httpd.server_address[1])
    print("   实时事件: http://127.0.0.1:%d/api/events" % httpd.server_address[1])
    print("   数据目录: %s" % home)
    print("   token   : %s" % os.path.join(home, "token"))
    print("   停止    : Ctrl+C 或运行 stop_bus.ps1")
    print("=" * 64)
    try:
        httpd.serve_forever()
    except KeyboardInterrupt:
        print("\n[bus] 已停止。")
    finally:
        httpd.server_close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
