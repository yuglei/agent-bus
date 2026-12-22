#!/usr/bin/env python
# -*- coding: utf-8 -*-
"""Agent 总线端到端自检

做的事：
    1. 在临时目录里启动一个独立的总线服务（不污染 ~/.agent_bus）
    2. 启动两个独立的 MCP 适配器进程，分别扮演 trae-main 和 cursor-worker
    3. 通过 MCP 协议完整走一遍：注册 → 查看在线 agent → 派发任务 → 领取 → 回复 → 取回结果
    4. 顺带校验参数错误能被正确拒绝

运行：
    python selftest.py
全部通过时最后一行会输出 ALL PASSED。
"""

import json
import os
import shutil
import socket
import subprocess
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.request

HERE = os.path.dirname(os.path.abspath(__file__))
DAEMON = os.path.join(HERE, "bus_daemon.py")
MCP = os.path.join(HERE, "mcp_server.py")

passed = 0
failed = 0


def check(title, condition, detail=""):
    global passed, failed
    if condition:
        passed += 1
        print("  [PASS] %s" % title)
    else:
        failed += 1
        print("  [FAIL] %s %s" % (title, detail))


def free_port():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def health(port):
    try:
        with urllib.request.urlopen("http://127.0.0.1:%d/api/health" % port, timeout=1) as r:
            return json.loads(r.read().decode("utf-8")).get("ok") is True
    except Exception:
        return False


def mcp_http(port, payload, agent=None, client=None, accept="application/json"):
    """以 Streamable HTTP 方式调用总线服务里的 /mcp 端点"""
    headers = {"Content-Type": "application/json", "Accept": accept}
    if agent:
        headers["X-Agent-Bus-Agent"] = agent
    if client:
        headers["X-Agent-Bus-Client"] = client
    req = urllib.request.Request(
        "http://127.0.0.1:%d/mcp" % port,
        data=json.dumps(payload, ensure_ascii=False).encode("utf-8"),
        headers=headers,
        method="POST",
    )
    try:
        with urllib.request.urlopen(req, timeout=60) as resp:
            return resp.status, resp.headers.get("Content-Type", ""), resp.read().decode("utf-8")
    except urllib.error.HTTPError as exc:
        return exc.code, exc.headers.get("Content-Type", ""), exc.read().decode("utf-8")


def http_tool(port, tool, args=None):
    payload = {
        "jsonrpc": "2.0",
        "id": 1,
        "method": "tools/call",
        "params": {"name": tool, "arguments": args or {}},
    }
    _, _, text = mcp_http(port, payload, agent="qwenwork", client="qwen")
    result = json.loads(text).get("result") or {}
    content = (result.get("content") or [{}])[0].get("text", "")
    try:
        return result.get("isError", False), json.loads(content)
    except Exception:
        return result.get("isError", False), content


def http_get(port, path):
    with urllib.request.urlopen("http://127.0.0.1:%d%s" % (port, path), timeout=10) as resp:
        return resp.status, resp.read().decode("utf-8", errors="replace")


def start_sse_reader(port, token, bucket):
    """后台读取 SSE 事件流，把收到的行塞进 bucket"""
    url = "http://127.0.0.1:%d/api/events?token=%s" % (port, token)
    resp = urllib.request.urlopen(url, timeout=5)

    def reader():
        try:
            for raw in resp:
                bucket.append(raw.decode("utf-8", errors="replace").strip())
        except Exception:
            pass

    threading.Thread(target=reader, daemon=True).start()
    return resp


class McpProc:
    """模拟 IDE 中的 MCP 客户端，通过 stdio 与本项目的 mcp_server.py 通信"""

    def __init__(self, env):
        self.proc = subprocess.Popen(
            [sys.executable, MCP],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.DEVNULL,
            cwd=HERE,
            env=env,
        )
        self.responses = {}
        self.cond = threading.Condition()
        self.next_id = 0
        self.write_lock = threading.Lock()
        threading.Thread(target=self._reader, daemon=True).start()

    def _reader(self):
        for raw in self.proc.stdout:
            try:
                msg = json.loads(raw.decode("utf-8"))
            except Exception:
                continue
            if "id" in msg:
                with self.cond:
                    self.responses[msg["id"]] = msg
                    self.cond.notify_all()

    def request(self, method, params=None, timeout=30):
        with self.cond:
            self.next_id += 1
            msg_id = self.next_id
        raw = (json.dumps({"jsonrpc": "2.0", "id": msg_id, "method": method,
                           "params": params or {}}, ensure_ascii=False) + "\n").encode("utf-8")
        with self.write_lock:
            self.proc.stdin.write(raw)
            self.proc.stdin.flush()
        deadline = time.time() + timeout
        with self.cond:
            while msg_id not in self.responses:
                remain = deadline - time.time()
                if remain <= 0:
                    raise TimeoutError("等待 %s 响应超时" % method)
                self.cond.wait(remain)
            return self.responses.pop(msg_id)

    def initialize(self):
        return self.request(
            "initialize",
            {
                "protocolVersion": "2024-11-05",
                "capabilities": {},
                "clientInfo": {"name": "selftest", "version": "1.0"},
            },
        )

    def call(self, tool, args=None, timeout=30):
        resp = self.request("tools/call", {"name": tool, "arguments": args or {}}, timeout)
        result = resp.get("result") or {}
        text = (result.get("content") or [{}])[0].get("text", "")
        try:
            payload = json.loads(text)
        except Exception:
            payload = text
        return result.get("isError", False), payload

    def close(self):
        try:
            self.proc.terminate()
            self.proc.wait(timeout=5)
        except Exception:
            self.proc.kill()


def main():
    home = tempfile.mkdtemp(prefix="agent-bus-selftest-")
    port = free_port()
    base_env = dict(os.environ)
    base_env.update({"AGENT_BUS_HOME": home, "AGENT_BUS_PORT": str(port), "AGENT_BUS_NOTIFY": "0"})

    print("临时数据目录：%s" % home)
    print("测试端口：%d" % port)

    daemon = subprocess.Popen(
        [sys.executable, DAEMON],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
        cwd=HERE,
        env=base_env,
    )

    proc_a = proc_b = None
    try:
        for _ in range(40):
            if health(port):
                break
            time.sleep(0.2)
        check("总线服务启动成功", health(port))

        # 两个独立进程，模拟 Trae 和 Cursor 两个 IDE 窗口
        env_a = dict(base_env, AGENT_BUS_AGENT="trae-main", AGENT_BUS_CLIENT="trae")
        env_b = dict(base_env, AGENT_BUS_AGENT="cursor-worker", AGENT_BUS_CLIENT="cursor")
        proc_a, proc_b = McpProc(env_a), McpProc(env_b)

        info = proc_a.initialize().get("result") or {}
        check("MCP initialize 正常", info.get("serverInfo", {}).get("name") == "agent-bus")
        check("MCP 服务带有使用说明", bool(info.get("instructions")))

        tools = (proc_a.request("tools/list").get("result") or {}).get("tools") or []
        names = sorted(t["name"] for t in tools)
        check("tools/list 返回 6 个工具", len(names) == 6, str(names))
        check(
            "工具集合完整",
            names
            == [
                "agent_bus_check_inbox",
                "agent_bus_list_agents",
                "agent_bus_reply_task",
                "agent_bus_send_task",
                "agent_bus_task_status",
                "agent_bus_whoami",
            ],
            str(names),
        )

        proc_b.initialize()

        err, who_a = proc_a.call("agent_bus_whoami")
        check("A 注册成功且名字正确", not err and who_a.get("name") == "trae-main", str(who_a))
        err, who_b = proc_b.call("agent_bus_whoami")
        check("B 注册成功且名字正确", not err and who_b.get("name") == "cursor-worker", str(who_b))

        err, agents = proc_a.call("agent_bus_list_agents")
        listed = {a["name"] for a in agents.get("agents", [])} if isinstance(agents, dict) else set()
        check("双方都能看到彼此", {"trae-main", "cursor-worker"} <= listed, str(listed))

        # ---- 异步派发：A 派活 → B 领取 → B 回复 → A 查结果 ----
        err, sent = proc_a.call(
            "agent_bus_send_task",
            {"to": "cursor-worker", "content": "请统计 src 目录下的文件数量，并给出结论", "subject": "统计文件数量"},
        )
        task_id = sent.get("task_ids", [None])[0] if isinstance(sent, dict) else None
        check("A 成功派发任务", not err and bool(task_id), str(sent))

        err, inbox = proc_b.call("agent_bus_check_inbox", {"limit": 5})
        tasks = inbox.get("tasks", []) if isinstance(inbox, dict) else []
        check("B 领取到任务", len(tasks) == 1 and tasks[0]["task_id"] == task_id, str(inbox))
        check(
            "任务内容完整传递",
            bool(tasks) and "统计 src 目录" in (tasks[0].get("content") or ""),
            str(tasks[:1]),
        )
        check("发起方信息正确", bool(tasks) and tasks[0].get("from") == "trae-main")

        err, inbox_again = proc_b.call("agent_bus_check_inbox")
        check("已领取的任务不会重复返回", not err and inbox_again.get("count") == 0, str(inbox_again))

        err, replied = proc_b.call(
            "agent_bus_reply_task",
            {"task_id": task_id, "content": "共 42 个文件，其中 30 个 Python 脚本"},
        )
        check("B 回复成功", not err and replied.get("status") == "done", str(replied))

        err, status = proc_a.call("agent_bus_task_status", {"task_id": task_id, "wait_seconds": 5})
        check(
            "A 查询到任务已完成且拿到结果",
            not err and status.get("status") == "done" and "42 个文件" in (status.get("reply") or ""),
            str(status),
        )

        err, inbox_a = proc_a.call("agent_bus_check_inbox")
        replies = [t for t in inbox_a.get("tasks", []) if t.get("kind") == "reply"]
        check("A 收件箱收到回复消息", len(replies) == 1, str(inbox_a))
        check(
            "回复内容一致",
            bool(replies) and "42 个文件" in (replies[0].get("content") or ""),
            str(replies[:1]),
        )

        # ---- 同步等待：A 阻塞等 B 回复 ----
        holder = {}

        def blocking_send():
            try:
                holder["result"] = proc_a.call(
                    "agent_bus_send_task",
                    {
                        "to": "cursor-worker",
                        "content": "同步问题：现在几点？请直接回答",
                        "subject": "同步调用测试",
                        "wait_seconds": 15,
                    },
                    timeout=30,
                )
            except Exception as exc:  # noqa: BLE001
                holder["error"] = repr(exc)

        thread = threading.Thread(target=blocking_send)
        thread.start()
        time.sleep(1.0)

        err, inbox2 = proc_b.call("agent_bus_check_inbox", {"wait_seconds": 8})
        tasks2 = inbox2.get("tasks", []) if isinstance(inbox2, dict) else []
        check("B 通过长轮询收到同步任务", len(tasks2) == 1, str(inbox2))
        if tasks2:
            proc_b.call(
                "agent_bus_reply_task",
                {"task_id": tasks2[0]["task_id"], "content": "现在是上午 10 点"},
            )
        thread.join(timeout=30)

        err, sync = holder.get("result", (True, holder.get("error")))
        check(
            "A 的同步调用直接拿到 B 的回复",
            not err and sync.get("status") == "done" and "10 点" in str(sync.get("reply")),
            str(sync),
        )

        # ---- 千问办公场景：只用 HTTP（URL + Header）接入 ----
        status, _, text = mcp_http(
            port,
            {
                "jsonrpc": "2.0",
                "id": 1,
                "method": "initialize",
                "params": {
                    "protocolVersion": "2025-03-26",
                    "capabilities": {},
                    "clientInfo": {"name": "qwenwork", "version": "1"},
                },
            },
            agent="qwenwork",
            client="qwen",
        )
        init_http = json.loads(text).get("result") or {}
        check(
            "HTTP 客户端 initialize 成功",
            status == 200 and init_http.get("serverInfo", {}).get("name") == "agent-bus",
            text[:200],
        )

        status, _, _ = mcp_http(
            port, {"jsonrpc": "2.0", "method": "notifications/initialized"}, agent="qwenwork"
        )
        check("通知消息返回 202", status == 202, str(status))

        err, who_http = http_tool(port, "agent_bus_whoami")
        check("HTTP 身份按 Header 识别", not err and who_http.get("name") == "qwenwork", str(who_http))

        err, agents_http = http_tool(port, "agent_bus_list_agents")
        names_http = (
            {a["name"] for a in agents_http.get("agents", [])}
            if isinstance(agents_http, dict)
            else set()
        )
        check("HTTP 侧能看到 stdio 侧 agent", {"trae-main", "qwenwork"} <= names_http, str(names_http))

        err, sent_http = http_tool(
            port,
            "agent_bus_send_task",
            {"to": "trae-main", "content": "帮我汇总本周会议，并发一封邮件", "subject": "周会汇总"},
        )
        http_task_id = (sent_http.get("task_ids") or [None])[0]
        check("HTTP 侧成功派发任务", not err and bool(http_task_id), str(sent_http))

        err, inbox_a2 = proc_a.call("agent_bus_check_inbox")
        got = [t for t in inbox_a2.get("tasks", []) if t.get("task_id") == http_task_id]
        check("stdio 侧收到 HTTP 侧的任务", len(got) == 1, str(inbox_a2))
        proc_a.call(
            "agent_bus_reply_task",
            {"task_id": http_task_id, "content": "已汇总 3 场会议，邮件已发出"},
        )

        err, status_http = http_tool(
            port, "agent_bus_task_status", {"task_id": http_task_id, "wait_seconds": 5}
        )
        check(
            "HTTP 侧取回 stdio 侧的结果",
            not err
            and status_http.get("status") == "done"
            and "邮件已发出" in (status_http.get("reply") or ""),
            str(status_http),
        )

        status, ctype, text = mcp_http(
            port,
            {"jsonrpc": "2.0", "id": 9, "method": "ping"},
            agent="qwenwork",
            accept="text/event-stream",
        )
        check(
            "只接受 SSE 的客户端也能拿到响应",
            status == 200 and "text/event-stream" in ctype and '"result"' in text,
            ctype + " " + text[:120],
        )

        # ---- 实时推送 / 消息台 / 自动执行 worker ----
        token = open(os.path.join(home, "token"), encoding="utf-8").read().strip()

        events = []
        stream = start_sse_reader(port, token, events)
        time.sleep(0.6)
        http_tool(
            port,
            "agent_bus_send_task",
            {"to": "trae-main", "content": "SSE 实时推送验证", "subject": "SSE 测试"},
        )
        time.sleep(1.5)
        stream.close()
        joined = "\n".join(events)
        check(
            "SSE 事件流实时推送新任务",
            '"action": "new"' in joined and "SSE 实时推送验证" in joined,
            joined[:300],
        )

        status, page = http_get(port, "/console")
        check(
            "消息台页面可访问且已注入 token",
            status == 200 and "实时消息台" in page and token[:8] in page,
        )

        with open(os.path.join(home, "workers.json"), "w", encoding="utf-8") as f:
            json.dump(
                {
                    "workers": [
                        {
                            "name": "demo-echo",
                            "command": sys.executable,
                            "args": ["-c", "import sys; print('echo: ' + sys.stdin.read())"],
                            "timeout": 30,
                            "auto": True,
                        }
                    ]
                },
                f,
                ensure_ascii=False,
            )

        err, sent_worker = http_tool(
            port,
            "agent_bus_send_task",
            {"to": "demo-echo", "content": "ping-123", "subject": "worker 测试"},
        )
        worker_task = (sent_worker.get("task_ids") or [None])[0]
        check("可以给自动执行 worker 派任务", not err and bool(worker_task), str(sent_worker))

        err, worker_status = http_tool(
            port, "agent_bus_task_status", {"task_id": worker_task, "wait_seconds": 20}
        )
        check(
            "worker 自动执行并回传结果",
            not err
            and worker_status.get("status") == "done"
            and "echo: ping-123" in (worker_status.get("reply") or ""),
            str(worker_status),
        )

        # ---- 异常场景 ----
        err, bad = proc_a.call("agent_bus_send_task", {"to": "not-exist", "content": "测试"})
        check("发送给不存在的 agent 会报错", err and "不存在" in str(bad), str(bad))

        err, bad2 = proc_a.call("agent_bus_send_task", {"to": "cursor-worker"})
        check("缺少 content 会报错", err, str(bad2))

        err, bad3 = proc_a.call("agent_bus_reply_task", {"task_id": task_id, "content": "重复回复"})
        check("重复回复同一任务会报错", err, str(bad3))

        err, missing = proc_a.call("agent_bus_task_status", {"task_id": "no-such-task"})
        check("查询不存在的任务会报错", err and "不存在" in str(missing), str(missing))

    finally:
        for proc in (proc_a, proc_b):
            if proc:
                proc.close()
        try:
            token = open(os.path.join(home, "token"), encoding="utf-8").read().strip()
            req = urllib.request.Request(
                "http://127.0.0.1:%d/api/shutdown" % port,
                data=b"{}",
                headers={"X-Agent-Bus-Token": token, "Content-Type": "application/json"},
                method="POST",
            )
            urllib.request.urlopen(req, timeout=3).read()
        except Exception:
            daemon.terminate()
        try:
            daemon.wait(timeout=5)
        except Exception:
            daemon.kill()
        shutil.rmtree(home, ignore_errors=True)

    print("-" * 60)
    print("通过 %d 项，失败 %d 项" % (passed, failed))
    print("ALL PASSED" if failed == 0 else "SOME CHECKS FAILED")
    return 0 if failed == 0 else 1


if __name__ == "__main__":
    sys.exit(main())
