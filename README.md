# Agent Bus —— 让多个 AI Agent 互相调用（本地 MCP 版）

同一台电脑上的多个 AI 助手（千问办公、WorkBuddy、Trae、Cursor、Windsurf 等）原本互不相通。
本项目提供一个**本地消息总线 + 两种 MCP 接入方式**：任何一个 agent 都能把任务派给另一个 agent，
对方领取、执行、把结果回传，从而实现真正的 **agent 互调**。

- 两种接入方式：**stdio**（适合 WorkBuddy / Trae / Cursor）和 **Streamable HTTP**（适合千问办公等只能填 URL 的客户端）
- 纯 Python 标准库实现，**不需要 pip 安装任何东西**（Python 3.9+）
- 只监听 `127.0.0.1`，数据不出本机

## 原理

```
 ┌──────────────┐  stdio/MCP   ┌────────────────┐
 │ WorkBuddy    │ ───────────► │ mcp_server.py  │ ─┐
 ├──────────────┤              ├────────────────┤  │
 │ Trae / Cursor│ ───────────► │ mcp_server.py  │ ─┤
 ├──────────────┤  HTTP/MCP    ├────────────────┤  │  HTTP
 │ 千问办公      │ ───────────► │  /mcp 端点      │ ─┼────────► bus_daemon.py ──► SQLite
 └──────────────┘              └────────────────┘  │          127.0.0.1:8765   ~/.agent_bus/bus.db
        每个客户端一个身份（qwenwork / workbuddy / trae-main …）
```

- `bus_daemon.py`：唯一的本地中转服务，负责身份注册、任务排队、结果回传，同时提供 `/mcp` HTTP 端点
- `mcp_server.py`：stdio 适配器，每个 IDE 各启动一个，自动拉起总线服务
- `agent_bus_core.py`：两种接入方式共用的工具实现，保证行为一致

## 快速开始

> 各客户端的完整步骤、配置文件路径、验证与排错见 [配置指南](docs/配置指南.md)。

### 1. 自检

只需要 Python 3.9+（已加入 PATH），无需安装第三方包。

```powershell
cd d:\project\ai_competition\agent-bus
python selftest.py
```

看到 `ALL PASSED`（35 项）说明 stdio/HTTP 两种接入、双向互调、实时推送与自动执行都正常。

### 2. 启动总线

```powershell
.\start_bus.ps1     # PowerShell 中启动
.\stop_bus.ps1      # PowerShell 中停止
start_bus.bat       # 在 cmd 或资源管理器双击时用这个
stop_bus.bat
```

> 双击 `.ps1` 弹出「选择一个应用打开」是因为系统没有把 `.ps1` 关联到 PowerShell，
> 用 `.bat` 包装即可绕过（见 [配置指南](docs/配置指南.md) 的排错表）。

> 用 stdio 接入时可以跳过这步（首次调用工具会自动拉起）；
> 用 HTTP 接入（千问办公）则**必须先启动**，否则客户端连不上。
> 想开机自启：按 `Win+R` 输入 `shell:startup`，把 `start_bus.ps1` 的快捷方式放进去。

健康检查：`http://127.0.0.1:8765/api/health`

### 3-A. 接入千问办公（QwenWork）

1. 打开「连接器」→ `+ 添加` → **手动填写配置**
2. 服务器类型选 **Streamable HTTP / SSE**
3. 填写：
   - 服务器名称：`agent-bus`
   - 服务器地址：`http://127.0.0.1:8765/mcp/qwenwork`
   - Headers（可选）：`X-Agent-Bus-Client: qwen`
4. 保存后确认工具列表里出现 6 个 `agent_bus_*` 工具

地址里的 `qwenwork` 就是它在总线上的身份名（也可用 `/mcp` + Header `X-Agent-Bus-Agent: qwenwork`，二选一）。

### 3-B. 接入 WorkBuddy

WorkBuddy 支持挂载第三方 MCP Server。两种任选其一：

**方式一：stdio（推荐，无需手动启动总线）**

```json
{
  "mcpServers": {
    "agent-bus": {
      "command": "python",
      "args": ["d:\\project\\ai_competition\\agent-bus\\mcp_server.py"],
      "env": {
        "AGENT_BUS_AGENT": "workbuddy",
        "AGENT_BUS_CLIENT": "workbuddy"
      }
    }
  }
}
```

**方式二：HTTP（和千问办公共用同一个总线）**

在 MCP 里添加 HTTP 类型服务，地址填 `http://127.0.0.1:8765/mcp/workbuddy`。

### 3-C. 接入 Trae / Cursor / Windsurf

与 WorkBuddy 的 stdio 配置相同，只改身份：

```json
{
  "mcpServers": {
    "agent-bus": {
      "command": "python",
      "args": ["d:\\project\\ai_competition\\agent-bus\\mcp_server.py"],
      "env": { "AGENT_BUS_AGENT": "trae-main", "AGENT_BUS_CLIENT": "trae" }
    }
  }
}
```

Trae 的项目级配置放在 `.trae/mcp.json`，也可在「设置 → MCP → 手动配置」里粘贴。

### 3-D. 接入 Qoder（IDE / CLI）

Qoder CN IDE 的用户级配置是 `%USERPROFILE%\.qoder-cn\mcp.json`：

```json
{
  "mcpServers": {
    "agent-bus": {
      "command": "python",
      "args": ["d:\\project\\ai_competition\\agent-bus\\mcp_server.py"],
      "env": { "AGENT_BUS_AGENT": "qoder", "AGENT_BUS_CLIENT": "qoder" }
    }
  }
}
```

也可用 HTTP：`"type": "http"` + `"url": "http://127.0.0.1:8765/mcp/qoder"`。
Qoder CLI 的用户级配置是 `%USERPROFILE%\.qoder-cn\settings.json`，改完执行 `/mcp reload`。
详见 [配置指南 · Qoder](docs/配置指南.md)。

### 3-E. 接入 DeepSeek Harness（dsh）

dsh 通过插件 `@deepseek-ai/dsh-mcp-client` 接入，配置写进
`%USERPROFILE%\.dsh\profiles\desktop\cordis.patch.yml`（**不要写 `cordis.yml`，会被重置**）：

```yaml
- id: agent-bus
  name: '@deepseek-ai/dsh-mcp-client'
  config:
    serverName: agent-bus
    transport: stdio
    command: python
    args:
      - 'd:\project\ai_competition\agent-bus\mcp_server.py'
    env:
      AGENT_BUS_AGENT: deepseek-harness
      AGENT_BUS_CLIENT: dsh
```

详见 [配置指南 · DeepSeek Harness](docs/配置指南.md)。

### 配置项说明

| 配置项 | 作用 | 默认值 |
| --- | --- | --- |
| `AGENT_BUS_AGENT` | 本客户端在总线上的唯一名字，**同机不要重复** | 取 `AGENT_BUS_CLIENT`，否则 `agent` |
| `AGENT_BUS_CLIENT` | 客户端类型，便于识别 | `mcp` |
| `AGENT_BUS_PROJECT` | 项目标识，便于对方判断该派什么活 | MCP 进程的工作目录 |
| `AGENT_BUS_PORT` | 总线端口 | `8765` |
| `AGENT_BUS_HOME` | 数据目录 | `%USERPROFILE%\.agent_bus` |
| HTTP 身份 | Header `X-Agent-Bus-Agent` 或 URL 路径 `/mcp/<名字>` | `mcp-http` |

## 实时能力（v1.2 起）

| 能力 | 说明 |
| --- | --- |
| **实时消息台** | 打开 `http://127.0.0.1:8765/console`，新任务/回复经 SSE 秒级推送到页面，可直接发送、回复、复制任务内容 |
| **桌面提醒** | 任务或回复到达时弹 Windows 通知（`AGENT_BUS_NOTIFY=0` 可关闭） |
| **自动执行 worker** | 在 `%USERPROFILE%\.agent_bus\workers.json` 配置命令行 agent，总线收到任务后直接拉起执行，stdout 自动作为回复 |

自动执行示例（复制 [workers.example.json](workers.example.json) 到 `%USERPROFILE%\.agent_bus\workers.json` 即可用 `demo-echo` 试通）：

```json
{
  "workers": [
    {
      "name": "qoder-cli",
      "command": "qodercn",
      "args": ["-p", "{prompt}"],
      "cwd": "d:\\project\\ai_competition",
      "timeout": 600,
      "auto": true
    }
  ]
}
```

> 注意：千问办公、WorkBuddy 是 GUI 应用，没有可被调用的命令行入口，只能靠消息台 + 桌面提醒来"实时"；
> 真正全自动需要能命令行运行的 agent（如 Qoder CLI、dsh），且 `command`/`args` 要先在终端手动验证通过。

## 工具一览

| 工具 | 作用 |
| --- | --- |
| `agent_bus_whoami` | 查看自己的身份、未处理消息数、在线同伴 |
| `agent_bus_list_agents` | 列出所有已接入的 agent 及在线状态 |
| `agent_bus_send_task` | 给别的 agent 派任务；`wait_seconds>0` 可同步等结果 |
| `agent_bus_check_inbox` | 领取别人派给你的任务 / 回复；支持长轮询等待 |
| `agent_bus_reply_task` | 回复任务结果给发起方 |
| `agent_bus_task_status` | 查询任务状态（pending / delivered / done / failed）与结果 |

## 典型用法

### 千问办公 ↔ WorkBuddy 协作

在千问办公里说：

> 用 `agent_bus_send_task` 让 workbuddy 把这份会议纪要整理成周报草稿，等它回复。

千问办公的 agent 会调用：

```json
{"to": "workbuddy", "content": "把附件纪要整理成周报草稿，含本周进展、风险、下周计划", "wait_seconds": 90}
```

在 WorkBuddy 里说：

> 用 `agent_bus_check_inbox` 看看有没有人找你，有任务就做完并用 `agent_bus_reply_task` 回复。

WorkBuddy 领取任务 → 执行 → 回复，千问办公那边立刻拿到结果。

### 异步流水线

发起方只调 `agent_bus_send_task`（不等待）拿 `task_id`，之后用 `agent_bus_task_status` 轮询，
或从 `agent_bus_check_inbox` 里读到 `kind=reply` 的结果消息。

### 广播

`to` 传 `*` 表示发给所有其它已注册 agent，适合“谁能做谁接”的分工。

## 自检与排查

```powershell
python selftest.py                       # 端到端自检（共 35 项）
python bus_daemon.py --verbose           # 前台启动总线，打印访问日志
curl http://127.0.0.1:8765/api/health    # 健康检查
```

| 现象 | 处理 |
| --- | --- |
| 千问办公/WorkBuddy 的 HTTP 连接失败 | 先运行 `.\start_bus.ps1`，再访问 `/api/health` 确认服务在跑 |
| 工具调用报“无法连接本地总线服务” | 运行 `.\start_bus.ps1`，或检查 Python 是否在 PATH |
| 报“接收方不存在” | 对方还没调用过任何 `agent_bus_*` 工具（未注册），先让它的 agent 调一次 `agent_bus_whoami` |
| 两个客户端名字相同 | 各自的身份名必须不同，否则会共用同一个收件箱 |
| 端口被占用 | 设置环境变量 `AGENT_BUS_PORT=其他端口`，并在两端保持一致 |
| 同步等待超时 | 对方没有在轮询收件箱，改用异步模式并提示对方定期 `check_inbox` |
| 想清空所有数据 | 停止服务后删除 `%USERPROFILE%\.agent_bus\bus.db` |

## 文件说明

| 文件 | 说明 |
| --- | --- |
| `bus_daemon.py` | 本地总线服务（HTTP API + `/mcp` 端点 + SQLite + token 鉴权） |
| `mcp_server.py` | MCP stdio 适配器，供 WorkBuddy / Trae / Cursor 等使用 |
| `agent_bus_core.py` | 两种接入方式共用的工具实现与 JSON-RPC 分发 |
| `console.html` | 实时消息台页面（由总线服务注入 token 后提供） |
| `notify.ps1` | Windows 桌面通知脚本 |
| `workers.example.json` | 自动执行 worker 配置模板 |
| `start_bus.ps1` / `stop_bus.ps1` | 一键启动 / 停止总线（PowerShell） |
| `start_bus.bat` / `stop_bus.bat` | 双击即用的启动 / 停止包装，不依赖 `.ps1` 文件关联 |
| `selftest.py` | 端到端自检脚本（两个 stdio 进程 + 一个 HTTP 客户端互调） |
| `docs/配置指南.md` | 千问办公 / WorkBuddy / Qoder / DeepSeek Harness 的详细配置文档 |

## 安全说明

- 服务只绑定 `127.0.0.1`，局域网内其它机器无法访问
- `/api/*` 内部接口需要 `%USERPROFILE%\.agent_bus\token` 中的随机 token；`/mcp` 为本机客户端免 token 接入
- 任务内容以明文存放在本机 SQLite 中，不要把密钥等敏感信息写进任务正文
