# AsyncAgentSystem — 详细设计文档

> **版本**: 1.0.0 | **日期**: 2026-08-11 | **作者**: Agent 开发团队

---

## 目录

1. [系统概述](#1-系统概述)
2. [总体架构设计](#2-总体架构设计)
3. [分层架构详解](#3-分层架构详解)
   - [3.1 API 接入层](#31-api-接入层)
   - [3.2 任务队列层](#32-任务队列层)
   - [3.3 Worker 执行层](#33-worker-执行层)
   - [3.4 编排层 (Supervisor)](#34-编排层-supervisor)
   - [3.5 能力层 (Agent 子图)](#35-能力层-agent-子图)
   - [3.6 MCP 工具协议层](#36-mcp-工具协议层)
   - [3.7 基础设施层](#37-基础设施层)
4. [核心模块设计](#4-核心模块设计)
   - [4.1 状态管理 (State)](#41-状态管理-state)
   - [4.2 动态路由 (Router)](#42-动态路由-router)
   - [4.3 ReAct Loop 子图模板](#43-react-loop-子图模板)
   - [4.4 Checkpoint 检查点](#44-checkpoint-检查点)
   - [4.5 长期记忆 (ChromaDB)](#45-长期记忆-chromadb)
   - [4.6 HITL 人机协作](#46-hitl-人机协作)
   - [4.7 自动降级与熔断](#47-自动降级与熔断)
   - [4.8 超时保护机制](#48-超时保护机制)
5. [数据流转设计](#5-数据流转设计)
   - [5.1 单任务完整生命周期](#51-单任务完整生命周期)
   - [5.2 消息格式规范](#52-消息格式规范)
   - [5.3 状态转换图](#53-状态转换图)
   - [5.4 单用户全链路遍历详解](#54-单用户全链路遍历详解)
     - [5.4.1 场景定义与输入](#541-场景定义与输入)
     - [5.4.2 阶段一：API 接入层 — 请求接收与限流校验](#542-阶段一api-接入层--请求接收与限流校验)
     - [5.4.3 阶段二：任务队列层 — 消息入队与状态初始化](#543-阶段二任务队列层--消息入队与状态初始化)
     - [5.4.4 阶段三：Worker 执行层 — 任务出队与并发控制](#544-阶段三worker-执行层--任务出队与并发控制)
     - [5.4.5 阶段四：编排层 Supervisor 主图 — 迭代路由与子图调度](#545-阶段四编排层-supervisor-主图--迭代路由与子图调度)
     - [5.4.6 阶段五：子图 Agent 执行 — ReAct Loop 内部数据流](#546-阶段五子图-agent-执行--react-loop-内部数据流)
     - [5.4.7 阶段六：MCP 工具层 — 工具调用与返回](#547-阶段六mcp-工具层--工具调用与返回)
     - [5.4.8 阶段七：HITL 审批 — 中断与恢复](#548-阶段七hitl-审批--中断与恢复)
     - [5.4.9 阶段八：Checkpoint 持久化 — 状态快照与恢复](#549-阶段八checkpoint-持久化--状态快照与恢复)
     - [5.4.10 阶段九：长期记忆写入 — ChromaDB 语义存储](#5410-阶段九长期记忆写入--chromadb-语义存储)
     - [5.4.11 阶段十：结果回写与用户查询](#5411-阶段十结果回写与用户查询)
     - [5.4.12 全链路数据快照对照表](#5412-全链路数据快照对照表)
6. [并发场景实例分析](#6-并发场景实例分析)
   - [6.1 场景设定](#61-场景设定)
   - [6.2 三用户并发时序图](#62-三用户并发时序图)
   - [6.3 各模块详细处理过程](#63-各模块详细处理过程)
7. [安全与容错设计](#7-安全与容错设计)
8. [部署架构](#8-部署架构)

---

## 1. 系统概述

### 1.1 系统定位

AsyncAgentSystem 是一个面向 50 人异步并发的**多 Agent 协作智能体系统**，基于 LangGraph 图编排框架构建，部署于本地硬件环境（64GB RAM，12GB VRAM），使用 Ollama 本地推理 qwen2.5:9b 量化模型。

### 1.2 核心能力

| 能力 | Agent 名称 | 功能说明 |
|------|-----------|---------|
| **代码生成** | CodeGen Agent | 根据需求描述生成高质量代码，包含错误处理，可执行验证 |
| **代码审查** | Review Agent | 多维度审查（正确性/安全/性能/风格/测试覆盖），生成结构化报告 |
| **测试生成** | TestGen Agent | 分析代码逻辑和边界条件，生成 pytest 测试用例并沙箱执行验证 |
| **报告分析** | Report Agent | 分析测试执行结果，根因分析，输出可操作的改进建议 |

### 1.3 技术栈

| 层级 | 技术选型 |
|------|---------|
| API 框架 | FastAPI + Uvicorn + slowapi (限流) |
| 任务队列 | Redis Streams (消费者组模式) |
| 图编排 | LangGraph (StateGraph + Checkpointer) |
| LLM 推理 | Ollama + qwen2.5:9b (量化) |
| 工具协议 | MCP (Model Context Protocol)，SSE/stdio 传输 |
| 检查点 | PostgreSQL 16 (生产) / SQLite (开发降级) |
| 长期记忆 | ChromaDB (向量存储 + 语义检索) |
| 并发控制 | asyncio.Semaphore(2) |
| 容器化 | Docker Compose |

---

## 2. 总体架构设计

### 2.1 分层架构图

```mermaid
graph TB
    subgraph External["👤 外部用户 (50并发)"]
        U1[用户A]
        U2[用户B]
        U50[用户...]
    end

    subgraph API_Layer["🔌 API 接入层"]
        API[FastAPI Server<br/>Rate Limit: 50 req/s]
        Routes["路由:<br/>POST /api/tasks<br/>GET /api/tasks/{id}<br/>GET/POST /api/approvals"]
        Health["/health 健康检查"]
    end

    subgraph Queue_Layer["📨 任务队列层"]
        Redis[(Redis Streams<br/>agent:task:stream)]
        CG[消费者组<br/>agent-workers]
        Status[(任务状态<br/>Redis Hash<br/>task:{id})]
    end

    subgraph Worker_Layer["⚙️ Worker 执行层"]
        Pool[Worker Pool]
        W1[Worker-0]
        W2[Worker-1]
        Sem[全局 Semaphore(2)<br/>12GB VRAM 限制]
        Reclaim[超时任务回收器<br/>每30秒检查]
    end

    subgraph Orchestration["🧠 编排层 - Supervisor 主图"]
        direction TB
        RouterNode[Router Node<br/>LLM 动态路由决策]
        RouterNode -->|条件边| C1[CodeGen]
        RouterNode -->|条件边| C2[Review]
        RouterNode -->|条件边| C3[TestGen]
        RouterNode -->|条件边| C4[Report]
        RouterNode -->|条件边| C5[Finish]
        C1 & C2 & C3 & C4 -->|循环| RouterNode
        C5 --> EndNode((END))
    end

    subgraph Agents["🤖 能力层 - Agent 子图"]
        subgraph SG1["CodeGen SubGraph"]
            A1[Agent Node<br/>LLM推理]
            T1[Tool Executor<br/>MCP调用]
            A1 -->|tool_calls| T1
            T1 -->|结果| A1
        end
        subgraph SG2["Review SubGraph"]
            A2[Agent Node]
            T2[Tool Executor]
            A2 -->|tool_calls| T2
            T2 -->|结果| A2
        end
        subgraph SG3["TestGen SubGraph"]
            A3[Agent Node]
            T3[Tool Executor]
            A3 -->|tool_calls| T3
            T3 -->|结果| A3
        end
        subgraph SG4["Report SubGraph"]
            A4[Agent Node]
            T4[Tool Executor]
            A4 -->|tool_calls| T4
            T4 -->|结果| A4
        end
    end

    subgraph MCP["🔧 MCP 协议层"]
        Client[MCP Client<br/>统一工具入口]
        FS[FileSystem<br/>文件读写]
        AST[AST Parser<br/>代码解析]
        SB[Docker Sandbox<br/>安全执行]
        Vec[Vector Search<br/>语义检索]
        Client --- FS & AST & SB & Vec
    end

    subgraph HITL_Layer["✋ HITL 人机协作层"]
        Approval[审批管理器]
        Interrupt[LangGraph interrupt()]
        Resume[Command resume]
    end

    subgraph Infra["🏗️ 基础设施层"]
        Ollama[Ollama<br/>qwen2.5:9b]
        PG[(PostgreSQL<br/>Checkpointer)]
        Chroma[(ChromaDB<br/>长期记忆)]
    end

    U1 & U2 & U50 --> API
    API --> Redis
    Redis --> Pool
    Pool --> W1 & W2
    W1 & W2 -.->|获取信号量| Sem
    W1 & W2 --> RouterNode
    RouterNode --> SG1 & SG2 & SG3 & SG4
    SG1 & SG2 & SG3 & SG4 --> Client
    Client --> FS & AST & SB & Vec
    T1 & T2 & T3 & T4 -.->|高风险操作| Approval
    Approval --> Interrupt
    Interrupt -.->|暂停| Resume
    RouterNode --> PG
    RouterNode --> Chroma
    A1 & A2 & A3 & A4 --> Ollama

    style API_Layer fill:#e1f5fe,stroke:#0288d1
    style Queue_Layer fill:#fff3e0,stroke:#f57c00
    style Worker_Layer fill:#fce4ec,stroke:#c2185b
    style Orchestration fill:#e8f5e9,stroke:#388e3c
    style Agents fill:#f3e5f5,stroke:#7b1fa2
    style MCP fill:#fff9c4,stroke:#fbc02d
    style HITL_Layer fill:#ffebee,stroke:#d32f2f
    style Infra fill:#eceff1,stroke:#546e7a
```

### 2.2 架构核心原则

```
┌──────────────────────────────────────────────────────────────┐
│                    六大设计原则                                │
├──────────────────────────────────────────────────────────────┤
│ 1. 分层解耦    │ 每层独立部署、独立扩缩容、故障隔离           │
│ 2. 异步优先    │ 全链路 async/await，非阻塞 I/O              │
│ 3. 状态持久    │ 每步自动 checkpoint，支持中断恢复            │
│ 4. 安全审批    │ 高风险操作需人工确认，超时自动拒绝           │
│ 5. 优雅降级    │ 熔断+重试+fallback，单点故障不影响整体       │
│ 6. 资源适配    │ Semaphore 限制并发，匹配 12GB 显存           │
└──────────────────────────────────────────────────────────────┘
```

---

## 3. 分层架构详解

### 3.1 API 接入层

**文件**: `src/api/main.py`

```
FastAPI Application (Uvicorn, port 8000)
├── 中间件链
│   ├── slowapi RateLimiter    ← 50 req/s 全局限流
│   ├── CORSMiddleware          ← 跨域支持
│   └── 异常处理器              ← RateLimitExceeded → 429
├── 业务路由
│   ├── POST /api/tasks         ← 异步任务提交
│   ├── POST /api/tasks/sync    ← 同步执行（降级用，10 req/s）
│   ├── GET  /api/tasks/{id}    ← 任务状态/结果查询
│   ├── GET  /api/approvals     ← 待审批列表
│   ├── POST /api/approvals     ← 审批操作 (approve/reject)
│   └── GET  /api/status/system ← 系统状态
├── MCP Server 挂载
│   └── /mcp/*                  ← MCP 标准协议接口
└── 生命周期
    ├── startup:  连接 Redis, 初始化日志
    └── shutdown: 断开 Redis
```

**并发保障**:
- `slowapi` 以客户端 IP 为 key，限制每个 IP 50 req/s
- 异步任务提交立即返回 `task_id`（非阻塞）
- Redis Streams 缓冲峰值流量

### 3.2 任务队列层

**文件**: `src/queue/redis_streams.py`

```
Redis Streams 架构
═══════════════════════════════════════════

Stream: agent:task:stream
┌─────────────────────────────────────────┐
│ Message ID  │ Task Data                 │
├─────────────────────────────────────────┤
│ 1680...-0   │ {task_id, type, desc...}  │
│ 1680...-1   │ {task_id, type, desc...}  │
│ 1680...-2   │ {task_id, type, desc...}  │
│ ...         │ ...                       │
└─────────────────────────────────────────┘
         │
         ▼ Consumer Group: agent-workers
┌────────────────────┬────────────────────┐
│ Consumer: worker-0 │ Consumer: worker-1 │
│ (XREADGROUP > )    │ (XREADGROUP > )    │
└────────────────────┴────────────────────┘

任务状态 (Redis Hash)
─────────────────────
Key: task:{task_id}
Fields: status, result, error, created_at, updated_at
TTL: 24 hours
```

**关键机制**:

| 机制 | 实现 | 用途 |
|------|------|------|
| 消息确认 (XACK) | `xack(stream, group, msg_id)` | 任务处理完成后移除 PEL |
| 消息重分配 (XCLAIM) | `xclaim(stream, group, consumer, min_idle, ids)` | 超时未确认的任务重新分配 |
| 消费者组 | `XGROUP CREATE ... MKSTREAM` | 多 Worker 负载均衡 |
| 流长度限制 | `MAXLEN ~ 10000` | 防止内存溢出 |

### 3.3 Worker 执行层

**文件**: `src/worker/pool.py`

```
Worker Pool 结构
═══════════════════════════════════════════

┌─────────────────────────────────────────┐
│            WorkerPool                    │
│  pool_size = 2                          │
│  semaphore = asyncio.Semaphore(2)       │
│  task_timeout = 600s                    │
├─────────────────────────────────────────┤
│  ┌─────────────┐  ┌─────────────┐      │
│  │  Worker-0   │  │  Worker-1   │      │
│  │             │  │             │      │
│  │ while True: │  │ while True: │      │
│  │   task =    │  │   task =    │      │
│  │   dequeue() │  │   dequeue() │      │
│  │   sem.acq() │  │   sem.acq() │      │
│  │   process() │  │   process() │      │
│  │   sem.rel() │  │   sem.rel() │      │
│  │   ack()     │  │   ack()     │      │
│  └─────────────┘  └─────────────┘      │
│                                         │
│  ┌─────────────────────────────┐       │
│  │  Reclaimer (30s interval)   │       │
│  │  claim_pending(120s idle)   │       │
│  │  → re-enqueue timed-out     │       │
│  └─────────────────────────────┘       │
└─────────────────────────────────────────┘
```

**并发流控详解**:
- Worker 数量 = 2，保持两个常驻协程轮询队列
- `asyncio.Semaphore(2)` 确保**同一时刻最多 2 个任务在执行 LLM 推理**
- 第 3 个任务到达时，Worker 可以取出消息但会在 `sem.acquire()` 处阻塞等待
- 2 个并发限制匹配 12GB VRAM（qwen2.5:9b 量化版约需 5-6GB/实例）

### 3.4 编排层 (Supervisor)

**文件**: `src/orchestration/supervisor.py`, `router.py`

```
Supervisor 主图结构
═══════════════════════════════════════════

                    ┌──────────┐
                    │  START   │
                    └────┬─────┘
                         │
                         ▼
                  ┌─────────────┐
                  │ Router Node │  ← LLM 决策: 下一步选谁?
                  │ (动态路由)  │
                  └──┬──┬──┬──┬─┘
                     │  │  │  │
          ┌──────────┘  │  │  └──────────┐
          ▼             ▼  ▼             ▼
    ┌──────────┐ ┌──────────┐ ┌──────────┐ ┌──────┐
    │ CodeGen  │ │  Review  │ │ TestGen  │ │Report│
    │ SubGraph │ │ SubGraph │ │ SubGraph │ │SubGr │
    └────┬─────┘ └────┬─────┘ └────┬─────┘ └──┬───┘
         │            │            │           │
         └────────────┴────────────┴───────────┘
                         │
                         ▼  (条件边: route_to_agent)
                  ┌─────────────┐
                  │   再次进入   │
                  │ Router Node │  ← 迭代路由
                  └──────┬──────┘
                         │
                    ┌────┴─────┐
                    │ route =  │
                    │ "finish" │
                    └────┬─────┘
                         ▼
                  ┌─────────────┐
                  │ Finish Node │  ← 汇总结果，写入记忆
                  └──────┬──────┘
                         │
                         ▼
                      ┌──────┐
                      │ END  │
                      └──────┘
```

**路由决策逻辑** (Router Node):

```
router_node(state) → {current_agent, route_history, step_count}

决策优先级:
  1. step_count >= 20         → force "finish"  (防无限循环)
  2. error_count >= 5         → force "finish"  (连续错误终止)
  3. task_type 明确 + 首步    → direct routing  (仅需单一能力)
  4. 以上都不满足             → LLM 推理决策     (复杂多步骤任务)

LLM Router Prompt 包含:
  - 当前任务描述
  - 已完成的路由历史
  - 上一步执行状态
  → 输出单一 Agent 名称: codegen|review|testgen|report|finish
```

**迭代路由示例**:

```
任务: "生成一个排序函数，审查代码，编写测试，分析报告"
─────────────────────────────────────────────────────────
Step 1: Router → "codegen"    (第一步：生成代码)
Step 2: Router → "review"     (代码写完了，该审查了)
Step 3: Router → "testgen"    (审查通过，生成测试)
Step 4: Router → "report"     (测试跑完，分析报告)
Step 5: Router → "finish"     (全部完成)
```

### 3.5 能力层 (Agent 子图)

**文件**: `src/sub_graphs/base.py`, `codegen.py`, `review.py`, `testgen.py`, `report.py`

#### 3.5.1 ReAct Loop 标准模板

所有 4 个 Agent 子图共享同一套 `BaseSubGraphBuilder` 模板：

```
SubGraph ReAct Loop 内部结构
═══════════════════════════════════════════

                 ┌──────────────┐
      ┌─────────►│ Agent Node   │◄──────────┐
      │          │ (LLM 推理)   │           │
      │          └──────┬───────┘           │
      │                 │                   │
      │        ┌────────┴────────┐          │
      │        │ 输出内容判断    │          │
      │        └────────┬────────┘          │
      │                 │                   │
      │     ┌───────────┼───────────┐       │
      │     │           │           │       │
      │     ▼           ▼           ▼       │
      │ ┌────────┐ ┌────────┐ ┌────────┐   │
      │ │含 FINISH│ │含tool_ │ │无工具  │   │
      │ │  标记  │ │ calls  │ │无FINISH│   │
      │ └───┬────┘ └───┬────┘ └───┬────┘   │
      │     │          │          │        │
      │     ▼          ▼          ▼        │
      │   ┌────┐  ┌──────────┐  ┌──────┐   │
      │   │END │  │Tool Exec │  │重新  │   │
      │   └────┘  │Node      │  │思考  │───┘
      │           └────┬─────┘  └──────┘
      │                │
      │                ▼
      │         ┌─────────────┐
      │         │ MCP Client  │
      │         │ 工具调用    │
      │         └──────┬──────┘
      │                │
      │         ┌──────┴──────┐
      │         │ HITL 检查   │
      │         │ 需要审批?   │
      │         └──────┬──────┘
      │                │
      │         ┌──────┴──────┐
      │         │ 执行工具    │
      │         │ 返回结果    │
      │         └──────┬──────┘
      │                │
      └────────────────┘  (ToolMessage 追加到消息历史)
```

**关键参数**:

| 参数 | 默认值 | 说明 |
|------|--------|------|
| `max_steps` | 5 | ReAct 循环最大步数，防止无限循环 |
| `系统提示词` | 每种 Agent 特有 | 定义 Agent 的角色、任务、工具使用规范 |
| `消息窗口` | 最近 10 条 | 每次 LLM 调用只发送最近 10 条历史，防止上下文溢出 |

#### 3.5.2 四个 Agent 的能力边界

```
┌─────────────────────────────────────────────────────────────┐
│ Agent              │ 专属工具              │ 产出物格式      │
├────────────────────┼───────────────────────┼─────────────────┤
│ CodeGen Agent      │ fs_write_file         │ 代码文件        │
│                    │ fs_read_file          │ + 代码说明      │
│                    │ ast_parse_python      │ + 验证结果      │
│                    │ sandbox_exec_python   │                 │
├────────────────────┼───────────────────────┼─────────────────┤
│ Review Agent       │ fs_read_file          │ 结构化审查报告  │
│                    │ ast_parse_python      │ [critical/high/ │
│                    │ ast_get_function_info │  medium/low]    │
│                    │ vecdb_search          │ + 改进建议      │
├────────────────────┼───────────────────────┼─────────────────┤
│ TestGen Agent      │ fs_read_file          │ pytest 测试文件 │
│                    │ ast_parse_python      │ + 测试报告      │
│                    │ sandbox_run_tests     │ + 覆盖率        │
│                    │ vecdb_search          │                 │
├────────────────────┼───────────────────────┼─────────────────┤
│ Report Agent       │ fs_read_file          │ 分析报告        │
│                    │ vecdb_search          │ + 根因分析      │
│                    │ (sandbox_run_tests)   │ + 改进建议      │
└─────────────────────────────────────────────────────────────┘
```

### 3.6 MCP 工具协议层

**文件**: `src/mcp_layer/client.py`, `tools/*.py`

```
MCP 工具体系
═══════════════════════════════════════════

┌─────────────────────────────────────────┐
│           MCP Client (统一入口)          │
│  execute_tool(name, params) → result    │
│  get_all_tool_definitions() → [defs]    │
│  get_approval_required_tools() → set   │
├─────────────────────────────────────────┤
│                                         │
│  ┌──────────────────┐                   │
│  │ FileSystem Tools │  6 个工具         │
│  │ fs_read_file     │  读取文件         │
│  │ fs_write_file    │  写入文件         │
│  │ fs_list_dir      │  列出目录         │
│  │ fs_search_files  │  搜索文件         │
│  │ fs_delete_file   │  删除文件 🔴审批  │
│  └──────────────────┘                   │
│                                         │
│  ┌──────────────────┐                   │
│  │ AST Tools        │  3 个工具         │
│  │ ast_parse_python │  解析AST结构      │
│  │ ast_get_func_info│  函数签名信息     │
│  │ ast_list_symbols │  列出所有符号     │
│  └──────────────────┘                   │
│                                         │
│  ┌──────────────────┐                   │
│  │ Sandbox Tools    │  3 个工具         │
│  │ sandbox_exec_py  │  执行Python 🔴审批│
│  │ sandbox_exec_sh  │  执行Shell  🔴审批│
│  │ sandbox_run_tests│  运行pytest 🔴审批│
│  └──────────────────┘                   │
│                                         │
│  ┌──────────────────┐                   │
│  │ Vector Search    │  2 个工具         │
│  │ vecdb_search     │  语义搜索         │
│  │ vecdb_index_code │  索引代码段       │
│  └──────────────────┘                   │
└─────────────────────────────────────────┘
  🔴 = requires_approval (需人工审批)
```

**安全边界**:
- 所有文件操作限定在 `sandbox_dir` 内，路径穿越检测
- 沙箱执行可选择 Docker 隔离 (`--network none`, `--memory 512m`, `--cpus 1`)
- 高风险操作标记 `requires_approval: true`，触发 HITL 审批

### 3.7 基础设施层

```
基础设施拓扑
═══════════════════════════════════════════

┌──────────────────────────────────────────────┐
│              宿主机 (64GB RAM)                │
│                                              │
│  ┌─────────────────────┐                    │
│  │   Ollama Service    │  GPU: 12GB VRAM    │
│  │   qwen2.5:9b (主)   │  量化版 ~5-6GB    │
│  │   qwen2.5:3b (降级) │  ~2GB             │
│  └─────────────────────┘                    │
│                                              │
│  ┌──────────┐  ┌──────────┐  ┌──────────┐  │
│  │  Redis   │  │PostgreSQL│  │ ChromaDB │  │
│  │  :6379   │  │  :5432   │  │  (本地)  │  │
│  │ Streams  │  │Checkpoint│  │ 向量存储 │  │
│  └──────────┘  └──────────┘  └──────────┘  │
│                                              │
│  ┌──────────────────────┐                    │
│  │  Python Application  │                    │
│  │  ├── API (8000)      │                    │
│  │  └── Worker Pool x2  │                    │
│  └──────────────────────┘                    │
└──────────────────────────────────────────────┘
```

---

## 4. 核心模块设计

### 4.1 状态管理 (State)

**文件**: `src/orchestration/state.py`

#### 双层状态设计

```
┌──────────────────────────────────────────────────────┐
│                  MainState (主图全局)                  │
├──────────────────────────────────────────────────────┤
│ messages:       [BaseMessage]  ← add_messages reducer │
│ session_id:     str                                    │
│ user_id:        str                                    │
│ task_description: str                                  │
│ task_type:      "codegen|review|testgen|report"       │
│ current_agent:  str                                    │
│ route_history:  [str]         ← 路由轨迹              │
│ final_output:   str                                    │
│ error_count:    int            ← 连续错误计数         │
│ degradation_level: str                                  │
│ pending_approval: bool                                │
│ step_count:     int            ← 全局步数             │
│ max_steps:      int (默认20)                           │
└──────────────────────┬───────────────────────────────┘
                       │ 子图调用时传递
                       ▼
┌──────────────────────────────────────────────────────┐
│                SubGraphState (子图局部)                │
├──────────────────────────────────────────────────────┤
│ messages:       [BaseMessage]  ← 继承主图消息        │
│ sub_task:       str            ← 子任务描述           │
│ steps:          int            ← ReAct 内部步数       │
│ max_steps:      int (默认5)                           │
│ final_output:   str                                    │
│ session_id:     str                                    │
│ task_type:      str                                    │
│ context:        dict           ← 父图传入上下文       │
└──────────────────────────────────────────────────────┘
```

**状态流转规则**:

1. `messages` 使用 `add_messages` reducer，自动追加而非覆盖
2. 子图执行完成后，`final_output` 以 `AIMessage` 形式追加到主图 `messages`
3. 子图 `steps` 独立计数（最多 5 步），主图 `step_count` 独立计数（最多 20 步）

### 4.2 动态路由 (Router)

**文件**: `src/orchestration/router.py`

```
Router 决策流程
═══════════════════════════════════════════

输入: MainState
          │
          ▼
    ┌─────────────┐
    │ 安全检查     │
    │ steps >= 20? │──Yes──► force "finish"
    │ errors >= 5? │──Yes──► force "finish"
    └──────┬──────┘
           │ No
           ▼
    ┌─────────────┐
    │ 快捷路由     │
    │ task_type   │──Yes──► direct route
    │ 明确+首步?  │         to that agent
    └──────┬──────┘
           │ No (复杂场景/后续步骤)
           ▼
    ┌─────────────────┐
    │ LLM Router      │
    │ Prompt = {      │
    │   task,         │
    │   history,      │
    │   current_state │
    │ }               │
    │                  │
    │ 推理 → agent_name│
    └────────┬────────┘
             │
             ▼
    输出: current_agent ∈
      {codegen, review, testgen, report, finish}
```

**路由安全保障**:
- LLM 输出非预期值时默认路由到 `finish`
- 防止同一 Agent 无限循环（`step_count` 递增）
- 错误累积自动终止

### 4.3 ReAct Loop 子图模板

**文件**: `src/sub_graphs/base.py`

```
Agent Node 内部处理流程
═══════════════════════════════════════════

agent_node(state: SubGraphState) → state_update

  1. 检查步数:
     if steps >= max_steps → return (final_output)

  2. 构建消息:
     messages = [
       SystemMessage(prompt),    ← Agent 专属系统提示词
       HumanMessage(sub_task),   ← 子任务描述
       ...history[-10:],         ← 最近 10 条历史
       HumanMessage(可用工具列表)
     ]

  3. LLM 推理:
     response = llm.invoke_with_degradation(messages)
     ↓ 失败 → 指数退避重试 (最多 3 次)
     ↓ 仍然失败 → fallback 模型

  4. 解析输出:
     ┌─ 含 "FINISH" → 提取 final_output, 结束
     ├─ 含 {name, parameters} JSON → 存储 _tool_calls, 进入 Tool Executor
     └─ 其他 → 追加 "请决定下一步" 提示, 继续循环

Tool Executor Node 内部处理流程
═══════════════════════════════════════════

tool_node(state: SubGraphState) → state_update

  1. 提取工具调用:
     从最后一条 AIMessage 中解析 {name, parameters}

  2. 对每个工具调用:
     ├─ 检查 approval_required?
     │   └─ Yes → HITL 审批 (可能触发 interrupt, 暂停整个图)
     ├─ 带熔断保护执行: deg.mcp_call(mcp.execute_tool, name, params)
     └─ 结果封装为 ToolMessage

  3. 返回所有 ToolMessage:
     → 追加到 messages, 回到 Agent Node
```

### 4.4 Checkpoint 检查点

**文件**: `src/checkpoint/postgres_checkpointer.py`

```
Checkpoint 机制
═══════════════════════════════════════════

执行流程:
  Graph.invoke(state, config)
      │
      ▼
  每执行一个节点后:
      自动调用 checkpointer.put(
        thread_id,
        checkpoint_ns,
        checkpoint_id,
        state_snapshot
      )
      │
      ▼
  PostgreSQL 存储:
  ┌─────────────────────────────────┐
  │ checkpoints 表                   │
  │  thread_id        → 会话ID      │
  │  checkpoint_ns    → 命名空间    │
  │  checkpoint_id    → 检查点ID    │
  │  parent_checkpoint_id → 父检查点│
  │  checkpoint (BYTEA) → 序列化状态│
  │  metadata (BYTEA)   → 元数据    │
  └─────────────────────────────────┘

中断恢复:
  config = {"configurable": {"thread_id": session_id}}
  
  # 首次执行
  graph.invoke(state, config)
  → 在某个节点触发 interrupt()
  → 图暂停，状态已持久化
  
  # 人工审批后恢复
  graph.invoke(Command(resume=approval_result), config)
  → 从 checkpoint 恢复状态
  → 继续执行后续节点

降级策略:
  PostgreSQL 不可用 → 自动切换到 SQLite (data/checkpoints.db)
```

### 4.5 长期记忆 (ChromaDB)

**文件**: `src/memory/chroma_manager.py`

```
记忆生命周期
═══════════════════════════════════════════

写入路径:
  Supervisor 子图完成后:
    → await memory.store_session_summary(
        session_id, summary, task_type
      )
    → 存入 ChromaDB collection
    → metadata: {type, session_id, task_type, timestamp}

读取路径:
  Agent 执行前:
    → await memory.get_relevant_experience(
        task_description, n=3
      )
    → 语义检索最相关的历史经验
    → 注入到 Agent 的上下文中

存储结构:
  Collection: agent_memory
  ┌────────────┬──────────────┬────────────────────┐
  │ id (UUID)  │ document     │ metadata            │
  ├────────────┼──────────────┼────────────────────┤
  │ uuid-1     │ [codegen]... │ {type:session_...} │
  │ uuid-2     │ [review]...  │ {type:session_...} │
  │ uuid-3     │ [testgen]... │ {type:session_...} │
  └────────────┴──────────────┴────────────────────┘
  向量维度: 默认 (取决于 embedding 模型)
  距离度量: cosine
```

### 4.6 HITL 人机协作

**文件**: `src/hitl/approval.py`

```
HITL 审批完整流程
═══════════════════════════════════════════

  ┌─────────────────────────────────────────────────────────┐
  │                    Agent 子图执行中                      │
  │                                                         │
  │   Tool Executor 准备调用 sandbox_exec_python            │
  │       │                                                 │
  │       ▼                                                 │
  │   检查: 工具名 ∈ approval_tools?                        │
  │       │ Yes                                             │
  │       ▼                                                 │
  │   HITLManager.request_approval(...)                     │
  │       │                                                 │
  │       ▼                                                 │
  │   ┌──────────────────────────────────────┐              │
  │   │  langgraph.types.interrupt({         │              │
  │   │    type: "hitl_approval",            │              │
  │   │    request_id: "...",                │              │
  │   │    tool_name: "sandbox_exec_python", │              │
  │   │    tool_params: {...},               │              │
  │   │    reason: "需要人工审批",            │              │
  │   │  })                                  │              │
  │   └──────────────────────────────────────┘              │
  │       │                                                 │
  │       ▼  ←─── 图执行暂停，状态持久化到 Checkpoint      │
  │                                                         │
  └────────────────────┬────────────────────────────────────┘
                       │
         ┌─────────────┴─────────────┐
         │                           │
         ▼                           ▼
  ┌──────────────┐          ┌──────────────┐
  │ 人工审批通过  │          │ 人工拒绝/超时 │
  │ Command(     │          │              │
  │  resume={    │          │ 工具调用     │
  │   approved:  │          │ 被跳过       │
  │   true       │          │              │
  │  }           │          │ error 信息   │
  │ )            │          │ 返回 Agent   │
  └──────┬───────┘          └──────┬───────┘
         │                         │
         ▼                         ▼
  ┌──────────────┐          ┌──────────────┐
  │ 继续执行工具 │          │ 记录拒绝日志 │
  │ 返回结果给   │          │ Agent 可重试 │
  │ Agent        │          │ 或切换策略   │
  └──────────────┘          └──────────────┘

审批 API 交互:
  GET  /api/approvals          → 查看待审批列表
  POST /api/approvals          → {"request_id":"...", "action":"approve"}
  POST /api/approvals          → {"request_id":"...", "action":"reject"}
```

**需要审批的工具** (可配置):
- `sandbox_exec_python` — 执行 Python 代码
- `sandbox_exec_shell` — 执行 Shell 命令
- `sandbox_run_tests` — 运行测试套件
- `fs_delete_file` — 删除文件
- `code_deploy` — 代码部署

### 4.7 自动降级与熔断

**文件**: `src/utils/degradation.py`, `src/llm/ollama_client.py`

```
降级体系
═══════════════════════════════════════════

Level 1: NORMAL (正常)
  ├── 所有功能完整可用
  ├── LLM: qwen2.5:9b
  └── MCP: 全部工具可用

Level 2: DEGRADED (部分降级)
  ├── 触发: MCP 熔断器打开 (连续 3 次失败)
  ├── LLM: qwen2.5:9b (正常)
  └── MCP: 减少工具调用，返回简化结果

Level 3: MINIMAL (最低限度)
  ├── 触发: LLM 熔断器打开 (连续 5 次失败)
  ├── LLM: 切换到 qwen2.5:3b (小模型)
  └── MCP: 仅返回缓存/默认结果

Level 4: UNAVAILABLE (不可用)
  ├── 触发: LLM + MCP 双重熔断
  └── 返回: 预定义的错误响应


熔断器状态机 (CircuitBreaker):
     ┌──────────┐
     │  CLOSED  │  ← 正常状态
     │ failure=0│
     └────┬─────┘
          │ 连续失败 >= threshold (5次)
          ▼
     ┌──────────┐
     │   OPEN   │  ← 熔断打开，拒绝请求
     │ 计时30s  │
     └────┬─────┘
          │ 30s 后
          ▼
     ┌──────────────┐
     │  HALF-OPEN   │  ← 半开，允许探测请求
     │ max 2 请求   │
     └──┬───────┬───┘
        │       │
   成功  │       │  失败
        ▼       ▼
     CLOSED   OPEN


LLM 重试策略 (指数退避):
  Attempt 1: 立即执行
  Attempt 2: 等待 5s  (backoff * 2^0)
  Attempt 3: 等待 10s (backoff * 2^1)
  Attempt 4: 等待 20s (backoff * 2^2)
  ↓ 全部失败
  切换到 fallback_model (qwen2.5:3b)
```

### 4.8 超时保护机制

```
多层超时保护
═══════════════════════════════════════════

Layer 1: LLM 调用超时
  ollama_timeout_seconds = 120s
  → 单次 LLM 推理最长等待 120 秒

Layer 2: 子图步数限制
  max_steps = 5
  → 每个 Agent ReAct Loop 最多 5 轮

Layer 3: 主图步数限制
  max_steps = 20
  → Supervisor 全局最多 20 步

Layer 4: 任务超时
  worker_task_timeout_seconds = 600s
  → 单个任务整体最长执行 10 分钟

Layer 5: 消息超时回收
  reclaim min_idle_ms = 120,000 (2 分钟)
  → Worker 崩溃后，任务 2 分钟后被重新分配
```

---

## 5. 数据流转设计

### 5.1 单任务完整生命周期

```mermaid
sequenceDiagram
    participant User as 👤 用户
    participant API as 🔌 FastAPI
    participant Redis as 📨 Redis Streams
    participant Worker as ⚙️ Worker Pool
    participant Supervisor as 🧠 Supervisor
    participant Agent as 🤖 Agent子图
    participant MCP as 🔧 MCP Client
    participant LLM as 🏗️ Ollama
    participant HITL as ✋ HITL审批
    participant PG as 💾 PostgreSQL
    participant Chroma as 🧠 ChromaDB

    User->>API: POST /api/tasks {desc, type}
    API->>API: Rate Limit 检查
    API->>Redis: XADD task to stream
    API->>Redis: HSET task:{id} status=pending
    API-->>User: {"task_id": "...", "status": "pending"}

    Note over Worker,Redis: Worker 异步消费

    Worker->>Redis: XREADGROUP (block=2000ms)
    Redis-->>Worker: task data
    Worker->>Redis: HSET status=processing

    Worker->>Worker: semaphore.acquire()
    Worker->>Supervisor: invoke(state, config)
    
    Supervisor->>PG: save checkpoint (step 0)
    
    loop 迭代路由
        Supervisor->>Supervisor: Router Node: LLM 决策
        Supervisor-->>LLM: 路由决策请求
        LLM-->>Supervisor: "codegen" / "review" / ...
        
        Supervisor->>Agent: 执行子图
        Agent->>PG: save checkpoint (sub-step)
        
        loop ReAct Loop (max 5)
            Agent->>LLM: 推理请求 (含工具列表)
            LLM-->>Agent: 响应 (含 tool_calls 或 FINISH)
            
            alt 含 tool_calls
                Agent->>MCP: execute_tool(name, params)
                
                opt 高风险工具
                    MCP->>HITL: request_approval()
                    HITL-->>MCP: interrupt() 暂停
                    Note over HITL: 等待人工审批
                    HITL-->>MCP: resume(approved)
                end
                
                MCP-->>Agent: 工具执行结果
            else 含 FINISH
                Agent-->>Supervisor: final_output
            end
        end
        
        Agent->>Chroma: store_session_summary()
    end
    
    Supervisor->>PG: save final checkpoint
    Supervisor-->>Worker: final result
    
    Worker->>Redis: HSET status=completed, result
    Worker->>Redis: XACK message
    Worker->>Worker: semaphore.release()
    
    User->>API: GET /api/tasks/{id}
    API->>Redis: HGETALL task:{id}
    API-->>User: {"status": "completed", "result": "..."}
```

### 5.2 消息格式规范

#### LLM 工具调用格式（Agent 输出）

```json
{"name": "fs_write_file", "parameters": {"path": "sort.py", "content": "def quick_sort..."}}
{"name": "sandbox_exec_python", "parameters": {"code": "from sort import quick_sort\nassert..."}}
```

#### LangGraph State 更新格式

```python
# Agent Node 返回
{
    "messages": [AIMessage(content="...")],      # 追加到消息历史
    "steps": 2,                                    # 更新步数
    "_tool_calls": [{"name": "...", "parameters": {...}}]  # 内部传递
}

# Tool Executor 返回
{
    "messages": [
        ToolMessage(content="执行结果...", tool_call_id="fs_write_file")
    ]
}
```

### 5.3 状态转换图

```mermaid
stateDiagram-v2
    [*] --> PENDING: 用户提交任务
    
    PENDING --> PROCESSING: Worker 取走任务
    
    PROCESSING --> PROCESSING: Router 迭代
    PROCESSING --> PROCESSING: Agent ReAct Loop
    PROCESSING --> WAITING_APPROVAL: 触发 HITL
    
    WAITING_APPROVAL --> PROCESSING: 审批通过
    WAITING_APPROVAL --> PROCESSING: 审批拒绝 (继续)
    
    PROCESSING --> COMPLETED: 任务成功完成
    PROCESSING --> FAILED: 执行异常
    PROCESSING --> TIMEOUT: 超过 600s
    
    TIMEOUT --> PENDING: Reclaimer 重新入队 (retry+1)
    
    COMPLETED --> [*]
    FAILED --> [*]
```

### 5.4 单用户全链路遍历详解

> **本节目标**: 以一个复杂任务为线索，逐层追踪数据在 API → 队列 → Worker → Supervisor → Agent 子图 → MCP 工具 → HITL → Checkpoint → ChromaDB → 结果返回 全链路上的**精确形态**与**变换过程**。

#### 5.4.1 场景定义与输入

**用户**: 张三 (user_id=zhangsan)
**任务**: "开发一个用户注册模块，包含代码生成、安全性审查、测试用例编写、测试报告分析"
**提交**: `POST /api/tasks` (async_mode=true)

```json
// ─── HTTP Request ───
POST /api/tasks HTTP/1.1
Content-Type: application/json

{
  "task_description": "开发一个用户注册模块，包含代码生成、安全性审查、测试用例编写、测试报告分析",
  "task_type": "codegen",
  "user_id": "zhangsan",
  "async_mode": true
}
```

系统生成的内部标识：
- `task_id` = `a1b2c3d4-e5f6-7890-abcd-ef1234567890`
- `session_id` = 同 task_id
- `thread_id` (LangGraph config) = 同 session_id

---

#### 5.4.2 阶段一：API 接入层 — 请求接收与限流校验

**入口文件**: `src/api/main.py` — `submit_task()` 函数

```
┌─────────────────────────────────────────────────────────────┐
│  步骤 1.1: Uvicorn 接收 HTTP 请求                            │
├─────────────────────────────────────────────────────────────┤
│  Uvicorn (ASGI server) 在事件循环中接收 TCP 连接。           │
│  原始数据: HTTP/1.1 POST /api/tasks                          │
│  解析后: Starlette Request 对象                              │
│    request.method  = "POST"                                  │
│    request.url     = "http://localhost:8000/api/tasks"       │
│    request.headers = {"content-type": "application/json"}    │
│    request.body    = b'{"task_description":...}'             │
└─────────────────────────────────────────────────────────────┘

┌─────────────────────────────────────────────────────────────┐
│  步骤 1.2: slowapi Rate Limiter 限流检查                     │
├─────────────────────────────────────────────────────────────┤
│  slowapi 中间件拦截请求:                                     │
│    key = get_remote_address(request)                        │
│        = "192.168.1.100"  (客户端 IP)                       │
│                                                             │
│  Redis 中查询该 key 的请求计数:                              │
│    KEY: "slowapi:192.168.1.100:/api/tasks:POST"             │
│    当前窗口计数 = 3  (< 50 limit) ✓                          │
│    INCR → 4                                                 │
│                                                             │
│  若超限: 返回 HTTP 429 + "Rate limit exceeded"               │
│  本次: 通过 ✓                                                │
└─────────────────────────────────────────────────────────────┘

┌─────────────────────────────────────────────────────────────┐
│  步骤 1.3: Pydantic 请求体校验                               │
├─────────────────────────────────────────────────────────────┤
│  FastAPI 将 request.body 反序列化为 TaskSubmitRequest:       │
│                                                             │
│  TaskSubmitRequest(                                         │
│    task_description = "开发一个用户注册模块...",             │
│    task_type        = "codegen",    ← pattern 校验通过      │
│    user_id          = "zhangsan",                           │
│    async_mode       = True,                                 │
│    context          = {}                                     │
│  )                                                          │
│                                                             │
│  校验规则:                                                   │
│    - task_description: min_length=1, max_length=10000       │
│    - task_type: 必须匹配 ^(codegen|review|testgen|report)$  │
└─────────────────────────────────────────────────────────────┘

┌─────────────────────────────────────────────────────────────┐
│  步骤 1.4: 生成 task_id                                      │
├─────────────────────────────────────────────────────────────┤
│  task_id = str(uuid.uuid4())                                │
│          = "a1b2c3d4-e5f6-7890-abcd-ef1234567890"           │
│                                                             │
│  这个 UUID 将作为:                                           │
│    - session_id (会话标识)                                   │
│    - thread_id (LangGraph checkpoint 线程标识)               │
│    - Redis Stream message 的业务主键                         │
│    - Redis Hash key (task:{task_id})                        │
└─────────────────────────────────────────────────────────────┘
```

**阶段一产出**: 经过限流、校验、ID 生成，准备好入队数据。

---

#### 5.4.3 阶段二：任务队列层 — 消息入队与状态初始化

**入口文件**: `src/queue/redis_streams.py` — `enqueue()`, `update_task_status()`

```
┌─────────────────────────────────────────────────────────────┐
│  步骤 2.1: 构造 Stream 消息体                                │
├─────────────────────────────────────────────────────────────┤
│  调用: queue.enqueue(task_data, task_id)                     │
│                                                             │
│  task_data = {                                              │
│    "task_type": "codegen",                                  │
│    "task_description": "开发一个用户注册模块...",           │
│    "user_id": "zhangsan",                                   │
│    "session_id": "a1b2c3d4-...",  ← 同 task_id             │
│    "context": {}                                            │
│  }                                                          │
│                                                             │
│  最终写入 Stream 的 JSON:                                    │
│  {                                                          │
│    "task_id": "a1b2c3d4-...",                               │
│    "status": "pending",                                     │
│    "created_at": "2026-08-11T10:00:01.123Z",                │
│    "task_type": "codegen",                                  │
│    "task_description": "开发一个用户注册模块...",           │
│    "user_id": "zhangsan",                                   │
│    "session_id": "a1b2c3d4-...",                            │
│    "context": {}                                            │
│  }                                                          │
└─────────────────────────────────────────────────────────────┘

┌─────────────────────────────────────────────────────────────┐
│  步骤 2.2: XADD 写入 Redis Stream                            │
├─────────────────────────────────────────────────────────────┤
│  Redis 命令:                                                 │
│    XADD agent:task:stream MAXLEN ~10000 *                   │
│      a1b2c3d4-...  {JSON 序列化后的完整数据}                 │
│                                                             │
│  Redis 内部存储结构:                                         │
│  Stream: agent:task:stream                                  │
│  ┌──────────────────────────────────────────────────────┐   │
│  │ 1691748001123-0  (Redis 自动生成的消息ID)             │   │
│  │   field: "a1b2c3d4-..."                              │   │
│  │   value: '{"task_id":"a1b2c3d4-...","status":...}'  │   │
│  └──────────────────────────────────────────────────────┘   │
│                                                             │
│  Redis 返回: "1691748001123-0" (消息ID)                      │
│  此消息ID 用于后续 XACK (确认) 和 XCLAIM (回收)              │
│                                                             │
│  MAXLEN ~10000: 若 Stream 超过 10000 条，自动修剪最旧消息    │
└─────────────────────────────────────────────────────────────┘

┌─────────────────────────────────────────────────────────────┐
│  步骤 2.3: 初始化任务状态 (Redis Hash)                        │
├─────────────────────────────────────────────────────────────┤
│  Redis 命令:                                                 │
│    HSET task:a1b2c3d4-e5f6-7890-abcd-ef1234567890           │
│      status      "pending"                                  │
│      result      ""                                         │
│      error       ""                                         │
│      updated_at  "2026-08-11T10:00:01.123Z"                 │
│                                                             │
│    EXPIRE task:a1b2c3d4-... 86400  (24h TTL)                │
│                                                             │
│  Hash 存储结构:                                              │
│  ┌──────────────────────────────────────────────────────┐   │
│  │ Key: task:a1b2c3d4-e5f6-7890-abcd-ef1234567890       │   │
│  │ ├── status:     "pending"                            │   │
│  │ ├── result:     ""                                   │   │
│  │ ├── error:      ""                                   │   │
│  │ └── updated_at: "2026-08-11T10:00:01.123Z"            │   │
│  └──────────────────────────────────────────────────────┘   │
└─────────────────────────────────────────────────────────────┘

┌─────────────────────────────────────────────────────────────┐
│  步骤 2.4: HTTP Response 返回                                │
├─────────────────────────────────────────────────────────────┤
│  FastAPI 返回 (耗时 ~5ms):                                   │
│                                                             │
│  HTTP/1.1 200 OK                                            │
│  Content-Type: application/json                             │
│                                                             │
│  {                                                          │
│    "task_id": "a1b2c3d4-e5f6-7890-abcd-ef1234567890",      │
│    "status": "pending",                                     │
│    "message": "Task a1b2c3d4-... submitted successfully"   │
│  }                                                          │
│                                                             │
│  ⚠️ 注意: 此时任务尚未开始执行！                             │
│  用户需要轮询 GET /api/tasks/{task_id} 获取结果              │
└─────────────────────────────────────────────────────────────┘
```

**阶段二关键数据位置**:

| 存储位置 | 键 | 状态 |
|---------|---|------|
| Redis Stream | `agent:task:stream` 消息 `1691748001123-0` | 等待消费 |
| Redis Hash | `task:a1b2c3d4-...` | `status=pending` |
| HTTP Response | — | 已返回给客户端 |

---

#### 5.4.4 阶段三：Worker 执行层 — 任务出队与并发控制

**入口文件**: `src/worker/pool.py` — `_worker_loop()`, `_process_task()`

```
┌─────────────────────────────────────────────────────────────┐
│  步骤 3.1: Worker 轮询出队                                    │
├─────────────────────────────────────────────────────────────┤
│  Worker-0 主循环 (独立 asyncio.Task):                        │
│                                                             │
│  async def _worker_loop(worker_id=0):                        │
│    while self._running:                                      │
│      tasks = await queue.dequeue(block_ms=2000, count=1)    │
│                                                             │
│  内部调用 Redis:                                             │
│    XREADGROUP GROUP agent-workers CONSUMER worker-3a8f...   │
│      STREAMS agent:task:stream >                            │
│      BLOCK 2000 COUNT 1                                     │
│                                                             │
│  Redis 返回:                                                 │
│  [                                                           │
│    ["agent:task:stream",                                    │
│      [("1691748001123-0", {"a1b2c3d4-...": "{...}"})]      │
│    ]                                                         │
│  ]                                                           │
│                                                             │
│  queue.dequeue() 内部解析:                                   │
│    → 遍历返回的 messages                                    │
│    → json.loads(value)                                      │
│    → task["_msg_id"] = "1691748001123-0"   ← 附加消息ID    │
│    → return [task_dict]                                     │
│                                                             │
│  此时 Worker-0 持有的 task 对象:                             │
│  {                                                          │
│    "task_id": "a1b2c3d4-...",                                │
│    "status": "pending",                                      │
│    "created_at": "2026-08-11T10:00:01.123Z",                 │
│    "task_type": "codegen",                                   │
│    "task_description": "开发一个用户注册模块...",            │
│    "user_id": "zhangsan",                                    │
│    "session_id": "a1b2c3d4-...",                             │
│    "context": {},                                            │
│    "_msg_id": "1691748001123-0"    ← Worker 内部使用         │
│  }                                                          │
│                                                             │
│  ⚠️ 关键: 消息已被 Consumer Group 标记为"处理中"(PEL列表)   │
│  其他 Worker 不会再收到此消息                                 │
└─────────────────────────────────────────────────────────────┘

┌─────────────────────────────────────────────────────────────┐
│  步骤 3.2: 更新任务状态为 processing                          │
├─────────────────────────────────────────────────────────────┤
│  Redis 命令:                                                 │
│    HSET task:a1b2c3d4-...                                   │
│      status      "processing"                               │
│      updated_at  "2026-08-11T10:00:01.456Z"                  │
│                                                             │
│  用户此时查询状态:                                            │
│  GET /api/tasks/a1b2c3d4-...                                │
│  → {"task_id":"...", "status":"processing", "result":""}    │
└─────────────────────────────────────────────────────────────┘

┌─────────────────────────────────────────────────────────────┐
│  步骤 3.3: Semaphore 获取 (并发控制核心)                      │
├─────────────────────────────────────────────────────────────┤
│  async with self._semaphore:  ← asyncio.Semaphore(2)        │
│                                                             │
│  内部状态变化:                                               │
│    semaphore._value: 2 → 1                                  │
│    (表示还剩 1 个可用槽位)                                   │
│                                                             │
│  ┌──────────────────────────────────────────────────────┐   │
│  │ Semaphore Slots 状态:                                 │   │
│  │ [████ Worker-0 (task a1b2c3d4)] [░░ 空闲]            │   │
│  └──────────────────────────────────────────────────────┘   │
│                                                             │
│  若 Semaphore 为 0:                                          │
│    → await 阻塞                                             │
│    → 等待其他任务 semaphore.release()                        │
│    → 被唤醒后继续                                           │
│                                                             │
│  本次: 立即获取 ✓                                            │
└─────────────────────────────────────────────────────────────┘

┌─────────────────────────────────────────────────────────────┐
│  步骤 3.4: 构建 MainState 并启动 Supervisor                   │
├─────────────────────────────────────────────────────────────┤
│  state = create_initial_main_state(                          │
│    session_id      = "a1b2c3d4-...",                         │
│    task_description = "开发一个用户注册模块...",              │
│    task_type       = "codegen",                              │
│    user_id         = "zhangsan",                             │
│    max_steps       = 20                                      │
│  )                                                          │
│                                                             │
│  构建的 MainState (初始状态):                                │
│  ┌──────────────────────────────────────────────────────┐   │
│  │ messages:          []          (空列表)               │   │
│  │ session_id:        "a1b2c3d4-..."                    │   │
│  │ user_id:           "zhangsan"                        │   │
│  │ task_description:  "开发一个用户注册模块..."         │   │
│  │ task_type:         "codegen"                         │   │
│  │ current_agent:     ""          (尚未路由)            │   │
│  │ route_history:     []          (空)                   │   │
│  │ final_output:      ""                                │   │
│  │ error_count:       0                                 │   │
│  │ degradation_level: "normal"                          │   │
│  │ pending_approval:  False                             │   │
│  │ step_count:        0                                 │   │
│  │ max_steps:         20                                │   │
│  └──────────────────────────────────────────────────────┘   │
│                                                             │
│  调用:                                                       │
│  config = {                                                 │
│    "configurable": {                                        │
│      "thread_id": "a1b2c3d4-...",  ← 用于 checkpoint       │
│      "user_id": "zhangsan"                                  │
│    },                                                       │
│    "recursion_limit": 50                                    │
│  }                                                          │
│                                                             │
│  result = await asyncio.wait_for(                           │
│    supervisor.ainvoke(state, config),                       │
│    timeout=600  ← 10分钟总超时                              │
│  )                                                          │
└─────────────────────────────────────────────────────────────┘
```

**阶段三关键状态快照**:

```
┌─────────────────────────────────────────────────────────┐
│ Worker-0 进程                                            │
│  ├── _msg_id: "1691748001123-0" (用于最终 XACK)          │
│  ├── semaphore: acquired ✓                              │
│  ├── config: {thread_id: "a1b2c3d4-...", ...}          │
│  └── 即将调用 supervisor.ainvoke(state, config)          │
│                                                         │
│ Redis PEL (Pending Entries List):                       │
│  agent-workers / 1691748001123-0 → worker-3a8f...       │
│  (标记此消息已被 Worker-0 认领)                          │
│                                                         │
│ Redis Hash task:a1b2c3d4-...:                           │
│  status = "processing"                                  │
└─────────────────────────────────────────────────────────┘
```

---

#### 5.4.5 阶段四：编排层 Supervisor 主图 — 迭代路由与子图调度

**入口文件**: `src/orchestration/supervisor.py` — `SupervisorGraph`, `src/orchestration/router.py` — `router_node()`

```
┌─────────────────────────────────────────────────────────────┐
│  步骤 4.1: 首次进入 Router Node (T≈0s)                       │
├─────────────────────────────────────────────────────────────┤
│  supervisor.ainvoke(state, config) 启动 LangGraph 运行时:   │
│                                                             │
│  1. LangGraph 从 START → 进入第一个节点: "router"            │
│  2. 调用 router_node(state)                                  │
│                                                             │
│  router_node 内部决策流程:                                   │
│  ┌──────────────────────────────────────────────────────┐   │
│  │ 检查 1: step_count=0 < 20 ✓                           │   │
│  │ 检查 2: error_count=0 < 5  ✓                          │   │
│  │ 检查 3: task_type="codegen" 且 route_history=[]       │   │
│  │         → 快捷路由: current_agent = "codegen"        │   │
│  │         → 无需调用 LLM，直接决策                       │   │
│  └──────────────────────────────────────────────────────┘   │
│                                                             │
│  Router 返回的状态更新 (merge 到 MainState):                  │
│  {                                                          │
│    "current_agent": "codegen",                               │
│    "route_history": ["codegen"],                            │
│    "step_count": 1                                          │
│  }                                                          │
│                                                             │
│  更新后的 MainState:                                         │
│  ┌──────────────────────────────────────────────────────┐   │
│  │ messages:          []                                 │   │
│  │ current_agent:     "codegen"    ← 路由决策结果        │   │
│  │ route_history:     ["codegen"]  ← 记录了第一步        │   │
│  │ step_count:        1             ← 全局步数 +1        │   │
│  │ ... (其他字段不变)                                    │   │
│  └──────────────────────────────────────────────────────┘   │
└─────────────────────────────────────────────────────────────┘

┌─────────────────────────────────────────────────────────────┐
│  步骤 4.2: 条件边分发 → CodeGen SubGraph                      │
├─────────────────────────────────────────────────────────────┤
│  route_to_agent(state) 函数被调用:                            │
│    agent = state.get("current_agent") = "codegen"            │
│    return "codegen"                                         │
│                                                             │
│  LangGraph 沿着条件边 "codegen" → 进入 codegen_node()        │
│                                                             │
│  codegen_node(state) 内部:                                   │
│  1. 构建 SubGraphState:                                      │
│  ┌──────────────────────────────────────────────────────┐   │
│  │ sub_state = {                                         │   │
│  │   messages:     [],              ← 继承主图消息(空)   │   │
│  │   sub_task:     "开发一个用户注册模块...",            │   │
│  │   steps:        0,                                    │   │
│  │   max_steps:    5,                                    │   │
│  │   final_output: "",                                   │   │
│  │   session_id:   "a1b2c3d4-...",                       │   │
│  │   task_type:    "codegen",                            │   │
│  │   context: {                                          │   │
│  │     task_description: "开发一个用户注册模块...",       │   │
│  │     route_history: ["codegen"]                        │   │
│  │   }                                                  │   │
│  │ }                                                    │   │
│  └──────────────────────────────────────────────────────┘   │
│                                                             │
│  2. subgraph = build_codegen_graph()                        │
│     → 创建 BaseSubGraphBuilder("codegen")                   │
│     → 构建 StateGraph(SubGraphState)                         │
│     → 添加节点: "agent", "tool_executor"                    │
│     → 设置边: agent → tool_executor → agent (循环)          │
│                                                             │
│  3. result = await subgraph.ainvoke(sub_state)               │
│     → 子图开始执行 ReAct Loop (详见步骤 5.4.6)               │
└─────────────────────────────────────────────────────────────┘
```

**Router 决策的完整数据轨迹** (贯穿整个任务):

```
═══════════════════════════════════════════════════════════════
  Supervisor 迭代路由数据流 (全程)
═══════════════════════════════════════════════════════════════

Step 0 (初始):
  current_agent = ""
  route_history = []
  step_count    = 0
       │
       ▼ Router Node #1 ──────────────────────────────────
       │  决策方式: 快捷路由 (task_type="codegen" + 首步)
       │  输出: agent = "codegen"
       ▼
Step 1 (CodeGen 完成):
  current_agent = "codegen"
  route_history = ["codegen"]
  step_count    = 1
  messages      = [AIMessage("[CODEGEN]: ...代码输出...")]
       │
       ▼ Router Node #2 ──────────────────────────────────
       │  决策方式: LLM Router 推理
       │  Prompt: task="开发用户注册模块..."
       │          history=["codegen"]
       │          state="刚完成: codegen"
       │  LLM 输出: "review"
       │  (LLM 判断: 代码已生成 → 需要审查)
       ▼
Step 2 (Review 完成):
  current_agent = "review"
  route_history = ["codegen", "review"]
  step_count    = 2
  messages      = [..., AIMessage("[REVIEW]: ...审查报告...")]
       │
       ▼ Router Node #3 ──────────────────────────────────
       │  决策方式: LLM Router 推理
       │  LLM 输出: "testgen"
       │  (LLM 判断: 审查完成 → 需要测试)
       ▼
Step 3 (TestGen 完成, 含 HITL):
  current_agent = "testgen"
  route_history = ["codegen", "review", "testgen"]
  step_count    = 3
  messages      = [..., AIMessage("[TESTGEN]: ...测试报告...")]
       │
       ▼ Router Node #4 ──────────────────────────────────
       │  决策方式: LLM Router 推理
       │  LLM 输出: "report"
       │  (LLM 判断: 测试完成 → 需要报告分析)
       ▼
Step 4 (Report 完成):
  current_agent = "report"
  route_history = ["codegen", "review", "testgen", "report"]
  step_count    = 4
  messages      = [..., AIMessage("[REPORT]: ...分析报告...")]
       │
       ▼ Router Node #5 ──────────────────────────────────
       │  决策方式: LLM Router 推理
       │  LLM 输出: "finish"
       │  (LLM 判断: 全部完成)
       ▼
Step 5 (Finish):
  current_agent = "finish"
  route_history = ["codegen", "review", "testgen", "report", "finish"]
  step_count    = 5
  → 条件边 "finish" → Finish Node → END
═══════════════════════════════════════════════════════════════
```

---

#### 5.4.6 阶段五：子图 Agent 执行 — ReAct Loop 内部数据流

**入口文件**: `src/sub_graphs/base.py` — `_agent_node()`, `_tool_node()`, `_should_continue()`

以下以 **CodeGen Agent** 的完整 ReAct Loop 为例，展示数据在 Agent ↔ Tool 之间的精确流转。

```
┌─────────────────────────────────────────────────────────────┐
│  CodeGen SubGraph: Agent Node #1 (T≈0.5s)                    │
├─────────────────────────────────────────────────────────────┤
│                                                             │
│  入口状态 SubGraphState:                                     │
│    messages: []                                              │
│    sub_task: "开发一个用户注册模块..."                       │
│    steps: 0                                                 │
│                                                             │
│  _agent_node 处理:                                           │
│                                                             │
│  ① 步数检查: steps=0 < max_steps=5 ✓                        │
│                                                             │
│  ② 构建发送给 LLM 的消息列表:                                │
│  ┌──────────────────────────────────────────────────────┐   │
│  │ messages_for_llm = [                                  │   │
│  │   SystemMessage(                                      │   │
│  │     content="你是一个专业的代码生成 Agent..."         │   │
│  │   ),                                                  │   │
│  │   HumanMessage(                                       │   │
│  │     content="任务: 开发一个用户注册模块..."           │   │
│  │   ),                                                  │   │
│  │   # history[-10:] → 目前为空                           │   │
│  │   HumanMessage(                                       │   │
│  │     content="可用工具:\n                                │   │
│  │       - fs_write_file: 写入内容到指定文件\n            │   │
│  │       - fs_read_file: 读取指定路径的文件内容\n         │   │
│  │       - ast_parse_python: 解析Python代码AST\n         │   │
│  │       - sandbox_exec_python: 执行Python代码\n         │   │
│  │       - vecdb_search: 语义搜索\n                      │   │
│  │       ...\n                                           │   │
│  │       请决定下一步操作。"                             │   │
│  │   )                                                   │   │
│  │ ]                                                     │   │
│  └──────────────────────────────────────────────────────┘   │
│                                                             │
│  ③ 调用 LLM (带降级保护):                                    │
│  response = await deg.llm_call(                              │
│    llm.invoke_with_degradation, messages_for_llm            │
│  )                                                          │
│                                                             │
│  OllamaClient.invoke_with_degradation 内部:                  │
│    → asyncio.wait_for(primary.ainvoke(...), timeout=120s)   │
│    → POST http://localhost:11434/api/chat                   │
│      Body: {                                                │
│        "model": "qwen2.5:9b",                                │
│        "messages": [系统提示词, 任务, 工具列表],             │
│        "temperature": 0.1,                                   │
│        "num_predict": 4096                                   │
│      }                                                      │
│    → Ollama GPU 推理 (~3秒)                                  │
│    → 返回 response                                           │
│                                                             │
│  ④ LLM 原始输出 (response.content):                          │
│  ┌──────────────────────────────────────────────────────┐   │
│  │ 我将为用户注册模块生成代码。首先分析需求：            │   │
│  │ - 需要用户名、密码、邮箱字段                          │   │
│  │ - 需要输入验证和SQL注入防护                           │   │
│  │ - 需要密码哈希存储                                    │   │
│  │                                                      │   │
│  │ {"name": "fs_write_file",                            │   │
│  │  "parameters": {                                     │   │
│  │    "path": "user_registration.py",                   │   │
│  │    "content": "import re\nimport hashlib\n..."       │   │
│  │  }}                                                  │   │
│  └──────────────────────────────────────────────────────┘   │
│                                                             │
│  ⑤ 解析输出:                                                 │
│    - 不含 "FINISH" → 不是结束                                │
│    - 含 JSON {"name":..., "parameters":...}                  │
│    → _parse_tool_calls_from_text() 解析:                     │
│      tool_calls = [                                         │
│        {"name": "fs_write_file",                             │
│         "parameters": {"path": "user_registration.py",       │
│                        "content": "import re\n..."}}         │
│      ]                                                      │
│                                                             │
│  ⑥ 返回状态更新:                                             │
│  {                                                          │
│    "messages": [                                            │
│      AIMessage(content="我将为用户注册模块生成代码...")     │
│    ],                                                       │
│    "steps": 1,                                              │
│    "_tool_calls": [{                                        │
│      "name": "fs_write_file",                               │
│      "parameters": {"path": "user_registration.py", ...}    │
│    }]                                                       │
│  }                                                          │
└─────────────────────────────────────────────────────────────┘

┌─────────────────────────────────────────────────────────────┐
│  CodeGen SubGraph: _should_continue 路由判断                  │
├─────────────────────────────────────────────────────────────┤
│  输入: updated SubGraphState                                 │
│    steps = 1  (< 5)                                         │
│    final_output = ""  (空)                                   │
│    最后一条 AIMessage 含 tool_calls                          │
│                                                             │
│  判断逻辑:                                                   │
│  1. final_output 为空 → 不结束                               │
│  2. steps < max_steps → 不结束                               │
│  3. 文本不含 "FINISH" → 不结束                               │
│  4. _parse_tool_calls_from_text() 返回非空 → 有工具调用     │
│                                                             │
│  → 返回 "tool_executor"                                     │
│  → LangGraph 沿边 "tool_executor" 进入 _tool_node()         │
└─────────────────────────────────────────────────────────────┘

┌─────────────────────────────────────────────────────────────┐
│  CodeGen SubGraph: Tool Executor Node #1 (T≈3.5s)            │
├─────────────────────────────────────────────────────────────┤
│  _tool_node 处理:                                            │
│                                                             │
│  ① 提取最后一条 AIMessage:                                   │
│    content = "我将为用户注册模块生成代码...\n{\"name\":...}" │
│    tool_calls = _parse_tool_calls_from_text(content)        │
│    → [{"name": "fs_write_file", "parameters": {...}}]       │
│                                                             │
│  ② 对每个 tool_call:                                         │
│                                                             │
│  tool_name = "fs_write_file"                                │
│  params = {"path": "user_registration.py", "content": "..."}│
│                                                             │
│  ③ HITL 检查:                                                │
│    approval_tools = {"sandbox_exec_python",                  │
│                      "sandbox_exec_shell",                   │
│                      "sandbox_run_tests",                    │
│                      "fs_delete_file"}                       │
│    "fs_write_file" NOT IN approval_tools → 无需审批 ✓       │
│                                                             │
│  ④ 执行工具 (详见 5.4.7):                                    │
│    result = await deg.mcp_call(                              │
│      mcp.execute_tool, "fs_write_file", params              │
│    )                                                        │
│    result = "File written: .../user_registration.py (2347 bytes)"│
│                                                             │
│  ⑤ 封装 ToolMessage:                                         │
│    ToolMessage(                                              │
│      content="File written: .../user_registration.py...",    │
│      tool_call_id="fs_write_file"                            │
│    )                                                        │
│                                                             │
│  ⑥ 返回状态更新:                                             │
│  {                                                          │
│    "messages": [                                            │
│      ToolMessage(content="File written: ...",               │
│                  tool_call_id="fs_write_file")              │
│    ]                                                        │
│  }                                                          │
└─────────────────────────────────────────────────────────────┘

┌─────────────────────────────────────────────────────────────┐
│  CodeGen SubGraph: Agent Node #2 (T≈3.6s)                    │
├─────────────────────────────────────────────────────────────┤
│  入口状态:                                                   │
│    messages = [                                              │
│      AIMessage("我将为用户注册模块生成代码..."),            │
│      ToolMessage("File written: ...")                       │
│    ]                                                        │
│    steps = 1                                                │
│                                                             │
│  构建消息 (history[-10:]):                                   │
│    messages_for_llm = [                                      │
│      SystemMessage(CodeGen系统提示词),                        │
│      HumanMessage("任务: 开发一个用户注册模块..."),          │
│      AIMessage("我将为用户注册模块生成代码..."),   ← 历史   │
│      ToolMessage("File written: ..."),            ← 工具结果│
│      HumanMessage("可用工具: ...\n请决定下一步操作。")       │
│    ]                                                        │
│                                                             │
│  LLM 推理 (约 2s):                                           │
│    → LLM 看到文件已写入成功                                   │
│    → 决定验证代码结构                                        │
│    → 输出: {"name": "ast_parse_python",                      │
│             "parameters": {"code": "import re\n..."}}        │
│                                                             │
│  返回: {messages: [AIMessage(...)], steps: 2, _tool_calls: [...]}│
│                                                             │
│  → _should_continue → "tool_executor"                       │
└─────────────────────────────────────────────────────────────┘

┌─────────────────────────────────────────────────────────────┐
│  CodeGen SubGraph: Tool Executor Node #2 (T≈5.6s)            │
├─────────────────────────────────────────────────────────────┤
│  tool_name = "ast_parse_python"                              │
│  params = {"code": "import re\nimport hashlib\n..."}         │
│                                                             │
│  ASTTools._parse_python() 执行:                              │
│    tree = ast.parse(code)                                    │
│    → 遍历 AST 节点                                           │
│    → 提取: Functions: def register_user(...), def validate...│
│            Classes: class UserRegistration                   │
│            Imports: import re, import hashlib                │
│                                                             │
│  返回: "Functions:\n  def register_user(username, ...)\n..." │
│                                                             │
│  → ToolMessage 追加到 messages                               │
│  → _should_continue → "tool_executor"?                      │
│    No → 下轮 Agent 可能会输出 FINISH                         │
└─────────────────────────────────────────────────────────────┘

┌─────────────────────────────────────────────────────────────┐
│  CodeGen SubGraph: Agent Node #3 — FINISH (T≈7.6s)           │
├─────────────────────────────────────────────────────────────┤
│  入口: steps=2, 历史已有 4 条消息                             │
│                                                             │
│  LLM 推理 (约 2s):                                           │
│    看到代码已写入 + AST 结构正确                              │
│    → 判断任务完成                                            │
│    → 输出:                                                   │
│    "FINISH\n\n代码已生成并验证通过。\n                        │
│     文件: user_registration.py (2347 bytes)\n                │
│     包含: UserRegistration 类, register_user 函数,\n           │
│           输入验证, SQL注入防护, 密码哈希"                    │
│                                                             │
│  解析: "FINISH" in response_text → 提取 final_output        │
│                                                             │
│  返回:                                                       │
│  {                                                          │
│    "messages": [AIMessage(content="FINISH\n...")],           │
│    "final_output": "代码已生成并验证通过...",                │
│    "steps": 3                                               │
│  }                                                          │
│                                                             │
│  → _should_continue: final_output 非空 → return "__end__"   │
│  → 子图退出，控制权返回 Supervisor                            │
└─────────────────────────────────────────────────────────────┘
```

**ReAct Loop 全程消息变化轨迹 (CodeGen Agent)**:

```
═══════════════════════════════════════════════════════════════
  SubGraphState.messages 的逐步演变
═══════════════════════════════════════════════════════════════

初始:    []
         │
Step 1:  [SystemMessage, HumanMessage(任务), HumanMessage(工具)]
         │ LLM 推理
         ▼
Step 1 后: [+ AIMessage("我将生成代码...\n{json}")]     ← 2条
         │ _should_continue → tool_executor
         ▼
Step 2:  [+ ToolMessage("File written: ...")]            ← 3条
         │ 循环回 agent
         ▼
Step 2 后: [+ AIMessage("验证代码...\n{json}")]           ← 4条
         │ _should_continue → tool_executor
         ▼
Step 3:  [+ ToolMessage("Functions:\n  def register...")] ← 5条
         │ 循环回 agent
         ▼
Step 3 后: [+ AIMessage("FINISH\n代码已生成...")]         ← 6条
         │ final_output 非空 → __end__
         ▼
子图返回 Supervisor
═══════════════════════════════════════════════════════════════
```

**四个 Agent 的 ReAct 轮数对比**:

| Agent | 轮数 | 调用的工具 | 最终状态 |
|-------|------|-----------|---------|
| CodeGen | 3 轮 (Agent→Tool→Agent→Tool→Agent→FINISH) | fs_write_file, ast_parse_python | final_output = 代码 + 说明 |
| Review | 3 轮 | fs_read_file, ast_parse_python, vecdb_search | final_output = 审查报告 |
| TestGen | 4 轮 | fs_read_file, ast_parse_python, sandbox_run_tests (HITL) | final_output = 测试报告 |
| Report | 2 轮 | fs_read_file, vecdb_search | final_output = 分析报告 |

---

#### 5.4.7 阶段六：MCP 工具层 — 工具调用与返回

**入口文件**: `src/mcp_layer/client.py` — `execute_tool()`, `src/mcp_layer/tools/*.py`

```
┌─────────────────────────────────────────────────────────────┐
│  MCP Client 统一路由                                         │
├─────────────────────────────────────────────────────────────┤
│  Tool Executor Node 调用:                                    │
│    result = await mcp.execute_tool("fs_write_file", params)  │
│                                                             │
│  MCPClient.execute_tool() 内部:                              │
│    if tool_name.startswith("fs_"):                           │
│      return await self.fs.execute(tool_name, params)         │
│    elif tool_name.startswith("ast_"):                        │
│      return await self.ast.execute(tool_name, params)        │
│    elif tool_name.startswith("sandbox_"):                    │
│      return await self.sandbox.execute(tool_name, params)    │
│    elif tool_name.startswith("vecdb_"):                      │
│      return await self.vec.execute(tool_name, params)        │
│                                                             │
│  本次: tool_name="fs_write_file" → fs.execute(...)           │
└─────────────────────────────────────────────────────────────┘

┌─────────────────────────────────────────────────────────────┐
│  FileSystemTools: fs_write_file 详细处理                      │
├─────────────────────────────────────────────────────────────┤
│  FileSystemTools._write_file(params):                        │
│                                                             │
│  ① 路径解析与沙箱检查:                                       │
│    path = self._resolve("user_registration.py")              │
│    → resolved = Path(sandbox_dir / "user_registration.py")   │
│    → = Path("E:/.../data/sandbox/user_registration.py")     │
│                                                             │
│    _resolve() 安全检查:                                      │
│      if not str(resolved).startswith(str(self._root)):       │
│        raise ValueError("Path escapes sandbox")              │
│    → 通过 ✓                                                  │
│                                                             │
│  ② 创建父目录:                                               │
│    path.parent.mkdir(parents=True, exist_ok=True)            │
│                                                             │
│  ③ 写入内容:                                                 │
│    path.write_text(params["content"], encoding="utf-8")      │
│                                                             │
│  ④ 返回结果:                                                 │
│    return "File written: user_registration.py (2347 bytes)"  │
└─────────────────────────────────────────────────────────────┘

┌─────────────────────────────────────────────────────────────┐
│  各工具的数据输入/输出规范                                    │
├─────────────────────────────────────────────────────────────┤
│                                                             │
│  fs_read_file:                                              │
│    IN:  {"path": "user_registration.py"}                     │
│    OUT: "import re\nimport hashlib\n\nclass UserReg..."      │
│    安全: _resolve() 沙箱限制 + 10MB 大小限制                 │
│                                                             │
│  ast_parse_python:                                          │
│    IN:  {"code": "import re\n..."}                           │
│    OUT: "Functions:\n  def register_user(...)\nClasses:..."  │
│    安全: ast.parse() 编译时检查，SyntaxError → 错误信息      │
│                                                             │
│  sandbox_run_tests:                                         │
│    IN:  {"test_code": "def test_...", "source_code": "..."}  │
│    OUT: "4 passed, 1 failed\n[exit code: 1]"                │
│    安全: 🔴 需要 HITL 审批                                   │
│          subprocess/docker 隔离执行                          │
│          超时: 60s                                           │
│                                                             │
│  vecdb_search:                                              │
│    IN:  {"query": "文件上传安全最佳实践", "top_k": 3}        │
│    OUT: "[1] score=0.923 | review_20260810...\n      ..."    │
│    安全: 仅读操作，不需要审批                                │
└─────────────────────────────────────────────────────────────┘
```

**MCP 工具调用频率统计** (本任务全过程):

```
┌─────────────────────────────────────────────────────────┐
│ 工具                 调用次数    Agent            审批   │
├─────────────────────────────────────────────────────────┤
│ fs_write_file            1      CodeGen           No    │
│ fs_read_file             4      Review/TestGen/   No    │
│                                 Report x2                │
│ ast_parse_python         2      CodeGen/Review    No    │
│ ast_get_function_info    1      Review            No    │
│ vecdb_search             2      Review/Report     No    │
│ sandbox_run_tests        1      TestGen           YES 🔴│
├─────────────────────────────────────────────────────────┤
│ 总计                    11 次                           │
└─────────────────────────────────────────────────────────┘
```

---

#### 5.4.8 阶段七：HITL 审批 — 中断与恢复

**入口文件**: `src/hitl/approval.py` — `request_approval()`

> 以下发生在 TestGen Agent 的 Tool Executor Node 中，当尝试调用 `sandbox_run_tests` 时。

```
┌─────────────────────────────────────────────────────────────┐
│  步骤 7.1: 审批触发                                          │
├─────────────────────────────────────────────────────────────┤
│  Tool Executor Node:                                        │
│    tool_name = "sandbox_run_tests"                          │
│    approval_tools = {"sandbox_exec_python",                 │
│                      "sandbox_run_tests", ...}              │
│    → "sandbox_run_tests" IN approval_tools → 需要审批!      │
│                                                             │
│  调用 HITLManager.request_approval():                        │
│    approval = await hitl.request_approval(                   │
│      tool_name   = "sandbox_run_tests",                      │
│      tool_params = {                                         │
│        "test_code": "def test_register_valid_user():...",    │
│        "source_code": "import re\n..."                       │
│      },                                                     │
│      session_id  = "a1b2c3d4-...",                           │
│      user_id     = "zhangsan"                                │
│    )                                                        │
└─────────────────────────────────────────────────────────────┘

┌─────────────────────────────────────────────────────────────┐
│  步骤 7.2: LangGraph interrupt() — 图执行暂停                │
├─────────────────────────────────────────────────────────────┤
│  HITLManager.request_approval() 内部:                        │
│                                                             │
│  ① 创建 ApprovalRequest:                                     │
│    request_id = uuid4() = "req-7f3a2b1c-..."                │
│    approval = ApprovalRequest(                               │
│      request_id  = "req-7f3a2b1c-...",                       │
│      tool_name   = "sandbox_run_tests",                      │
│      tool_params = {"test_code": "...", "source_code": "..."},│
│      reason      = "Tool 'sandbox_run_tests' requires ...",│
│      session_id  = "a1b2c3d4-...",                           │
│      status      = PENDING                                   │
│    )                                                        │
│                                                             │
│  ② 存入待审批列表:                                           │
│    self._pending["req-7f3a2b1c-..."] = approval             │
│                                                             │
│  ③ 调用 LangGraph interrupt():                               │
│    decision = interrupt({                                    │
│      "type": "hitl_approval",                                │
│      "request_id": "req-7f3a2b1c-...",                       │
│      "tool_name": "sandbox_run_tests",                       │
│      "tool_params": {"test_code": "...", ...},               │
│      "reason": "Tool requires human approval",               │
│      "session_id": "a1b2c3d4-..."                            │
│    })                                                       │
│                                                             │
│  ⚠️ interrupt() 的效果:                                      │
│    1. LangGraph 暂停当前图执行                                │
│    2. 当前状态自动持久化到 PostgreSQL Checkpointer           │
│    3. ainvoke() 返回当前已累积的状态                          │
│    4. 状态中包含 __interrupt__ 标记                          │
│                                                             │
│  此时 Supervisor.ainvoke() 暂未返回最终结果                   │
│  而是返回一个包含 interrupt 信息的状态                        │
│  (具体行为取决于 LangGraph 版本和 checkpointer 配置)         │
└─────────────────────────────────────────────────────────────┘

┌─────────────────────────────────────────────────────────────┐
│  步骤 7.3: 人工审批操作                                       │
├─────────────────────────────────────────────────────────────┤
│  管理员查看待审批列表:                                        │
│    GET /api/approvals                                        │
│    → {                                                       │
│        "count": 1,                                           │
│        "requests": [{                                        │
│          "request_id": "req-7f3a2b1c-...",                   │
│          "tool_name": "sandbox_run_tests",                   │
│          "tool_params": {"test_code": "...", ...},           │
│          "reason": "Tool requires human approval",           │
│          "session_id": "a1b2c3d4-...",                       │
│          "status": "pending"                                 │
│        }]                                                    │
│      }                                                       │
│                                                             │
│  管理员审批通过:                                              │
│    POST /api/approvals                                       │
│    {"request_id": "req-7f3a2b1c-...",                        │
│     "action": "approve",                                     │
│     "comment": "测试用例合理，批准在沙箱中执行"}              │
│                                                             │
│  HITLManager.approve() 处理:                                 │
│    → 更新 approval.status = APPROVED                         │
│    → 准备 Command(resume={"approved": true, ...})            │
└─────────────────────────────────────────────────────────────┘

┌─────────────────────────────────────────────────────────────┐
│  步骤 7.4: Command(resume) — 恢复执行                         │
├─────────────────────────────────────────────────────────────┤
│  外部系统通过 LangGraph 的 Command 机制恢复:                   │
│                                                             │
│  from langgraph.types import Command                         │
│                                                             │
│  await supervisor.ainvoke(                                   │
│    Command(resume={                                          │
│      "approved": True,                                       │
│      "comment": "测试用例合理，批准在沙箱中执行"              │
│    }),                                                       │
│    config={"configurable": {"thread_id": "a1b2c3d4-..."}}    │
│  )                                                          │
│                                                             │
│  恢复效果:                                                    │
│    1. LangGraph 从 PostgreSQL 读取 thread 的最新 checkpoint   │
│    2. 恢复到 interrupt() 前的状态                             │
│    3. 将 Command(resume=...) 的值赋给 decision               │
│    4. 继续执行 Tool Executor Node 的后续逻辑                  │
│                                                             │
│  HITLManager.request_approval() 后续逻辑:                     │
│    → decision = {"approved": True, "comment": "..."}          │
│    → approval.status = APPROVED                              │
│    → 返回 approval (状态为 APPROVED)                          │
│                                                             │
│  Tool Executor Node 继续:                                     │
│    → approval.status == APPROVED → 不跳过，继续执行工具       │
│    → result = await sandbox.execute("sandbox_run_tests", ...)│
│    → 沙箱执行: 4/5 passed                                    │
│    → ToolMessage("4 passed, 1 failed\n...")                  │
│    → 返回 Agent Node 继续推理                                │
└─────────────────────────────────────────────────────────────┘

┌─────────────────────────────────────────────────────────────┐
│  HITL 审批的核心数据结构流转                                  │
├─────────────────────────────────────────────────────────────┤
│                                                             │
│  ApprovalRequest 生命周期:                                   │
│  ┌──────────────────────────────────────────────────────┐   │
│  │ request_id:  "req-7f3a2b1c-..."                       │   │
│  │ tool_name:   "sandbox_run_tests"                      │   │
│  │ session_id:  "a1b2c3d4-..."                           │   │
│  │                                                      │   │
│  │ status: PENDING  →  APPROVED  (或 REJECTED/TIMEOUT)  │   │
│  │ created_at:  "2026-08-11T10:01:15.000Z"               │   │
│  │ resolved_at: null → "2026-08-11T10:01:45.000Z"        │   │
│  │ reviewer_comment: "" → "测试用例合理，批准执行"        │   │
│  └──────────────────────────────────────────────────────┘   │
│                                                             │
│  若超时 (HITL_TIMEOUT_SECONDS=300s 内未审批):                │
│    → 可配置为自动拒绝或自动通过                               │
│    → 本系统默认策略: 超时视为 REJECTED                        │
│    → Tool Executor 跳过该工具调用                             │
│    → 向 Agent 返回 "Tool execution rejected by timeout"      │
└─────────────────────────────────────────────────────────────┘
```

---

#### 5.4.9 阶段八：Checkpoint 持久化 — 状态快照与恢复

**入口文件**: `src/checkpoint/postgres_checkpointer.py`

```
┌─────────────────────────────────────────────────────────────┐
│  Checkpoint 自动触发时机                                      │
├─────────────────────────────────────────────────────────────┤
│  LangGraph 在每次节点执行完成后自动调用 checkpointer.put():   │
│                                                             │
│  本任务全程的 checkpoint 时间线:                              │
│  ┌──────────────────────────────────────────────────────┐   │
│  │ #  节点               thread_id      状态快照         │   │
│  │ ─────────────────────────────────────────────────── │   │
│  │ 0  START → router      a1b2c3d4...   MainState(初始) │   │
│  │ 1  router → codegen    a1b2c3d4...   + route决策     │   │
│  │ 2  codegen.agent#1     a1b2c3d4...   + AIMessage     │   │
│  │ 3  codegen.tool#1      a1b2c3d4...   + ToolMessage   │   │
│  │ 4  codegen.agent#2     a1b2c3d4...   + AIMessage     │   │
│  │ 5  codegen.tool#2      a1b2c3d4...   + ToolMessage   │   │
│  │ 6  codegen.agent#3     a1b2c3d4...   + FINISH msg    │   │
│  │ 7  codegen → router    a1b2c3d4...   子图结果merge    │   │
│  │ 8  router → review     a1b2c3d4...   + route决策     │   │
│  │ 9  review.agent#1      a1b2c3d4...   + AIMessage     │   │
│  │ 10 review.tool#1       a1b2c3d4...   + ToolMessage   │   │
│  │ ... (后续节点类似)                                    │   │
│  │ N  finish → END        a1b2c3d4...   最终完整状态    │   │
│  └──────────────────────────────────────────────────────┘   │
│                                                             │
│  每个 checkpoint 包含:                                        │
│    - 完整的 MainState 序列化字节                              │
│    - parent_checkpoint_id (形成链)                           │
│    - metadata (时间戳、节点名等)                              │
└─────────────────────────────────────────────────────────────┘

┌─────────────────────────────────────────────────────────────┐
│  PostgreSQL 存储细节                                          │
├─────────────────────────────────────────────────────────────┤
│  假设 thread_id = "a1b2c3d4-e5f6-7890-abcd-ef1234567890"    │
│                                                             │
│  checkpoints 表中的一条记录 (checkpoint #6, codegen完成时):   │
│  ┌──────────────────────────────────────────────────────┐   │
│  │ thread_id:            "a1b2c3d4-..."                  │   │
│  │ checkpoint_ns:        ""       (默认命名空间)         │   │
│  │ checkpoint_id:        "1ef8a3b2-..."  (UUID)         │   │
│  │ parent_checkpoint_id: "1ef8a3b1-..."  (上一步的ID)   │   │
│  │ type:                 "state"                         │   │
│  │ checkpoint (BYTEA):   <pickle 序列化的 MainState>     │   │
│  │  解码后大致为:                                        │   │
│  │  {                                                    │   │
│  │    "messages": [                                       │   │
│  │      SystemMessage("你是一个专业的代码生成Agent..."),  │   │
│  │      HumanMessage("任务: 开发用户注册模块..."),        │   │
│  │      AIMessage("我将生成代码..."),                    │   │
│  │      ToolMessage("File written: ..."),               │   │
│  │      AIMessage("验证代码..."),                        │   │
│  │      ToolMessage("Functions:\n  def register..."),   │   │
│  │      AIMessage("FINISH\n代码已生成...")               │   │
│  │    ],                                                 │   │
│  │    "session_id": "a1b2c3d4-...",                       │   │
│  │    "final_output": "代码已生成并验证通过...",          │   │
│  │    "step_count": 1,                                   │   │
│  │    "route_history": ["codegen"],                       │   │
│  │    ...                                                │   │
│  │  }                                                    │   │
│  │ metadata (BYTEA):     {"node": "codegen", ...}        │   │
│  │ created_at:           2026-08-11 10:00:08.456+00     │   │
│  └──────────────────────────────────────────────────────┘   │
│                                                             │
│  checkpoint_writes 表 (WAL 写入日志):                        │
│    - 每个 channel 的每次写入独立记录                          │
│    - 用于增量恢复 (而非从完整快照恢复)                       │
│                                                             │
│  checkpoint_blobs 表 (大对象存储):                            │
│    - 存储较大的序列化状态 blob                                │
│    - 按 channel + version 索引                               │
└─────────────────────────────────────────────────────────────┘

┌─────────────────────────────────────────────────────────────┐
│  故障恢复场景                                                │
├─────────────────────────────────────────────────────────────┤
│  场景: 在 TestGen Agent 的 HITL 审批等待期间，Worker 进程崩溃 │
│                                                             │
│  恢复流程:                                                   │
│  1. Reclaimer (30s间隔) 检测到消息在 PEL 中超过 120s          │
│     → XCLAIM 回收消息                                        │
│     → 重新 XADD 到 Stream (retry+1)                          │
│                                                             │
│  2. 新 Worker 取到任务                                       │
│     → 使用相同的 thread_id = "a1b2c3d4-..."                  │
│     → LangGraph 检测到该 thread 已有 checkpoint               │
│     → 从最新 checkpoint 恢复状态                              │
│     → 恢复到 interrupt() 处                                  │
│     → 等待人工审批 (或超时自动处理)                           │
│                                                             │
│  3. PostgreSQL 不可用时的降级:                                │
│     → CheckpointManager 捕获异常                             │
│     → 自动切换到 SQLite:                                     │
│       SqliteSaver.from_conn_string("data/checkpoints.db")    │
│     → 功能不变，仅存储位置改变                                │
└─────────────────────────────────────────────────────────────┘
```

---

#### 5.4.10 阶段九：长期记忆写入 — ChromaDB 语义存储

**入口文件**: `src/memory/chroma_manager.py`

```
┌─────────────────────────────────────────────────────────────┐
│  记忆写入时机 (Supervisor._run_subgraph 完成时)               │
├─────────────────────────────────────────────────────────────┤
│  每个 Agent 子图执行完成后:                                   │
│                                                             │
│  memory = get_memory_manager()                               │
│  await memory.store_session_summary(                         │
│    session_id = "a1b2c3d4-...",                               │
│    summary    = "[codegen] 代码已生成并验证通过。\n             │
│                  文件: user_registration.py (2347 bytes)\n   │
│                  包含: UserRegistration类, register_user...",│
│    task_type  = "codegen"                                    │
│  )                                                          │
└─────────────────────────────────────────────────────────────┘

┌─────────────────────────────────────────────────────────────┐
│  ChromaDB 内部处理                                            │
├─────────────────────────────────────────────────────────────┤
│  store_session_summary() → store_memory()                    │
│                                                             │
│  ① 生成 memory_id:                                           │
│    memory_id = uuid4() = "mem-9c8d7e6f-..."                  │
│                                                             │
│  ② 构建 metadata:                                            │
│    meta = {                                                  │
│      "type": "session_summary",                              │
│      "session_id": "a1b2c3d4-...",                           │
│      "task_type": "codegen",                                 │
│      "timestamp": "2026-08-11T10:00:10.000Z"                 │
│    }                                                        │
│                                                             │
│  ③ 写入 collection:                                          │
│    collection.add(                                           │
│      documents = ["[codegen] 代码已生成并验证通过..."],       │
│      metadatas = [{...}],                                    │
│      ids       = ["mem-9c8d7e6f-..."]                        │
│    )                                                        │
│                                                             │
│  ChromaDB 内部流程:                                          │
│    → 将 document 文本转换为 embedding 向量                    │
│    → 存入 HNSW 索引 (cosine 距离度量)                        │
│    → 持久化到磁盘: ./data/chroma_db/                         │
│                                                             │
│  本任务全程写入 4 条记忆 (每个 Agent 完成时一条):              │
│  ┌──────────────────────────────────────────────────────┐   │
│  │ mem-1: [codegen] 代码已生成...                        │   │
│  │ mem-2: [review] 审查报告: critical=1, high=2, ...     │   │
│  │ mem-3: [testgen] 测试完成: 4/5 passed, 覆盖率85%      │   │
│  │ mem-4: [report] 分析报告: 大文件测试超时需优化...     │   │
│  └──────────────────────────────────────────────────────┘   │
│                                                             │
│  Finish Node 完成时额外写入最终汇总:                          │
│  ┌──────────────────────────────────────────────────────┐   │
│  │ mem-5: FINAL: 用户注册模块开发完成。                   │   │
│  │         代码(user_registration.py)、审查报告、          │   │
│  │         测试用例、分析报告 均已生成。                  │   │
│  └──────────────────────────────────────────────────────┘   │
└─────────────────────────────────────────────────────────────┘

┌─────────────────────────────────────────────────────────────┐
│  记忆检索示例 (后续任务可用)                                  │
├─────────────────────────────────────────────────────────────┤
│  未来另一个用户提交:                                          │
│  "开发一个登录模块，需要审查和测试"                           │
│                                                             │
│  Review Agent 执行前:                                        │
│    experiences = await memory.get_relevant_experience(       │
│      task_description = "开发登录模块，审查安全性",          │
│      n = 3                                                  │
│    )                                                        │
│                                                             │
│  ChromaDB 语义检索:                                          │
│    → 将查询文本 embedding                                     │
│    → 在 collection 中 cosine 最近邻搜索                       │
│    → 返回 top-3:                                             │
│      [                                                        │
│        {content: "[review] 审查报告: critical=缺少文件类型...",│
│         score: 0.87,  ← 与登录模块安全审查高度相关            │
│         metadata: {session_id: "a1b2c3d4-...", ...}},        │
│        {content: "[codegen] 代码已生成: UserRegistration类...",│
│         score: 0.72,                                         │
│         metadata: {...}},                                    │
│        {content: "[testgen] 测试报告: 4/5 passed...",         │
│         score: 0.65,                                         │
│         metadata: {...}}                                     │
│      ]                                                      │
│                                                             │
│  → 这些历史经验注入到 Review Agent 的上下文中                 │
│  → Agent 参考历史审查结果，避免重复错误                       │
└─────────────────────────────────────────────────────────────┘
```

---

#### 5.4.11 阶段十：结果回写与用户查询

**入口文件**: `src/worker/pool.py` — `_process_task()` 结尾, `src/api/main.py` — `get_task_status()`

```
┌─────────────────────────────────────────────────────────────┐
│  步骤 10.1: Supervisor 返回最终结果                            │
├─────────────────────────────────────────────────────────────┤
│  supervisor.ainvoke() 返回 (在 timeout 内):                   │
│                                                             │
│  result = {                                                 │
│    "messages": [                                            │
│      AIMessage("[CODEGEN]: 代码已生成..."),                  │
│      AIMessage("[REVIEW]: 审查报告..."),                     │
│      AIMessage("[TESTGEN]: 测试完成..."),                    │
│      AIMessage("[REPORT]: 分析报告...")                      │
│    ],                                                       │
│    "final_output": "全部任务完成。\n                          │
│      1. 代码: user_registration.py (2347 bytes)\n           │
│      2. 审查: 1 critical, 2 high, 1 medium\n               │
│      3. 测试: 4/5 passed, 覆盖率 85%\n                      │
│      4. 分析: 大文件测试超时，建议调整超时参数",             │
│    "route_history": ["codegen","review","testgen","report",  │
│                      "finish"],                              │
│    "step_count": 5,                                         │
│    "error_count": 0,                                        │
│    "session_id": "a1b2c3d4-..."                              │
│  }                                                          │
│                                                             │
│  Worker 提取 final_output:                                    │
│    final_output = result.get("final_output", "No output")    │
└─────────────────────────────────────────────────────────────┘

┌─────────────────────────────────────────────────────────────┐
│  步骤 10.2: 更新 Redis Hash 为 completed                      │
├─────────────────────────────────────────────────────────────┤
│  Redis 命令:                                                 │
│    HSET task:a1b2c3d4-...                                   │
│      status      "completed"                                │
│      result      "全部任务完成。\n1. 代码: user_regist..."   │
│      error       ""                                         │
│      updated_at  "2026-08-11T10:02:01.000Z"                  │
│                                                             │
│  此时的 Hash 完整内容:                                        │
│  ┌──────────────────────────────────────────────────────┐   │
│  │ Key: task:a1b2c3d4-e5f6-7890-abcd-ef1234567890       │   │
│  │ ├── status:     "completed"                          │   │
│  │ ├── result:     "全部任务完成。\n1. 代码: ..."        │   │
│  │ ├── error:      ""                                   │   │
│  │ ├── created_at: "2026-08-11T10:00:01.123Z"            │   │
│  │ └── updated_at: "2026-08-11T10:02:01.000Z"            │   │
│  │ TTL: 86335 秒 (剩余 ~24小时)                          │   │
│  └──────────────────────────────────────────────────────┘   │
└─────────────────────────────────────────────────────────────┘

┌─────────────────────────────────────────────────────────────┐
│  步骤 10.3: XACK 消息确认 + Semaphore 释放                     │
├─────────────────────────────────────────────────────────────┤
│  Redis 命令:                                                 │
│    XACK agent:task:stream agent-workers 1691748001123-0     │
│                                                             │
│  效果:                                                       │
│    → 从 Consumer Group 的 PEL 中移除该消息                    │
│    → 消息仍在 Stream 中 (直到 MAXLEN 修剪)                    │
│    → 不会被 Reclaimer 误判为超时                              │
│                                                             │
│  semaphore.release():                                        │
│    semaphore._value: 1 → 2                                  │
│    → 若有等待中的任务，唤醒一个                                │
└─────────────────────────────────────────────────────────────┘

┌─────────────────────────────────────────────────────────────┐
│  步骤 10.4: 用户轮询结果                                      │
├─────────────────────────────────────────────────────────────┤
│  用户 (张三) 查询任务状态:                                     │
│    GET /api/tasks/a1b2c3d4-e5f6-7890-abcd-ef1234567890      │
│                                                             │
│  FastAPI get_task_status() 处理:                              │
│    → Redis HGETALL task:a1b2c3d4-...                        │
│    → 返回:                                                   │
│  {                                                          │
│    "task_id": "a1b2c3d4-e5f6-7890-abcd-ef1234567890",      │
│    "status": "completed",                                   │
│    "result": "全部任务完成。\n1. 代码: user_regist...",      │
│    "error": "",                                             │
│    "created_at": "2026-08-11T10:00:01.123Z",                 │
│    "updated_at": "2026-08-11T10:02:01.000Z"                  │
│  }                                                          │
│                                                             │
│  用户获得完整产出物 ✓                                         │
└─────────────────────────────────────────────────────────────┘
```

---

#### 5.4.12 全链路数据快照对照表

下表展示用户任务 "开发一个用户注册模块" 在各阶段结束时的数据状态：

```
═══════════════════════════════════════════════════════════════════════════════════════
  阶段  │ 时刻       │ 位置                │ 关键数据状态
═══════════════════════════════════════════════════════════════════════════════════════
  T0    │ 10:00:01.0 │ HTTP Request Body   │ {"task_description":"开发...","task_type":"codegen"}
────────┼───────────┼─────────────────────┼───────────────────────────────────────────
  T1    │ 10:00:01.1 │ Redis Stream        │ 消息ID:1691748001123-0, status=pending
        │            │ Redis Hash          │ task:a1b2c3d4... → status=pending
        │            │ HTTP Response       │ {"task_id":"a1b2c3d4...","status":"pending"}
────────┼───────────┼─────────────────────┼───────────────────────────────────────────
  T2    │ 10:00:01.5 │ Worker-0 内存       │ task对象含_msg_id, Semaphore acquired ✓
        │            │ Redis Hash          │ status=processing
        │            │ MainState (初始)    │ messages=[], step_count=0, error_count=0
        │            │ PostgreSQL CP       │ checkpoint #0: 空状态快照
────────┼───────────┼─────────────────────┼───────────────────────────────────────────
  T3    │ 10:00:02.0 │ Router Node         │ current_agent="codegen", route_history=["codegen"]
        │            │ SubGraphState       │ messages=[], sub_task="开发...", steps=0
        │            │ PostgreSQL CP       │ checkpoint #1: 含路由决策
────────┼───────────┼─────────────────────┼───────────────────────────────────────────
  T4    │ 10:00:05.0 │ CodeGen Agent #1    │ LLM输出: "我将生成代码...\n{fs_write_file}"
        │            │ SubGraphState       │ messages=[SystemMsg,HumanMsg,AIMsg]
────────┼───────────┼─────────────────────┼───────────────────────────────────────────
  T5    │ 10:00:05.1 │ CodeGen Tool #1     │ MCP: fs_write_file → "File written (2347 bytes)"
        │            │ 磁盘               │ data/sandbox/user_registration.py 已创建
────────┼───────────┼─────────────────────┼───────────────────────────────────────────
  T6    │ 10:00:07.0 │ CodeGen Agent #2    │ LLM输出: "验证代码...\n{ast_parse_python}"
────────┼───────────┼─────────────────────┼───────────────────────────────────────────
  T7    │ 10:00:07.1 │ CodeGen Tool #2     │ AST: "Functions: def register_user..."
────────┼───────────┼─────────────────────┼───────────────────────────────────────────
  T8    │ 10:00:09.0 │ CodeGen Agent #3    │ LLM输出: "FINISH\n代码已生成并验证通过..."
        │            │ SubGraphState       │ final_output="代码已生成并验证通过..."
        │            │ ChromaDB            │ mem-1: [codegen] 摘要已写入
────────┼───────────┼─────────────────────┼───────────────────────────────────────────
  T9    │ 10:00:09.5 │ Router Node #2      │ LLM决策: "review" (代码已生成→需审查)
        │            │ MainState           │ messages=[AIMsg(CODEGEN:...)], step_count=2
────────┼───────────┼─────────────────────┼───────────────────────────────────────────
  T10   │ 10:00:25.0 │ Review Agent        │ 3轮ReAct: fs_read_file, ast_parse, vecdb_search
        │            │ MainState           │ messages=[..., AIMsg(REVIEW: 审查报告)]
        │            │ ChromaDB            │ mem-2: [review] 摘要已写入
────────┼───────────┼─────────────────────┼───────────────────────────────────────────
  T11   │ 10:00:26.0 │ Router Node #3      │ LLM决策: "testgen"
────────┼───────────┼─────────────────────┼───────────────────────────────────────────
  T12   │ 10:00:40.0 │ TestGen Tool #3     │ 🔴 HITL触发: sandbox_run_tests 需审批
        │            │ ApprovalRequest     │ request_id="req-7f3a...", status=PENDING
        │            │ LangGraph           │ interrupt() 暂停, 状态持久化到PG
────────┼───────────┼─────────────────────┼───────────────────────────────────────────
  T13   │ 10:00:45.0 │ 外部API             │ POST /api/approvals {"action":"approve"}
        │            │ LangGraph           │ Command(resume={approved:true}) 恢复
────────┼───────────┼─────────────────────┼───────────────────────────────────────────
  T14   │ 10:00:46.0 │ TestGen Tool #3     │ 沙箱: "4 passed, 1 failed"
        │            │ SubGraphState       │ steps=4, final_output="测试报告..."
────────┼───────────┼─────────────────────┼───────────────────────────────────────────
  T15   │ 10:01:00.0 │ Report Agent        │ 2轮ReAct: fs_read_file, vecdb_search
        │            │ MainState           │ messages=[..., AIMsg(REPORT: 分析报告)]
────────┼───────────┼─────────────────────┼───────────────────────────────────────────
  T16   │ 10:01:01.0 │ Router Node #5      │ LLM决策: "finish"
────────┼───────────┼─────────────────────┼───────────────────────────────────────────
  T17   │ 10:01:01.5 │ Finish Node         │ final_output 汇总, ChromaDB mem-5 (FINAL)
        │            │ PostgreSQL CP       │ checkpoint #N: 最终完整状态
────────┼───────────┼─────────────────────┼───────────────────────────────────────────
  T18   │ 10:01:01.6 │ Redis Hash          │ status=completed, result="全部任务完成..."
        │            │ Redis Stream        │ XACK 1691748001123-0
        │            │ Worker              │ semaphore.release(), 就绪下一个任务
────────┼───────────┼─────────────────────┼───────────────────────────────────────────
  T19   │ 10:01:30.0 │ 用户 GET 查询        │ {"status":"completed", "result":"全部..."}
═══════════════════════════════════════════════════════════════════════════════════════

总耗时: ~60s (不含 HITL 审批等待时间)
涉及存储: Redis ×2 (Stream + Hash), PostgreSQL (checkpoints), ChromaDB (memories), 磁盘 (sandbox文件)
LLM 调用: ~12次 (4次Router + 8次Agent推理)
MCP 调用: 11次 (详见5.4.7统计表)
HITL 审批: 1次
```

---

## 6. 并发场景实例分析

### 6.1 场景设定

**三个用户同时提交不同类型任务：**

| 用户 | 任务描述 | task_type | 复杂度 |
|------|---------|-----------|--------|
| **Alice** | "编写一个二分查找函数，包含完整的异常处理" | `codegen` | 简单（单 Agent） |
| **Bob** | "审查这个用户管理模块的代码安全性和性能问题" | `review` | 简单（单 Agent） |
| **Charlie** | "开发一个文件上传功能，需要代码生成、安全审查、测试用例、并分析测试报告" | `codegen` | 复杂（多 Agent 协作） |

### 6.2 三用户并发时序图

```mermaid
sequenceDiagram
    participant A as 👤 Alice
    participant B as 👤 Bob
    participant C as 👤 Charlie
    participant API as 🔌 FastAPI (50 req/s)
    participant Q as 📨 Redis Streams
    participant W0 as ⚙️ Worker-0
    participant W1 as ⚙️ Worker-1
    participant S as 🧠 Supervisor
    participant LLM as 🏗️ Ollama (Semaphore=2)

    Note over A,C: T=0s: 三人几乎同时提交任务

    A->>API: POST task_A (codegen)
    B->>API: POST task_B (review)
    C->>API: POST task_C (复杂)

    API->>API: Rate Limit 检查 (3 < 50 ✓)
    API->>Q: XADD task_A
    API->>Q: XADD task_B
    API->>Q: XADD task_C
    API-->>A: task_id=A, status=pending
    API-->>B: task_id=B, status=pending
    API-->>C: task_id=C, status=pending

    Note over W0,W1: T=0.1s: Workers 开始消费

    W0->>Q: XREADGROUP (取 task_A)
    W1->>Q: XREADGROUP (取 task_B)
    Q-->>W0: task_A
    Q-->>W1: task_B

    Note over LLM: T=0.2s: W0 和 W1 同时获取 Semaphore

    par Worker-0 执行 Alice 的 task_A
        W0->>W0: semaphore.acquire() ✓
        W0->>LLM: Router 决策 → "codegen"
        LLM-->>W0: 路由结果
        W0->>S: 执行 CodeGen SubGraph
        
        loop ReAct Loop (3轮)
            W0->>LLM: Agent 推理
            LLM-->>W0: tool_calls
            W0->>W0: 执行工具
        end
        
        W0->>W0: FINISH → final_output
        W0->>Q: 更新 task_A 状态 = completed
        W0->>W0: semaphore.release()
    and Worker-1 执行 Bob 的 task_B
        W1->>W1: semaphore.acquire() ✓
        W1->>LLM: Router 决策 → "review"
        LLM-->>W1: 路由结果
        W1->>S: 执行 Review SubGraph
        
        loop ReAct Loop (2轮)
            W1->>LLM: Agent 推理
            LLM-->>W1: tool_calls
            W1->>W1: 执行工具 (AST分析)
        end
        
        W1->>W1: FINISH → 审查报告
        W1->>Q: 更新 task_B 状态 = completed
        W1->>W1: semaphore.release()
    end

    Note over W0,W1: T=15s: task_A, task_B 完成
    Note over W0,W1: Charlie 的 task_C 仍在队列等待

    Note over Q: T=15s: task_C 出队

    W0->>Q: XREADGROUP (取到 task_C)
    
    Note over LLM: W0 获取 Semaphore 执行 task_C
    
    W0->>W0: semaphore.acquire() ✓
    
    rect rgb(240, 255, 240)
        Note over W0,S: Step 1: CodeGen
        W0->>LLM: Router → "codegen"
        W0->>S: 执行 CodeGen Agent
        W0->>W0: 生成文件上传代码 → 完成
    end
    
    rect rgb(255, 245, 230)
        Note over W0,S: Step 2: Review
        W0->>LLM: Router → "review"
        W0->>S: 执行 Review Agent
        W0->>W0: 安全审查 → 发现 SQL 注入风险
    end
    
    rect rgb(230, 240, 255)
        Note over W0,S: Step 3: TestGen
        W0->>LLM: Router → "testgen"
        W0->>S: 执行 TestGen Agent
        
        W0->>W0: 需要沙箱执行 → HITL 审批!
        Note over W0: LangGraph interrupt() 暂停
        Note over W0: 等待人工审批...
        Note over W0: 审批通过 → Command(resume)
        
        W0->>W0: 测试执行完成
    end
    
    rect rgb(255, 230, 245)
        Note over W0,S: Step 4: Report
        W0->>LLM: Router → "report"
        W0->>S: 执行 Report Agent
        W0->>W0: 分析测试结果 → 报告
    end
    
    rect rgb(245, 245, 245)
        Note over W0,S: Step 5: Finish
        W0->>LLM: Router → "finish"
        W0->>W0: 汇总最终结果
    end
    
    W0->>W0: semaphore.release()
    W0->>Q: 更新 task_C = completed
    
    Note over A,C: T=120s: 全部任务完成

    A->>API: GET /api/tasks/A
    API-->>A: result: "二分查找代码..."
    
    B->>API: GET /api/tasks/B
    API-->>B: result: "审查报告..."
    
    C->>API: GET /api/tasks/C
    API-->>C: result: "全部产出物..."
```

### 6.3 各模块详细处理过程

#### 6.3.1 T=0s: API 接入层处理

```
┌─────────────────────────────────────────────────────────────┐
│              API Layer — 三请求并发处理                       │
├─────────────────────────────────────────────────────────────┤
│                                                             │
│  FastAPI event loop 同时接收三个 POST 请求:                  │
│                                                             │
│  Request A (Alice):                                         │
│    → slowapi 检查: 该 IP 请求数 < 50/s ✓                    │
│    → 生成 UUID: task_id_A                                   │
│    → Redis XADD agent:task:stream {task_data_A}             │
│    → Redis HSET task:task_id_A {status: "pending", ...}     │
│    → 返回: {"task_id": task_id_A, "status": "pending"}      │
│                                                             │
│  Request B (Bob):                                           │
│    → 同上流程，task_id_B                                     │
│                                                             │
│  Request C (Charlie):                                       │
│    → 同上流程，task_id_C                                     │
│                                                             │
│  耗时: ~5ms / 请求 (纯 Redis 写入)                          │
│  并发: 三个请求并行处理，互不阻塞                            │
└─────────────────────────────────────────────────────────────┘
```

#### 6.3.2 T=0.1s: 队列层分发

```
┌─────────────────────────────────────────────────────────────┐
│            Redis Streams — 消费者组分发                       │
├─────────────────────────────────────────────────────────────┤
│                                                             │
│  Stream: agent:task:stream                                  │
│  ┌──────────────────────────────────────────────────────┐   │
│  │ 1680-A │ {task_id_A, type:codegen, desc:二分查找}    │   │
│  │ 1680-B │ {task_id_B, type:review, desc:安全审查}     │   │
│  │ 1680-C │ {task_id_C, type:codegen, desc:文件上传}    │   │
│  └──────────────────────────────────────────────────────┘   │
│                                                             │
│  Consumer Group: agent-workers                              │
│  ┌─────────────────┐  ┌─────────────────┐                  │
│  │ Worker-0        │  │ Worker-1        │                  │
│  │ consumer_id:    │  │ consumer_id:    │                  │
│  │ worker-3a8f...  │  │ worker-7b2d...  │                  │
│  │                 │  │                 │                  │
│  │ XREADGROUP >    │  │ XREADGROUP >    │                  │
│  │ → 分配 task_A   │  │ → 分配 task_B   │                  │
│  └─────────────────┘  └─────────────────┘                  │
│                                                             │
│  task_C 留在 Stream 中等待下次消费                          │
│  Redis 保证: 同一消息不会被两个消费者同时取走               │
└─────────────────────────────────────────────────────────────┘
```

#### 6.3.3 T=0.2s ~ T=15s: Worker 并发执行

```
┌─────────────────────────────────────────────────────────────┐
│           Worker Pool — Semaphore 并发控制                    │
├─────────────────────────────────────────────────────────────┤
│                                                             │
│  asyncio.Semaphore(2) 状态:                                 │
│  ┌──────────────────────────────────────────────────────┐   │
│  │  Slots: [████████]                                    │   │
│  │  已占用: Worker-0 (task_A) + Worker-1 (task_B)        │   │
│  │  可用:   0                                            │   │
│  └──────────────────────────────────────────────────────┘   │
│                                                             │
│  Worker-0 (执行 Alice 的 task_A):                            │
│  ┌──────────────────────────────────────────────────────┐   │
│  │ 1. semaphore.acquire() ✓                              │   │
│  │ 2. 构建 MainState:                                    │   │
│  │    {task_type: "codegen", desc: "二分查找...", ...}    │   │
│  │ 3. 调用 Supervisor.invoke(state)                      │   │
│  │    ├── Router: 首次 + task_type=codegen               │   │
│  │    │   → 快捷路由 → "codegen"                         │   │
│  │    ├── CodeGen SubGraph:                              │   │
│  │    │   ├── Step 1: Agent → 生成代码                   │   │
│  │    │   │   LLM: 推理 ~3s                              │   │
│  │    │   ├── Step 2: Tool → fs_write_file               │   │
│  │    │   ├── Step 3: Agent → 验证，输出 FINISH          │   │
│  │    │   │   LLM: 推理 ~2s                              │   │
│  │    │   └── 返回 final_output                          │   │
│  │    ├── Router: 已完成 codegen → "finish"              │   │
│  │    └── Finish → 汇总输出                              │   │
│  │ 4. Redis: HSET task_A status=completed                │   │
│  │ 5. Redis: XACK task_A message                        │   │
│  │ 6. ChromaDB: store_session_summary(task_A)            │   │
│  │ 7. semaphore.release() ✓                              │   │
│  └──────────────────────────────────────────────────────┘   │
│                                                             │
│  Worker-1 (执行 Bob 的 task_B) — 与 Worker-0 并行:          │
│  ┌──────────────────────────────────────────────────────┐   │
│  │ 1. semaphore.acquire() ✓                              │   │
│  │ 2. Supervisor.invoke(state)                           │   │
│  │    ├── Router → "review" (快捷路由)                   │   │
│  │    ├── Review SubGraph:                               │   │
│  │    │   ├── Step 1: Agent → 分析审查需求               │   │
│  │    │   ├── Step 2: Tool → ast_parse_python            │   │
│  │    │   ├── Step 3: Agent → 审查代码质量               │   │
│  │    │   │   LLM: 推理 ~4s                              │   │
│  │    │   └── 输出 FINISH + 审查报告                     │   │
│  │    ├── Router → "finish"                              │   │
│  │    └── Finish → summary                               │   │
│  │ 3. Redis: task_B → completed                          │   │
│  │ 4. semaphore.release() ✓                              │   │
│  └──────────────────────────────────────────────────────┘   │
│                                                             │
│  关键观察:                                                   │
│  • Worker-0 和 Worker-1 各自持有 1 个 Semaphore slot        │
│  • 两次 LLM 推理并行执行 (Ollama 内部排队处理)              │
│  • 总耗时: ~15s (受最慢的 ReAct Loop 决定)                  │
└─────────────────────────────────────────────────────────────┘
```

#### 6.3.4 T=15s ~ T=120s: Charlie 的复杂多 Agent 任务

```
┌─────────────────────────────────────────────────────────────┐
│     Supervisor 迭代路由 — Charlie 的 4-Agent 协作任务          │
├─────────────────────────────────────────────────────────────┤
│                                                             │
│  Worker-0 取到 task_C (Semaphore 已空出)                     │
│                                                             │
│  ═══════════ Step 1: CodeGen (T=15s ~ T=35s) ═══════════   │
│  Router: "codegen"                                          │
│  CodeGen Agent ReAct Loop:                                  │
│    ① Agent 推理: 分析文件上传需求                           │
│    ② Tool: fs_write_file("upload.py", 上传代码)             │
│    ③ Agent 推理: 验证完整性，添加异常处理                   │
│    ④ Tool: ast_parse_python(代码) → 结构正确                │
│    ⑤ FINISH: 文件上传模块代码                               │
│                                                             │
│  ═══════════ Step 2: Review (T=35s ~ T=55s) ═══════════    │
│  Router: "review" (LLM 推理: "代码已生成，需要审查")         │
│  Review Agent ReAct Loop:                                   │
│    ① Agent 推理: 制定审查策略 (安全>性能>可维护性)          │
│    ② Tool: fs_read_file("upload.py")                        │
│    ③ Tool: ast_parse_python + ast_get_function_info         │
│    ④ Tool: vecdb_search("文件上传安全最佳实践")             │
│       → 检索到历史审查中的路径遍历风险案例                   │
│    ⑤ Agent 推理: 生成审查报告                               │
│       critical: 缺少文件类型白名单校验                       │
│       high: 未限制上传文件大小                               │
│       medium: 建议使用异步 I/O                               │
│    ⑥ FINISH: 结构化审查报告                                 │
│                                                             │
│  ═══════════ Step 3: TestGen (T=55s ~ T=85s) ═══════════   │
│  Router: "testgen" (LLM: "审查完成，需生成测试用例")         │
│  TestGen Agent ReAct Loop:                                  │
│    ① Agent 推理: 分析 upload.py 的测试点                    │
│    ② Tool: fs_read_file("upload.py")                        │
│    ③ Agent 推理: 生成 pytest 测试用例                       │
│       - test_upload_valid_file()                            │
│       - test_upload_empty_file()                            │
│       - test_upload_large_file()                            │
│       - test_upload_invalid_type()                          │
│       - test_path_traversal_attack()                        │
│    ④ Tool: sandbox_run_tests ← 触发 HITL!                  │
│       │                                                     │
│       ├── HITLManager.request_approval(...)                 │
│       ├── LangGraph interrupt() — 图暂停                    │
│       ├── POST /api/approvals {approve} — 人工审批          │
│       ├── LangGraph Command(resume={"approved":true})       │
│       └── 沙箱执行: 4/5 passed, test_large_file failed      │
│                                                             │
│    ⑤ Agent 推理: 分析失败原因，修复测试                     │
│    ⑥ FINISH: 测试报告 + 覆盖率 85%                          │
│                                                             │
│  ═══════════ Step 4: Report (T=85s ~ T=105s) ═══════════   │
│  Router: "report" (LLM: "测试完成，需分析报告")             │
│  Report Agent ReAct Loop:                                   │
│    ① Agent 推理: 制定分析框架                               │
│    ② Tool: fs_read_file("测试结果")                         │
│    ③ Tool: vecdb_search("文件上传测试失败常见原因")         │
│    ④ Agent 推理: 根因分析                                   │
│       - 大文件测试失败: 超时设置偏小                        │
│       - 安全测试: 路径遍历防护有效                           │
│    ⑤ FINISH: 分析报告 + 改进建议                            │
│                                                             │
│  ═══════════ Step 5: Finish (T=105s ~ T=120s) ═══════════  │
│  Router: "finish"                                           │
│  Finish Node: 汇总所有 Agent 输出                           │
│  ChromaDB: 存储完整会话摘要                                 │
│  Redis: task_C → completed                                  │
│                                                             │
│  总耗时: ~105s                                              │
│  涉及: 4 个 Agent, 1 次 HITL 审批                           │
└─────────────────────────────────────────────────────────────┘
```

#### 6.3.5 并发资源使用分析

```
资源使用时间线 (Semaphore=2)
══════════════════════════════════════════════════════════════

时间轴 →
0s        15s        35s        55s        85s        105s   120s
├─────────┼─────────┼─────────┼─────────┼─────────┼─────────┤
│                                                             │
│ Worker-0 [████ Alice: CodeGen ████][████ Charlie ████████] │
│                                        CodeGen→Review→      │
│                                        TestGen→Report→      │
│                                        Finish               │
│                                                             │
│ Worker-1 [████ Bob: Review     ████][ 空闲 (信号量已释放) ] │
│                                                             │
│ Semaphore Slots:                                            │
│ Slot 0   [████████████████████████████████████████████████] │
│ Slot 1   [███████████████████████░░░░░░░░░░░░░░░░░░░░░░░░] │
│                                                             │
│ Ollama VRAM (~12GB):                                        │
│            ┌──Alice──┐ ┌──Bob────┐                          │
│            │ ~5.5GB  │ │ ~5.5GB  │    ┌─Charlie (单任务)──┐ │
│            │ qwen2.5 │ │ qwen2.5 │    │ ~5.5GB            │ │
│            │ :9b     │ │ :9b     │    │ 顺序执行4个Agent  │ │
│            └─────────┘ └─────────┘    └───────────────────┘ │
│                                                             │
│ Redis Stream:                                               │
│   task_A ✓ consumed  task_B ✓ consumed  task_C ✓ consumed  │
│                                                             │
│ 结论:                                                       │
│ • 3 个用户请求全部在 ~120s 内完成                            │
│ • Semaphore(2) 有效防止 VRAM 溢出                           │
│ • Redis Streams 平滑缓冲峰值流量                             │
│ • HITL 审批在任务执行中透明嵌入                              │
│ • Charlie 的复杂任务通过 4-Agent 协作自动完成                │
└─────────────────────────────────────────────────────────────┘
```

---

## 7. 安全与容错设计

### 7.1 多层防护体系

```
安全防护层次
═══════════════════════════════════════════

Layer 1: API 限流
  slowapi: 50 req/s per IP
  → 防止恶意请求打垮系统

Layer 2: 路径沙箱
  FileSystem Tools: 所有路径限定在 sandbox_dir 内
  → 防止路径穿越攻击

Layer 3: 代码沙箱
  Docker 隔离: --network none, --memory 512m, --cpus 1
  → 防止恶意代码影响宿主机

Layer 4: HITL 审批
  高风险工具: sandbox_exec, file_delete, code_deploy
  → 所有危险操作需人工确认

Layer 5: LLM 输出校验
  输出格式解析: 只接受合法 JSON tool_calls
  → 防止注入攻击

Layer 6: 熔断降级
  CircuitBreaker: 连续失败 → 自动熔断
  → 防止级联故障
```

### 7.2 故障恢复矩阵

| 故障类型 | 检测方式 | 恢复策略 |
|---------|---------|---------|
| Ollama 崩溃 | LLM 调用超时/异常 | 指数退避重试 3 次 → fallback 模型 |
| Redis 断连 | 连接异常 | Worker 自动重连，API 降级到直接执行 |
| PostgreSQL 不可用 | 连接异常 | 自动切换 SQLite checkpointer |
| Worker 崩溃 | Redis PEL 超时 | Reclaimer 回收任务重新分配 |
| 单个任务超时 | asyncio.wait_for(600s) | 标记 TIMEOUT，重新入队 (最多 retry+1) |
| MCP 工具失败 | 异常捕获 | 熔断器计数，返回错误信息给 Agent |

---

## 8. 部署架构

### 8.1 开发环境 (最小部署)

```bash
# 仅需 Redis + Python
docker compose up -d redis
pip install -e .
python -m uvicorn src.api.main:app --reload &
python -m src.worker.pool
```

### 8.2 生产环境

```bash
# 全栈部署
docker compose up -d
# 启动: redis + postgres + api + worker (x2)
```

### 8.3 资源规划

| 组件 | CPU | 内存 | 磁盘 | 说明 |
|------|-----|------|------|------|
| Ollama | - | 12GB VRAM | 20GB 模型 | GPU 推理 |
| FastAPI | 2 核 | 1GB | - | API 服务 |
| Worker x2 | 2 核 | 2GB | - | 每 Worker 1GB |
| Redis | 1 核 | 512MB | 5GB | 队列 + 状态 |
| PostgreSQL | 1 核 | 512MB | 10GB | Checkpoint |
| ChromaDB | 1 核 | 1GB | 20GB | 向量存储 |

---

> **文档版本**: 1.0.0 | **最后更新**: 2026-08-11 | **适用范围**: AsyncAgentSystem 全量代码
