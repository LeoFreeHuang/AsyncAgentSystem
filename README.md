# Agent智能体系统

> 支持100人异步并发访问的Agent智能体系统，基于LangGraph编排，集成代码检查、测试生成、报告分析和RAG知识检索功能。

## 🏗️ 系统架构

```
┌─────────────────────────────────────────────────────┐
│                   FastAPI 服务器                      │
│         (100并发 | 限流 | 超时 | 日志)                │
├─────────────────────────────────────────────────────┤
│              主监督者图 (Supervisor)                  │
│     ┌──────────────────────────────────────┐        │
│     │  意图识别 → 人工审核 → 动态路由       │        │
│     └──────────────────────────────────────┘        │
├──────────┬──────────┬──────────┬────────────────────┤
│ 代码检查  │ 测试生成  │ 报告分析  │   RAG检索         │
│ 子图      │ 子图      │ 子图      │   子图            │
│ (ReAct)   │ (ReAct)   │ (ReAct)   │   (ReAct)        │
├──────────┴──────────┴──────────┴────────────────────┤
│                   核心基础设施                        │
│  ┌─────────┐ ┌─────────┐ ┌──────────┐ ┌─────────┐  │
│  │ LLM     │ │ 记忆    │ │ 检查点    │ │ RAG     │  │
│  │ 客户端   │ │ 管理器   │ │ 管理器    │ │ 客户端   │  │
│  └─────────┘ └─────────┘ └──────────┘ └─────────┘  │
├─────────────────────────────────────────────────────┤
│          ChatOllama (langchain_ollama)              │
│          SQLite + MemorySaver (持久化)               │
└─────────────────────────────────────────────────────┘
```

## 🚀 快速启动

### 1. 环境要求

- Python 3.11+
- Ollama (本地部署)
- 12GB+ 显存 (用于qwen3.5:9b 4位量化模型)

### 2. 安装依赖

```bash
# 创建虚拟环境
python -m venv venv
venv\Scripts\activate  # Windows
# source venv/bin/activate  # Linux/Mac

# 安装依赖
pip install -r requirements.txt
```

### 3. 启动Ollama并拉取模型

```bash
# 启动Ollama服务
ollama serve

# 拉取模型 (新终端)
ollama pull qwen3.5:9b
```

### 4. 启动Agent系统

```bash
# 默认配置启动
python main.py

# 自定义配置
python main.py --host 0.0.0.0 --port 8080 --workers 4

# 开发模式 (热重载)
python main.py --reload --log-level DEBUG

# 禁用手动审批
python main.py --no-approval
```

### 5. 验证服务

```bash
# 健康检查
curl http://localhost:8000/api/v1/agent/health

# API文档
# 浏览器访问: http://localhost:8000/docs
```

## 📡 API接口

### 核心接口

| 方法 | 路径 | 描述 |
|------|------|------|
| POST | `/api/v1/agent/chat` | 通用Agent对话 (自动意图识别) |
| POST | `/api/v1/agent/code-check` | 代码质量检查 |
| POST | `/api/v1/agent/generate-test` | 测试用例生成 |
| POST | `/api/v1/agent/analyze-report` | 测试报告分析 |
| POST | `/api/v1/agent/rag-query` | 知识库检索 |

### 管理接口

| 方法 | 路径 | 描述 |
|------|------|------|
| GET | `/api/v1/agent/health` | 系统健康检查 |
| GET | `/api/v1/agent/stats` | 系统运行统计 |
| POST | `/api/v1/agent/approval` | 提交人工审批 |
| GET | `/api/v1/agent/approval/{session_id}` | 查询审批状态 |

### 请求示例

#### 代码检查

```bash
curl -X POST http://localhost:8000/api/v1/agent/code-check \
  -H "Content-Type: application/json" \
  -d '{
    "code": "def divide(a, b):\n    return a / b",
    "user_id": "dev_001",
    "check_types": ["style", "bugs", "security"]
  }'
```

#### 测试生成

```bash
curl -X POST http://localhost:8000/api/v1/agent/generate-test \
  -H "Content-Type: application/json" \
  -d '{
    "code": "def add(a, b):\n    return a + b",
    "function_name": "add",
    "user_id": "dev_001",
    "framework": "pytest"
  }'
```

#### 知识检索

```bash
curl -X POST http://localhost:8000/api/v1/agent/rag-query \
  -H "Content-Type: application/json" \
  -d '{
    "query": "Python异步编程最佳实践",
    "search_type": "semantic",
    "top_k": 5
  }'
```

## 🧠 技术架构详解

### 分层设计

1. **服务器层** (FastAPI + uvicorn)
   - 异步HTTP服务，支持100+并发连接
   - 中间件: 限流、超时、日志、CORS
   - 请求级并发控制 (Semaphore)

2. **编排层** (LangGraph Supervisor)
   - 意图识别: LLM分析用户输入，确定路由目标
   - 动态路由: 根据意图分发到对应子图
   - 人工审核: interrupt()机制实现审批暂停/恢复

3. **执行层** (ReAct子图)
   - 代码检查子图: 风格检查→Bug检测→安全扫描→性能分析
   - 测试生成子图: 单元测试→集成测试→测试数据→覆盖分析
   - 报告分析子图: 覆盖率解析→失败分析→趋势分析→质量报告
   - RAG检索子图: 语义检索→关键词检索→知识整合→结果摘要

4. **基础设施层**

   - **LLM客户端** (`core/llm.py`): 基于 `ChatOllama` (langchain_ollama) 封装
     - 单例模式，全系统共享一个 ChatOllama 实例
     - ChatOllama 内部使用 httpx 异步连接池，自动管理连接复用和 Keep-Alive
     - 支持 `ainvoke()` (非流式) 和 `astream()` (流式) 两种调用模式
     - 通过 `SystemMessage` + `HumanMessage` 构建 LangChain 标准消息
     - `check_health()` 方法用于启动时和运行时的健康监测

   - **工具注册** (`tools/*.py`): 使用 `@tool` 装饰器 (langchain_core)
     - 每个工具函数添加 `@tool` 装饰器后，LangChain 自动提取函数签名和 docstring 生成参数 schema
     - 工具返回 JSON 字符串，LLM 可直接解析结构化结果
     - 4 个工具模块共注册 17 个工具: 代码检查(5) + 测试生成(4) + 报告分析(4) + RAG检索(4)
     - 工具列表直接传递给 `create_agent(tools=[...])` 即可

   - **记忆管理器** (`core/memory.py`): SQLite (aiosqlite) 持久化
     - 按 `user_id` 和 `session_id` 双层隔离存储
     - 支持对话记忆、操作结果、系统事件三种记忆类型
     - 自动容量管理: 每用户最多 1000 条，超出后清理低重要性旧记忆
     - 支持关键词搜索和按类型过滤
     - WAL 模式提升并发读性能

   - **检查点管理器** (`core/checkpoint.py`): MemorySaver + SQLite 元数据
     - `MemorySaver`: LangGraph 内置的内存检查点，支持工作流中断和恢复
     - SQLite 元数据表: 持久化审批状态、过期时间等辅助信息
     - 配合 `interrupt()` 实现人工审核场景的暂停→审批→继续流程
     - 支持检查点元数据的 TTL 自动清理

   - **RAG客户端** (`core/rag_service.py`): httpx 异步 HTTP 客户端
     - 连接池管理 (pool_size=20)，支持高并发检索
     - 结果缓存 (MD5 哈希键，TTL 5分钟)，减少重复请求
     - 自动重试 (最多3次，指数退避)
     - 远程服务不可用时自动降级，返回提示信息

### ReAct框架实现

每个子图使用 `create_agent` (langchain.agents) 一行创建:

```python
from langchain.agents import create_agent
agent = create_agent(model, tools, system_prompt=system_message, checkpointer=checkpointer)
```

LangGraph 内部自动处理完整的 ReAct 循环:

```mermaid
sequenceDiagram
    participant U as 用户请求
    participant A as Agent节点 (LLM)
    participant T as Tools节点
    participant M as 消息状态

    U->>A: 输入任务
    loop ReAct循环
        A->>A: Thought (分析上下文)
        A->>M: 输出 AIMessage (含 tool_calls)
        M->>T: 路由到 Tools 节点
        T->>T: Action (执行工具)
        T->>M: 输出 ToolMessage (观察结果)
        M->>A: 返回 Agent 节点继续推理
    end
    A->>U: 输出最终答案 (无更多 tool_calls)
```

- **Thought**: LLM 分析上下文和工具结果，决定下一步操作
- **Action**: LangGraph 自动解析 LLM 输出的 `tool_calls`，执行对应工具函数
- **Observation**: 工具返回结果自动封装为 `ToolMessage` 注入消息流
- **循环**: LangGraph 内置迭代控制，当 LLM 不再请求工具时自动终止

### 工具注册方式

所有工具使用 `@tool` 装饰器注册，LLM 可直接理解参数和用途:

```python
from langchain_core.tools import tool

@tool
async def analyze_code_style(code: str, language: str = "python") -> str:
    """分析代码风格和规范遵循情况。检查命名规范、缩进、注释质量等。
    Args:
        code: 要检查的源代码
        language: 编程语言，默认python
    Returns:
        风格检查结果的JSON字符串
    """
    # ... 工具逻辑 ...
```

## 🔬 100用户并发处理详解

### 场景描述

假设 100 个开发者同时向系统发起请求，每个人执行不同的任务:
- 30 人进行代码检查
- 25 人生成测试用例
- 25 人分析测试报告
- 20 人查询知识库

系统需要在资源有限 (64GB内存 + 12GB显存) 的条件下，保证所有请求都能得到及时响应。

### 并发处理流程

```mermaid
sequenceDiagram
    participant C1 as 用户1-30
    participant C2 as 用户31-55
    participant C3 as 用户56-80
    participant C4 as 用户81-100
    participant MW as RateLimitMiddleware
    participant API as FastAPI Handler
    participant S as SupervisorAgent
    participant O as ChatOllama
    participant T as 工具执行

    Note over C1,C4: 100个并发请求同时到达

    C1->>MW: 30个代码检查请求
    C2->>MW: 25个测试生成请求
    C3->>MW: 25个报告分析请求
    C4->>MW: 20个RAG查询请求

    MW->>MW: 第1层: 全局Semaphore(100)
    Note over MW: 100个请求全部获得全局槽位

    MW->>MW: 第2层: 用户级Semaphore(3)
    Note over MW: 单用户最多3个并发请求

    MW->>MW: 第3层: 滑动窗口检查(60s/30次)
    Note over MW: 超频用户返回429

    MW->>API: 通过限流的请求进入Handler

    API->>S: 为每个请求创建独立协程
    Note over S: 每个请求独立 session_id + thread_id

    par 并行处理 (asyncio事件循环)
        S->>S: 意图识别 (LLM调用)
        Note over S,O: ChatOllama内部排队
        S->>S: 路由到子图
        S->>T: 子图执行工具
        T-->>S: 返回结果
    end

    S-->>API: 返回 final_response
    API-->>C1: HTTP 200 + JSON响应
```

### 三层并发控制详解

#### 第1层: 全局并发 (max_concurrent_users=100)

```python
# server/middleware.py - RateLimitMiddleware
self._global_semaphore = asyncio.Semaphore(100)

async def dispatch(self, request, call_next):
    async with self._global_semaphore:  # 最多100个请求同时处理
        response = await call_next(request)
    return response
```

- 100 个请求到达时，全部获得全局槽位，进入处理流程
- 第 101 个请求到达时，`acquire()` 阻塞等待，直到有请求完成释放槽位
- 超时 30 秒未获取槽位则返回 503 (系统繁忙)

#### 第2层: 用户级并发 (max_requests_per_user=3)

```python
# server/middleware.py - RateLimitMiddleware
user_sem = await self._get_user_semaphore(user_id)  # 每用户独立的Semaphore(3)
```

- 同一用户最多同时处理 3 个请求
- 用户 A 的 3 个请求不会阻塞用户 B 的请求
- 防止单个用户占用过多资源

#### 第3层: 速率限制 (滑动窗口)

```python
# 60秒窗口内最多30个请求
window_start = now - 60.0
requests_in_window = [t for t in user_requests if t > window_start]
if len(requests_in_window) >= 30:
    return Response(status_code=429)  # 请求过多
```

- 防止恶意刷请求
- 正常使用的用户不会触发 (30次/分钟足够)

### 100用户实际处理时间线

以每个请求平均 15 秒为例:

```
时间轴 (秒)    事件                                    并发数
─────────────────────────────────────────────────────────────
T+0.0         100个请求同时到达 FastAPI                  100
T+0.1         中间件检查通过，进入Handler处理             100
T+0.1~0.5     每个请求创建 SupervisorAgent 协程           100
              └─ 加载历史记忆 (SQLite WAL 并发读)
              └─ 构建 LangGraph 初始状态
T+0.5~3.0     意图识别阶段 (LLM调用)
              ├─ 前10个请求: ChatOllama 立即处理          10
              ├─ 第11-20个: asyncio 自动排队等待          90
              ├─ 第21-30个: 继续排队                     80
              └─ ...依次处理...
T+3.0~10.0    子图执行阶段 (ReAct循环 + 工具调用)
              ├─ 代码检查: AST分析 (本地, 无需LLM)         ~30
              ├─ 测试生成: AST分析 + LLM生成测试代码        ~25
              ├─ 报告分析: 正则解析 + LLM质量评估           ~25
              └─ RAG查询: 远程HTTP调用 + 缓存命中           ~20
T+10.0~15.0   结果聚合 + 保存记忆 + 返回响应
T+15.0        前10个请求完成，释放信号量槽位
T+16.0        第11-20个请求完成
T+18.0        最后一批请求完成
```

### 资源消耗估算 (100并发)

| 资源 | 单请求消耗 | 100请求消耗 | 是否在64GB/12GB内 |
|------|-----------|------------|-------------------|
| Python协程内存 | ~2MB | ~200MB | ✅ 富余 |
| SQLite连接 | 共享WAL | ~5MB | ✅ 极低 |
| ChatOllama模型 | 常驻 | ~6GB显存 | ✅ 12GB足够 |
| LLM推理排队 | 最多10并发 | 排队等待 | ✅ 自动调度 |
| httpx连接池 | 共享8连接 | ~10MB | ✅ 极低 |
| RAG缓存 | 共享 | ~50MB | ✅ 低 |
| 检查点状态 | MemorySaver | ~200MB | ✅ 内存中 |
| **总计** | | **~6.5GB** | ✅ 远低于64GB |

### 关键设计决策

1. **ChatOllama 内部排队 vs 外部 Semaphore**
   - 不再需要外部 Semaphore 控制 LLM 并发
   - ChatOllama 的 httpx 连接池自动管理请求排队
   - 简化了代码，消除了潜在的死锁风险

2. **SQLite WAL 模式**
   - Write-Ahead Logging 允许多个读操作与一个写操作并发
   - 100 个用户同时读取记忆不会互相阻塞
   - 写操作 (保存记忆) 通过 asyncio.Lock 串行化

3. **子图隔离**
   - 每个请求的 LangGraph 子图实例完全独立
   - 通过 `thread_id` 隔离检查点，互不干扰
   - 工具函数为纯异步函数，无共享可变状态

## ⚙️ 配置说明

### 环境变量

所有配置支持通过环境变量覆盖 (前缀 `AGENT_`):

```bash
# LLM配置
export AGENT_OLLAMA_BASE_URL=http://localhost:11434
export AGENT_OLLAMA_MODEL=qwen3.5:9b
export AGENT_LLM_CONCURRENCY_LIMIT=10

# 并发控制
export AGENT_MAX_CONCURRENT_USERS=100
export AGENT_MAX_REQUESTS_PER_USER=3

# RAG服务
export AGENT_RAG_SERVICE_URL=http://localhost:8001

# 审批
export AGENT_HUMAN_APPROVAL_ENABLED=true
```

### Model配置

| 参数 | 默认值 | 说明 |
|------|--------|------|
| `ollama_model` | qwen3.5:9b | 4位量化，约6GB显存 |
| `llm_temperature` | 0.1 | 低温度保证代码相关输出稳定 |
| `llm_max_tokens` | 4096 | 最大生成token数 |
| `llm_concurrency_limit` | 10 | 同时进行的LLM请求数 |

## 📊 系统特点

### ✅ 已实现功能

- [x] 基于LangGraph的Agent编排
- [x] ReAct框架子图实现
- [x] 意图识别与动态路由
- [x] 人工审核 (HITL)
- [x] 持久化检查点 (MemorySaver + SQLite元数据)
- [x] 持久化记忆 (SQLite, 按用户隔离)
- [x] 异步并发架构 (asyncio)
- [x] 请求限流与超时控制
- [x] 连接池管理
- [x] 降级策略 (LLM不可用时)
- [x] 健康检查与监控
- [x] RESTful API (FastAPI)

### 🔧 降级策略

当LLM服务(Ollama)不可用时，系统自动启用降级模式:
- 意图识别: 使用关键词匹配规则
- 子图执行: 按预定义顺序自动执行所有工具
- RAG检索: 使用多种检索策略自动尝试

## 📁 项目结构

```
AsyncAgentSystem/
├── config/                  # 配置模块
│   ├── __init__.py
│   ├── settings.py          # 系统配置 (Pydantic Settings)
│   └── prompts.py           # Agent系统提示词
├── core/                    # 核心基础设施
│   ├── __init__.py
│   ├── llm.py               # LLM客户端 (ChatOllama 封装)
│   ├── memory.py            # 持久化记忆管理器 (aiosqlite)
│   ├── checkpoint.py        # 检查点管理器 (MemorySaver + SQLite)
│   └── rag_service.py       # RAG服务客户端 (httpx + 缓存)
├── agents/                  # Agent子图 (LangGraph)
│   ├── __init__.py
│   ├── supervisor.py        # 主监督者图 (意图识别 + 路由 + 审批)
│   ├── code_checker.py      # 代码检查子图 (create_agent)
│   ├── test_generator.py    # 测试生成子图 (create_agent)
│   ├── report_analyzer.py   # 报告分析子图 (create_agent)
│   └── rag_agent.py         # RAG检索子图 (create_agent)
├── tools/                   # 工具函数 (@tool 装饰器注册)
│   ├── __init__.py
│   ├── code_tools.py        # 代码检查工具集 (5 tools)
│   ├── test_tools.py        # 测试生成工具集 (4 tools)
│   ├── report_tools.py      # 报告分析工具集 (4 tools)
│   └── rag_tools.py         # RAG检索工具集 (4 tools)
├── server/                  # Web服务层
│   ├── __init__.py
│   ├── app.py               # FastAPI应用 (8个API端点)
│   └── middleware.py        # 中间件 (限流/日志/超时/CORS)
├── data/                    # 数据存储目录
│   ├── checkpoints.db       # 检查点元数据数据库
│   └── memory.db            # 对话记忆数据库
├── main.py                  # 程序入口 (uvicorn)
├── requirements.txt         # 依赖配置
└── README.md                # 本文件
```

## 🔒 安全说明

- 所有用户数据通过SQLite隔离存储
- API支持CORS跨域配置
- 敏感操作需人工审核确认
- 请求速率限制防止滥用
- 超时控制防止资源耗尽

## 📝 许可证

MIT License
