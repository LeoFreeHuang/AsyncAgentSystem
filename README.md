# AsyncAgentSystem

> **多 Agent 异步协作智能体系统** — 支持 50 人并发使用，基于 LangGraph + Ollama + MCP 协议

## 架构概览

```
┌─────────────────────────────────────────────────────────────┐
│                     API Layer (FastAPI)                      │
│   Rate Limit: 50 req/s  │  CORS  │  Health Check           │
└──────────────────────┬──────────────────────────────────────┘
                       │
                       ▼
┌─────────────────────────────────────────────────────────────┐
│                Queue Layer (Redis Streams)                   │
│   Consumer Groups  │  Message ACK  │  Timeout Reclaim       │
└──────────────────────┬──────────────────────────────────────┘
                       │
                       ▼
┌─────────────────────────────────────────────────────────────┐
│           Worker Pool (asyncio.Semaphore=2)                  │
│   Global concurrency control for 12GB VRAM limit            │
└──────────────────────┬──────────────────────────────────────┘
                       │
                       ▼
┌─────────────────────────────────────────────────────────────┐
│          Orchestration Layer (Supervisor Graph)              │
│   ┌─────────────────────────────────────────────────────┐   │
│   │  Router Node (LLM Dynamic Routing)                  │   │
│   │  Decision: codegen | review | testgen | report      │   │
│   └───┬──────────┬──────────┬──────────┬────────────────┘   │
│       │          │          │          │                    │
│       ▼          ▼          ▼          ▼                    │
│   ┌──────┐  ┌──────┐  ┌──────┐  ┌──────┐                  │
│   │CodeGen│  │Review│  │TestGen│ │Report│                  │
│   │ReAct  │  │ReAct │  │ReAct  │ │ReAct │                  │
│   │ Loop  │  │ Loop │  │ Loop  │ │ Loop │                  │
│   └──┬───┘  └──┬───┘  └──┬───┘  └──┬───┘                  │
│      │         │         │         │                        │
│      └─────────┴────┬────┴─────────┘                        │
│                     │                                       │
│              Postgres Checkpointer                          │
│              ChromaDB Long-term Memory                      │
│              HITL Approval (interrupt/resume)               │
└─────────────────────┼───────────────────────────────────────┘
                      │
                      ▼
┌─────────────────────────────────────────────────────────────┐
│              MCP Protocol Layer (Tools)                      │
│   FileSystem  │  AST Parser  │  Docker Sandbox  │  VecDB   │
└─────────────────────┼───────────────────────────────────────┘
                      │
                      ▼
┌─────────────────────────────────────────────────────────────┐
│                 Infrastructure                               │
│   Ollama (Qwen2.5:9B)  │  Redis  │  PostgreSQL  │ ChromaDB │
└─────────────────────────────────────────────────────────────┘
```

## 核心特性

| 特性 | 实现 |
|------|------|
| **并发支持** | 50 用户/秒，FastAPI + Redis Streams + Worker Pool |
| **Agent 解耦** | 4 个独立子图 (ReAct Loop)，通过 Supervisor 动态路由 |
| **Checkpoint** | PostgreSQL/SQLite，支持状态持久化与中断恢复 |
| **长期记忆** | ChromaDB 向量存储，语义检索历史经验 |
| **人机协作** | LangGraph `interrupt()` 机制，高风险操作需审批 |
| **自动降级** | 熔断器 + 指数退避重试 + Fallback 模型 |
| **超时保护** | 全局步数限制 + 任务超时 + 消息回收 |
| **资源适配** | Semaphore(2) 匹配 12GB 显存限制 |

## 快速开始

### 1. 环境要求

- Python 3.11+
- Redis 7+
- PostgreSQL 16+ (可选，支持 SQLite fallback)
- Ollama (本地部署 qwen2.5:9b)
- 64GB RAM, 12GB VRAM

### 2. 安装 Ollama 模型

```bash
# 安装 Ollama
curl -fsSL https://ollama.com/install.sh | sh

# 拉取模型
ollama pull qwen2.5:9b
ollama pull qwen2.5:3b   # fallback 模型
```

### 3. 启动基础设施

```bash
# 启动 Redis + PostgreSQL
docker compose up -d redis postgres

# 或仅 Redis (使用 SQLite checkpointer)
docker compose up -d redis
```

### 4. 安装 Python 依赖

```bash
pip install -e .
# 或
pip install langgraph langchain langchain-ollama fastapi uvicorn redis chromadb psycopg2-binary pydantic pydantic-settings python-dotenv mcp tenacity structlog slowapi
```

### 5. 配置环境变量

```bash
cp .env.example .env
# 编辑 .env 修改配置
```

### 6. 启动服务

**方式 A: Docker Compose (推荐)**
```bash
docker compose up -d
```

**方式 B: 手动启动**
```bash
# 终端 1: API Server
python -m uvicorn src.api.main:app --host 0.0.0.0 --port 8200 --reload

# 终端 2: Worker Pool
python -m src.worker.pool
```

### 7. 验证服务

```bash
# 健康检查
curl http://localhost:8000/health

# 提交任务
curl -X POST http://localhost:8000/api/tasks \
  -H "Content-Type: application/json" \
  -d '{
    "task_description": "编写一个 Python 快速排序函数，包含错误处理",
    "task_type": "codegen"
  }'

# 查询结果
curl http://localhost:8000/api/tasks/{task_id}

# 查看待审批项
curl http://localhost:8000/api/approvals

# 审批操作
curl -X POST http://localhost:8000/api/approvals \
  -H "Content-Type: application/json" \
  -d '{"request_id": "...", "action": "approve", "comment": "OK"}'
```

## API 文档

| 端点 | 方法 | 说明 |
|------|------|------|
| `/health` | GET | 健康检查 |
| `/api/tasks` | POST | 提交异步任务 |
| `/api/tasks/sync` | POST | 同步执行任务 |
| `/api/tasks/{task_id}` | GET | 查询任务状态/结果 |
| `/api/approvals` | GET | 列出待审批请求 |
| `/api/approvals` | POST | 审批操作 (approve/reject) |
| `/api/status/system` | GET | 系统整体状态 |
| `/mcp/tools/list` | GET | MCP 工具列表 |
| `/mcp/tools/call` | POST | MCP 工具调用 |
| `/mcp/health` | GET | MCP Server 健康检查 |

## 项目结构

```
AsyncAgentSystem/
├── src/
│   ├── config/              # 配置与日志
│   │   ├── settings.py      # 全局配置 (pydantic-settings)
│   │   └── logging_config.py
│   ├── llm/                 # LLM 客户端
│   │   └── ollama_client.py # Ollama 封装 (重试/降级/超时)
│   ├── mcp_layer/           # MCP 协议层
│   │   ├── client.py        # 统一工具客户端
│   │   ├── server.py        # SSE Server
│   │   └── tools/           # 工具模块
│   │       ├── filesystem.py
│   │       ├── ast_parser.py
│   │       ├── sandbox.py
│   │       └── vector_search.py
│   ├── checkpoint/          # 检查点持久化
│   │   └── postgres_checkpointer.py
│   ├── memory/              # 长期记忆
│   │   └── chroma_manager.py
│   ├── hitl/                # 人机协作
│   │   └── approval.py
│   ├── orchestration/       # 编排层
│   │   ├── state.py         # 全局/子图状态 Schema
│   │   ├── supervisor.py    # Supervisor 主图
│   │   └── router.py        # 动态路由节点
│   ├── sub_graphs/          # Agent 子图
│   │   ├── base.py          # ReAct Loop 基础模板
│   │   ├── codegen.py       # 代码生成 Agent
│   │   ├── review.py        # 代码审查 Agent
│   │   ├── testgen.py       # 测试生成 Agent
│   │   └── report.py        # 报告分析 Agent
│   ├── queue/               # 任务队列
│   │   └── redis_streams.py # Redis Streams
│   ├── worker/              # Worker 池
│   │   └── pool.py          # 并发控制 + 任务执行
│   ├── api/                 # API 层
│   │   └── main.py          # FastAPI 应用
│   └── utils/               # 工具函数
│       ├── timeout.py
│       └── degradation.py   # 熔断器 + 降级
├── scripts/
│   └── init_db.sql          # PostgreSQL 初始化
├── docker-compose.yml
├── Dockerfile
├── pyproject.toml
├── .env.example
└── README.md
```

## 降级策略

| 等级 | 触发条件 | 行为 |
|------|----------|------|
| **NORMAL** | 正常运行 | 完整功能 |
| **DEGRADED** | MCP 熔断器打开 | 减少工具调用，简化输出 |
| **MINIMAL** | LLM 熔断器打开 | 切换到 fallback 模型 |
| **UNAVAILABLE** | 双重熔断 | 返回缓存/默认结果 |

## HITL 审批流程

```
Agent 调用高风险工具
    → HITLManager.request_approval()
    → LangGraph interrupt() 暂停图执行
    → API: GET /api/approvals 查看待审批
    → 人工审批: POST /api/approvals {action: "approve"}
    → LangGraph Command(resume=...) 恢复执行
    → Agent 继续运行
```

## License

MIT
