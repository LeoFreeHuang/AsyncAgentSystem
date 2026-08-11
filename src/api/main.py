"""FastAPI 应用入口.

提供:
- 任务提交 API (POST /api/tasks)
- 任务状态查询 API (GET /api/tasks/{task_id})
- 审批管理 API (GET/POST /api/approvals)
- 健康检查 (GET /health)
- MCP Server 挂载
"""

from __future__ import annotations

import asyncio
import uuid
from contextlib import asynccontextmanager
from typing import Any

from fastapi import FastAPI, HTTPException, Query
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel, Field
from slowapi import Limiter, _rate_limit_exceeded_handler
from slowapi.util import get_remote_address
from slowapi.errors import RateLimitExceeded

from src.config.logging_config import get_logger, setup_logging
from src.config.settings import get_settings
from src.queue.redis_streams import get_queue, TaskStatus
from src.hitl.approval import get_hitl_manager, ApprovalStatus
from src.orchestration.supervisor import get_compiled_supervisor
from src.orchestration.state import create_initial_main_state
from src.mcp_layer.server import create_mcp_server

logger = get_logger(__name__)

# ─── 数据模型 ─────────────────────────────────

class TaskSubmitRequest(BaseModel):
    """任务提交请求."""
    task_description: str = Field(..., description="任务描述", min_length=1, max_length=10000)
    task_type: str = Field(
        default="codegen",
        description="任务类型",
        pattern="^(codegen|review|testgen|report)$",
    )
    user_id: str = Field(default="anonymous", description="用户标识")
    context: dict[str, Any] = Field(default_factory=dict, description="附加上下文")
    async_mode: bool = Field(default=True, description="是否异步执行")


class TaskSubmitResponse(BaseModel):
    """任务提交响应."""
    task_id: str
    status: str
    message: str


class TaskStatusResponse(BaseModel):
    """任务状态响应."""
    task_id: str
    status: str
    result: str = ""
    error: str = ""
    created_at: str = ""
    updated_at: str = ""


class ApprovalAction(BaseModel):
    """审批操作请求."""
    request_id: str
    action: str = Field(..., pattern="^(approve|reject)$")
    comment: str = ""


class ApprovalResponse(BaseModel):
    """审批响应."""
    request_id: str
    status: str
    message: str


class HealthResponse(BaseModel):
    """健康检查响应."""
    status: str
    version: str
    ollama_model: str
    worker_pool_size: int


# ─── 应用生命周期 ──────────────────────────────

@asynccontextmanager
async def lifespan(app: FastAPI):
    """应用生命周期管理."""
    setup_logging()
    logger.info("Starting AsyncAgentSystem API server")

    # 初始化 Redis 连接
    try:
        queue = get_queue()
        await queue.connect()
        logger.info("Redis connection established")
    except Exception as e:
        logger.warning("Redis not available, running in direct mode", error=str(e))

    yield

    # 关闭连接
    try:
        await get_queue().disconnect()
    except Exception:
        pass
    logger.info("API server shutdown complete")


# ─── 创建应用 ─────────────────────────────────

settings = get_settings()

# Rate limiter
limiter = Limiter(
    key_func=get_remote_address,
    default_limits=[f"{settings.rate_limit_requests}/second"],
)

app = FastAPI(
    title="AsyncAgentSystem",
    description="多 Agent 异步协作智能体系统 - 支持 50 并发用户",
    version="1.0.0",
    lifespan=lifespan,
)

# 注册 rate limiter
app.state.limiter = limiter
app.add_exception_handler(RateLimitExceeded, _rate_limit_exceeded_handler)

# CORS
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

# 挂载 MCP Server
mcp_server = create_mcp_server()
app.mount("/mcp", mcp_server.app)


# ─── API 路由 ─────────────────────────────────

@app.get("/health", response_model=HealthResponse)
async def health_check():
    """健康检查."""
    return HealthResponse(
        status="ok",
        version="1.0.0",
        ollama_model=settings.ollama_model,
        worker_pool_size=settings.worker_pool_size,
    )


@app.post("/api/tasks", response_model=TaskSubmitResponse)
@limiter.limit(f"{settings.rate_limit_requests}/second")
async def submit_task(request: TaskSubmitRequest):
    """提交异步任务到队列.

    支持 50 用户并发提交，任务进入 Redis Streams 队列，
    由 Worker 池异步消费执行。
    """
    task_id = str(uuid.uuid4())

    try:
        queue = get_queue()
        await queue.enqueue(
            task_data={
                "task_type": request.task_type,
                "task_description": request.task_description,
                "user_id": request.user_id,
                "session_id": task_id,
                "context": request.context,
            },
            task_id=task_id,
        )
        await queue.update_task_status(task_id, TaskStatus.PENDING)

        logger.info(
            "Task submitted",
            task_id=task_id,
            type=request.task_type,
            user=request.user_id,
        )

        return TaskSubmitResponse(
            task_id=task_id,
            status=TaskStatus.PENDING,
            message=f"Task {task_id} submitted successfully",
        )

    except Exception as e:
        logger.error("Failed to submit task", error=str(e))

        # 降级: 直接同步执行（无 Redis 时）
        if not request.async_mode:
            raise HTTPException(status_code=503, detail=f"Queue unavailable: {e}")

        # 尝试直接执行
        try:
            result = await _execute_task_direct(
                task_id=task_id,
                task_type=request.task_type,
                task_description=request.task_description,
                user_id=request.user_id,
            )
            return TaskSubmitResponse(
                task_id=task_id,
                status=TaskStatus.COMPLETED,
                message=result,
            )
        except Exception as e2:
            raise HTTPException(status_code=500, detail=f"Direct execution failed: {e2}")


@app.get("/api/tasks/{task_id}", response_model=TaskStatusResponse)
async def get_task_status(task_id: str):
    """查询任务状态与结果."""
    try:
        queue = get_queue()
        status_data = await queue.get_task_status(task_id)

        if not status_data:
            raise HTTPException(status_code=404, detail=f"Task {task_id} not found")

        return TaskStatusResponse(
            task_id=task_id,
            status=status_data.get("status", "unknown"),
            result=status_data.get("result", ""),
            error=status_data.get("error", ""),
            created_at=status_data.get("created_at", ""),
            updated_at=status_data.get("updated_at", ""),
        )

    except HTTPException:
        raise
    except Exception as e:
        logger.error("Failed to get task status", task_id=task_id, error=str(e))
        raise HTTPException(status_code=500, detail=str(e))


@app.post("/api/tasks/sync", response_model=TaskStatusResponse)
@limiter.limit("10/second")
async def execute_task_sync(request: TaskSubmitRequest):
    """同步执行任务（直接返回结果，不经过队列）.

    适用于需要即时结果的场景。
    """
    task_id = str(uuid.uuid4())

    try:
        result = await _execute_task_direct(
            task_id=task_id,
            task_type=request.task_type,
            task_description=request.task_description,
            user_id=request.user_id,
        )
        return TaskStatusResponse(
            task_id=task_id,
            status=TaskStatus.COMPLETED,
            result=result,
        )
    except Exception as e:
        logger.error("Sync execution failed", error=str(e))
        return TaskStatusResponse(
            task_id=task_id,
            status=TaskStatus.FAILED,
            error=str(e),
        )


@app.get("/api/approvals")
async def list_pending_approvals():
    """列出所有待审批的 HITL 请求."""
    hitl = get_hitl_manager()
    pending = hitl.get_pending_requests()
    return {
        "count": len(pending),
        "requests": [r.to_dict() for r in pending],
    }


@app.post("/api/approvals", response_model=ApprovalResponse)
async def handle_approval(action: ApprovalAction):
    """处理审批请求（通过/拒绝）."""
    hitl = get_hitl_manager()

    if action.action == "approve":
        success = await hitl.approve(action.request_id, action.comment)
    else:
        success = await hitl.reject(action.request_id, action.comment)

    if not success:
        raise HTTPException(status_code=404, detail="Approval request not found")

    return ApprovalResponse(
        request_id=action.request_id,
        status="approved" if action.action == "approve" else "rejected",
        message=f"Request {action.request_id} {action.action}d",
    )


@app.get("/api/status/system")
async def system_status():
    """系统整体状态."""
    from src.utils.degradation import get_degradation_manager

    deg = get_degradation_manager()
    queue = get_queue()

    return {
        "degradation_level": deg.level.value,
        "ollama_model": settings.ollama_model,
        "worker_pool_size": settings.worker_pool_size,
        "rate_limit": f"{settings.rate_limit_requests}/s",
        "hitl_enabled": settings.hitl_enabled,
        "redis_connected": queue.client is not None,
    }


# ─── 直接执行（无队列时的降级路径）──────────────

async def _execute_task_direct(
    task_id: str,
    task_type: str,
    task_description: str,
    user_id: str = "",
) -> str:
    """直接执行任务（同步模式/降级模式）."""
    state = create_initial_main_state(
        session_id=task_id,
        task_description=task_description,
        task_type=task_type,
        user_id=user_id,
    )

    supervisor = get_compiled_supervisor()
    config = {
        "configurable": {
            "thread_id": task_id,
            "user_id": user_id,
        },
        "recursion_limit": 50,
    }

    result = await supervisor.ainvoke(state, config)
    return result.get("final_output", "No output produced")


# ─── 启动入口 ─────────────────────────────────

def create_app() -> FastAPI:
    """创建 FastAPI 应用（供 uvicorn 使用）."""
    return app


if __name__ == "__main__":
    import uvicorn
    uvicorn.run(
        "src.api.main:app",
        host="0.0.0.0",
        port=8000,
        reload=True,
        log_level="info",
    )
