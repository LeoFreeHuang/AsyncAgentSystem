"""
================================================================
FastAPI 异步Web服务 - app.py
功能: 提供Agent系统的HTTP API接口

API 端点设计:

  用户请求接口:
  POST /api/v1/agent/chat           - 通用Agent对话
  POST /api/v1/agent/code-check     - 代码检查
  POST /api/v1/agent/generate-test  - 测试生成
  POST /api/v1/agent/analyze-report - 报告分析
  POST /api/v1/agent/rag-query      - 知识检索

  管理接口:
  GET  /api/v1/agent/health         - 健康检查
  GET  /api/v1/agent/stats          - 系统统计
  POST /api/v1/agent/approval       - 人工审批
  GET  /api/v1/agent/approval/{session_id} - 查询审批状态

  并发架构:
  - 使用 FastAPI + uvicorn 异步服务器
  - 每个请求在独立的协程中处理
  - 通过中间件实现流量控制和限流
  - 支持100+并发用户同时访问

启动方式:
  uvicorn server.app:app --host 0.0.0.0 --port 8000 --workers 4
================================================================
"""

import asyncio
import time
from contextlib import asynccontextmanager
from typing import Any, Optional

from fastapi import FastAPI, HTTPException, Request, BackgroundTasks
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field
from loguru import logger

from config.settings import settings
from core.llm import get_llm_client
from core.memory import get_memory_manager
from core.checkpoint import get_checkpoint_manager
from core.rag_service import get_rag_client
from agents.supervisor import SupervisorAgent
from server.middleware import (
    RateLimitMiddleware,
    RequestLoggingMiddleware,
    TimeoutMiddleware,
)


# =================================================================
# 请求/响应模型
# =================================================================

class ChatRequest(BaseModel):
    """通用对话请求"""
    user_input: str = Field(..., description="用户输入文本", min_length=1)
    user_id: str = Field(default="anonymous", description="用户标识")
    session_id: str = Field(default="", description="会话标识(留空自动生成)")
    code: str = Field(default="", description="附加的代码内容")
    report_content: str = Field(default="", description="附加的报告内容")
    metadata: dict = Field(default_factory=dict, description="请求元数据")


class CodeCheckRequest(BaseModel):
    """代码检查请求"""
    code: str = Field(..., description="待检查的源代码", min_length=1)
    user_id: str = Field(default="anonymous", description="用户标识")
    session_id: str = Field(default="", description="会话标识")
    language: str = Field(default="python", description="编程语言")
    check_types: list[str] = Field(
        default=["style", "bugs", "security", "performance"],
        description="检查类型列表"
    )


class TestGenRequest(BaseModel):
    """测试生成请求"""
    code: str = Field(..., description="源代码", min_length=1)
    function_name: str = Field(default="", description="目标函数名")
    user_id: str = Field(default="anonymous", description="用户标识")
    session_id: str = Field(default="", description="会话标识")
    framework: str = Field(default="pytest", description="测试框架")
    test_type: str = Field(default="unit", description="测试类型(unit/integration/all)")


class ReportAnalysisRequest(BaseModel):
    """报告分析请求"""
    report_content: str = Field(..., description="报告内容", min_length=1)
    report_format: str = Field(default="text", description="报告格式(json/xml/text)")
    user_id: str = Field(default="anonymous", description="用户标识")
    session_id: str = Field(default="", description="会话标识")


class RAGQueryRequest(BaseModel):
    """知识检索请求"""
    query: str = Field(..., description="检索查询", min_length=1)
    search_type: str = Field(default="semantic", description="检索类型(semantic/keyword/hybrid)")
    top_k: int = Field(default=5, ge=1, le=20, description="返回结果数量")
    category: Optional[str] = Field(default=None, description="知识类别过滤")
    user_id: str = Field(default="anonymous", description="用户标识")
    session_id: str = Field(default="", description="会话标识")


class ApprovalRequest(BaseModel):
    """人工审批请求"""
    session_id: str = Field(..., description="会话标识")
    status: str = Field(..., description="审批状态(approved/rejected)")
    comment: str = Field(default="", description="审批意见")
    approver_id: str = Field(default="admin", description="审批者标识")


class AgentResponse(BaseModel):
    """Agent响应模型"""
    success: bool = True
    final_response: str = ""
    intent: str = ""
    sub_agent: str = ""
    intent_confidence: float = 0.0
    execution_time: float = 0.0
    subgraph_status: str = ""
    approval_status: str = "none"
    session_id: str = ""
    error: Optional[str] = None
    timestamp: str = ""


class HealthResponse(BaseModel):
    """健康检查响应"""
    status: str = "ok"
    version: str = "1.0.0"
    llm_available: bool = False
    rag_available: bool = False
    memory_available: bool = False
    checkpoint_available: bool = False
    uptime_seconds: float = 0.0
    active_requests: int = 0


class StatsResponse(BaseModel):
    """系统统计响应"""
    llm_stats: dict = {}
    rag_stats: dict = {}
    memory_stats: dict = {}
    agent_stats: dict = {}


# =================================================================
# 应用生命周期
# =================================================================

# 全局Agent实例
_supervisor: Optional[SupervisorAgent] = None
_start_time: float = 0.0
_active_requests: int = 0
_request_lock = asyncio.Lock()


@asynccontextmanager
async def lifespan(app: FastAPI):
    """应用生命周期管理
    
    启动时初始化所有组件，关闭时清理资源。
    """
    global _supervisor, _start_time
    
    logger.info("=" * 60)
    logger.info("Agent智能体系统启动中...")
    logger.info(f"配置: model={settings.ollama_model}, "
                f"concurrency={settings.max_concurrent_users}")
    logger.info("=" * 60)
    
    # 初始化核心组件
    llm_client = await get_llm_client()
    memory_manager = await get_memory_manager()
    checkpoint_manager = await get_checkpoint_manager()
    
    # 尝试初始化RAG客户端 (可能不可用)
    try:
        rag_client = await get_rag_client()
        rag_healthy = await rag_client.check_health()
        if not rag_healthy:
            logger.warning("RAG服务不可用，RAG功能将降级")
    except Exception as e:
        logger.warning(f"RAG客户端初始化失败: {e}")
        rag_client = None
    
    # 创建SupervisorAgent
    _supervisor = SupervisorAgent(
        llm_client=llm_client,
        checkpoint_manager=checkpoint_manager,
        memory_manager=memory_manager,
        rag_client=rag_client,
    )
    
    _start_time = time.monotonic()
    
    # 检查LLM健康状态
    llm_healthy = await llm_client.check_health()
    if not llm_healthy:
        logger.warning("LLM服务(Ollama)不可用，Agent将使用降级策略")
    else:
        logger.info("LLM服务(Ollama)就绪")
    
    logger.info(f"Agent智能体系统启动完成 (耗时 {time.monotonic() - _start_time:.2f}s)")
    
    yield  # 应用运行期间
    
    # 关闭资源
    logger.info("Agent智能体系统关闭中...")
    if llm_client:
        await llm_client.close()
    if memory_manager:
        await memory_manager.close()
    if checkpoint_manager:
        await checkpoint_manager.close()
    if rag_client:
        await rag_client.close()
    logger.info("Agent智能体系统已关闭")


# =================================================================
# 创建FastAPI应用
# =================================================================

def create_app() -> FastAPI:
    """创建并配置FastAPI应用
    
    添加中间件、路由、生命周期管理。
    
    Returns:
        配置好的FastAPI应用实例
    """
    app = FastAPI(
        title="Agent智能体系统",
        description="支持100人异步并发访问的Agent智能体系统，"
                    "功能包括代码检查、测试用例生成、测试报告分析和RAG知识检索",
        version="1.0.0",
        lifespan=lifespan,
        docs_url="/docs",
        redoc_url="/redoc",
    )
    
    # 添加中间件 (顺序重要: 内层先执行)
    # 1. 请求日志
    app.add_middleware(RequestLoggingMiddleware)
    # 2. 超时控制
    app.add_middleware(TimeoutMiddleware, timeout=settings.request_timeout)
    # 3. 速率限制
    app.add_middleware(RateLimitMiddleware)
    # 4. CORS (跨域支持)
    from fastapi.middleware.cors import CORSMiddleware
    app.add_middleware(
        CORSMiddleware,
        allow_origins=["*"],
        allow_credentials=True,
        allow_methods=["*"],
        allow_headers=["*"],
    )
    
    # 注册路由
    _register_routes(app)
    
    # 异常处理
    @app.exception_handler(Exception)
    async def global_exception_handler(request: Request, exc: Exception):
        logger.error(f"未处理的异常: {exc}", exc_info=True)
        return JSONResponse(
            status_code=500,
            content={
                "success": False,
                "error": str(exc),
                "error_type": type(exc).__name__,
            },
        )
    
    return app


def _register_routes(app: FastAPI) -> None:
    """注册API路由"""
    
    # =================================================================
    # 健康检查和管理接口
    # =================================================================
    
    @app.get("/api/v1/agent/health", response_model=HealthResponse)
    async def health_check():
        """系统健康检查
        
        返回各组件的健康状态，用于监控和负载均衡。
        """
        global _supervisor, _start_time, _active_requests
        
        llm_available = False
        rag_available = False
        
        if _supervisor and _supervisor.llm_client:
            llm_available = await _supervisor.llm_client.check_health()
        
        if _supervisor and _supervisor.rag_client:
            rag_available = await _supervisor.rag_client.check_health()
        
        uptime = time.monotonic() - _start_time if _start_time > 0 else 0
        
        return HealthResponse(
            status="ok" if llm_available else "degraded",
            llm_available=llm_available,
            rag_available=rag_available,
            memory_available=_supervisor is not None and _supervisor.memory_manager is not None,
            checkpoint_available=_supervisor is not None and _supervisor.checkpoint_manager is not None,
            uptime_seconds=round(uptime, 1),
            active_requests=_active_requests,
        )
    
    @app.get("/api/v1/agent/stats", response_model=StatsResponse)
    async def get_stats():
        """获取系统统计信息"""
        global _supervisor
        
        llm_stats = {}
        rag_stats = {}
        memory_stats = {}
        agent_stats = {}
        
        if _supervisor:
            if _supervisor.llm_client:
                llm_stats = _supervisor.llm_client.stats
            if _supervisor.rag_client:
                rag_stats = _supervisor.rag_client.stats
            if _supervisor.memory_manager:
                memory_stats = await _supervisor.memory_manager.get_stats()
            agent_stats = await _supervisor.get_stats()
        
        return StatsResponse(
            llm_stats=llm_stats,
            rag_stats=rag_stats,
            memory_stats=memory_stats,
            agent_stats=agent_stats,
        )
    
    # =================================================================
    # 核心Agent接口
    # =================================================================
    
    @app.post("/api/v1/agent/chat", response_model=AgentResponse)
    async def agent_chat(request: ChatRequest):
        """通用Agent对话接口
        
        自动识别用户意图并路由到对应的Agent子图。
        支持附带代码和报告内容。
        
        请求示例:
        ```json
        {
            "user_input": "请检查这段代码的质量",
            "code": "def foo(): return 1/0",
            "user_id": "user_001"
        }
        ```
        """
        global _supervisor, _active_requests
        
        if _supervisor is None:
            raise HTTPException(status_code=503, detail="系统未初始化完成")
        
        async with _request_lock:
            _active_requests += 1
        
        try:
            result = await _supervisor.run(
                user_input=request.user_input,
                user_id=request.user_id,
                session_id=request.session_id,
                code=request.code,
                report_content=request.report_content,
            )
            
            return AgentResponse(
                success=(result.get("subgraph_status") != "error"),
                **result,
                timestamp=time.strftime("%Y-%m-%dT%H:%M:%S"),
            )
            
        except Exception as e:
            logger.error(f"Agent对话异常: {e}", exc_info=True)
            raise HTTPException(status_code=500, detail=str(e))
        finally:
            async with _request_lock:
                _active_requests -= 1
    
    @app.post("/api/v1/agent/code-check", response_model=AgentResponse)
    async def code_check(request: CodeCheckRequest):
        """代码检查接口
        
        对提交的代码进行全面的质量检查。
        """
        prompt = f"请对以下代码进行全面检查，包括{', '.join(request.check_types)}等方面的分析。\n\n语言: {request.language}"
        
        chat_req = ChatRequest(
            user_input=prompt,
            code=request.code,
            user_id=request.user_id,
            session_id=request.session_id,
        )
        return await agent_chat(chat_req)
    
    @app.post("/api/v1/agent/generate-test", response_model=AgentResponse)
    async def generate_test(request: TestGenRequest):
        """测试用例生成接口
        
        为提交的代码生成测试用例。
        """
        target = f"函数 {request.function_name}" if request.function_name else "所有函数"
        prompt = (f"请为以下代码的{target}生成{request.test_type}测试用例。\n\n"
                 f"测试框架: {request.framework}")
        
        chat_req = ChatRequest(
            user_input=prompt,
            code=request.code,
            user_id=request.user_id,
            session_id=request.session_id,
        )
        return await agent_chat(chat_req)
    
    @app.post("/api/v1/agent/analyze-report", response_model=AgentResponse)
    async def analyze_report(request: ReportAnalysisRequest):
        """测试报告分析接口
        
        分析测试报告并生成质量评估。
        """
        prompt = f"请分析以下测试报告，评估测试质量和覆盖率，给出改进建议。\n\n报告格式: {request.report_format}"
        
        chat_req = ChatRequest(
            user_input=prompt,
            report_content=request.report_content,
            user_id=request.user_id,
            session_id=request.session_id,
        )
        return await agent_chat(chat_req)
    
    @app.post("/api/v1/agent/rag-query", response_model=AgentResponse)
    async def rag_query(request: RAGQueryRequest):
        """知识检索接口
        
        通过RAG服务检索知识库获取相关信息。
        """
        prompt = f"请检索以下问题的相关知识: {request.query}\n\n检索类型: {request.search_type}"
        
        chat_req = ChatRequest(
            user_input=prompt,
            user_id=request.user_id,
            session_id=request.session_id,
            metadata={
                "search_type": request.search_type,
                "top_k": request.top_k,
                "category": request.category,
            },
        )
        return await agent_chat(chat_req)
    
    # =================================================================
    # 人工审核接口
    # =================================================================
    
    @app.post("/api/v1/agent/approval", response_model=AgentResponse)
    async def submit_approval(request: ApprovalRequest):
        """提交人工审批结果
        
        当Agent工作流在审批节点暂停时，通过此接口提交审批结果。
        审批通过后工作流自动继续执行。
        """
        global _supervisor
        
        if _supervisor is None:
            raise HTTPException(status_code=503, detail="系统未初始化")
        
        approval_result = {
            "status": request.status,
            "comment": request.comment,
        }
        
        try:
            result = await _supervisor.resume_after_approval(
                session_id=request.session_id,
                approval_result=approval_result,
                user_id=request.approver_id,
            )
            
            return AgentResponse(
                success=True,
                final_response=result.get("final_response", ""),
                approval_status=request.status,
                session_id=request.session_id,
                timestamp=time.strftime("%Y-%m-%dT%H:%M:%S"),
            )
            
        except Exception as e:
            logger.error(f"审批处理失败: {e}", exc_info=True)
            raise HTTPException(status_code=500, detail=str(e))
    
    @app.get("/api/v1/agent/approval/{session_id}")
    async def get_approval_status(session_id: str):
        """查询审批状态
        
        获取指定会话的审批状态。
        """
        global _supervisor
        
        if _supervisor is None:
            raise HTTPException(status_code=503, detail="系统未初始化")
        
        status = await _supervisor.get_approval_status(session_id)
        
        return {
            "session_id": session_id,
            "approval_status": status or "none",
        }
    
    # =================================================================
    # 根路径
    # =================================================================
    
    @app.get("/")
    async def root():
        """根路径 - 系统信息"""
        return {
            "name": "Agent智能体系统",
            "version": "1.0.0",
            "description": "支持100人异步并发访问的Agent智能体系统",
            "docs": "/docs",
            "health": "/api/v1/agent/health",
        }


# =================================================================
# 应用实例
# =================================================================

app = create_app()
