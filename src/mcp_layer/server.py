"""MCP SSE Server - 对外暴露 MCP 标准协议接口.

通过 SSE (Server-Sent Events) 提供工具发现和调用服务。
"""

from __future__ import annotations

import asyncio
import json
from typing import Any

from fastapi import FastAPI, Request
from fastapi.responses import StreamingResponse
from pydantic import BaseModel

from src.config.logging_config import get_logger
from src.mcp_layer.client import get_mcp_client

logger = get_logger(__name__)


class MCPToolCallRequest(BaseModel):
    """MCP 工具调用请求."""
    method: str
    params: dict[str, Any] = {}


class MCPServer:
    """简单的 MCP SSE Server 实现."""

    def __init__(self) -> None:
        self._app = FastAPI(title="MCP Server", version="1.0.0")
        self._client = get_mcp_client()
        self._setup_routes()

    def _setup_routes(self) -> None:
        app = self._app

        @app.get("/health")
        async def health():
            return {"status": "ok"}

        @app.get("/tools/list")
        async def list_tools():
            """列出所有可用工具."""
            tools = self._client.get_all_tool_definitions()
            return {"tools": tools}

        @app.post("/tools/call")
        async def call_tool(request: MCPToolCallRequest):
            """调用指定工具."""
            try:
                result = await self._client.execute_tool(
                    request.method, request.params
                )
                return {
                    "content": [{"type": "text", "text": result}],
                    "isError": result.startswith("Error:"),
                }
            except Exception as e:
                logger.error("Tool call failed", tool=request.method, error=str(e))
                return {
                    "content": [{"type": "text", "text": f"Error: {e}"}],
                    "isError": True,
                }

        @app.get("/sse")
        async def sse_endpoint(request: Request):
            """SSE 端点 - 用于实时推送工具执行结果."""
            async def event_stream():
                # 简单的心跳 + 事件推送
                while True:
                    if await request.is_disconnected():
                        break
                    yield f"data: {json.dumps({'type': 'heartbeat'})}\n\n"
                    await asyncio.sleep(30)

            return StreamingResponse(
                event_stream(),
                media_type="text/event-stream",
                headers={
                    "Cache-Control": "no-cache",
                    "Connection": "keep-alive",
                },
            )

    @property
    def app(self) -> FastAPI:
        return self._app


def create_mcp_server() -> MCPServer:
    return MCPServer()
