"""MCP 客户端 - 统一工具调用入口.

聚合所有本地工具模块，提供统一的工具发现和执行接口。
支持未来扩展为真正的 MCP stdio/SSE 客户端。
"""

from __future__ import annotations

import asyncio
from typing import Any

from src.config.logging_config import get_logger
from src.config.settings import get_settings
from src.mcp_layer.tools.filesystem import FileSystemTools, get_fs_tools, TOOL_DEFINITIONS as FS_TOOLS
from src.mcp_layer.tools.ast_parser import ASTTools, get_ast_tools, TOOL_DEFINITIONS as AST_TOOLS
from src.mcp_layer.tools.sandbox import SandboxTools, get_sandbox_tools, TOOL_DEFINITIONS as SANDBOX_TOOLS
from src.mcp_layer.tools.vector_search import VectorSearchTools, get_vec_tools, TOOL_DEFINITIONS as VECDB_TOOLS

logger = get_logger(__name__)


class MCPClient:
    """统一的 MCP 客户端 - 聚合所有工具模块."""

    def __init__(self) -> None:
        self._fs: FileSystemTools | None = None
        self._ast: ASTTools | None = None
        self._sandbox: SandboxTools | None = None
        self._vec: VectorSearchTools | None = None

    @property
    def fs(self) -> FileSystemTools:
        if self._fs is None:
            self._fs = get_fs_tools()
        return self._fs

    @property
    def ast(self) -> ASTTools:
        if self._ast is None:
            self._ast = get_ast_tools()
        return self._ast

    @property
    def sandbox(self) -> SandboxTools:
        if self._sandbox is None:
            self._sandbox = get_sandbox_tools()
        return self._sandbox

    @property
    def vec(self) -> VectorSearchTools:
        if self._vec is None:
            self._vec = get_vec_tools()
        return self._vec

    @staticmethod
    def get_all_tool_definitions() -> list[dict[str, Any]]:
        """获取所有工具的定义（用于 LLM function calling）."""
        tools = []
        tools.extend(FS_TOOLS)
        tools.extend(AST_TOOLS)
        tools.extend(SANDBOX_TOOLS)
        tools.extend(VECDB_TOOLS)
        return tools

    @staticmethod
    def get_approval_required_tools() -> set[str]:
        """获取需要人工审批的工具名称集合."""
        approval_tools = set()
        for tools in [FS_TOOLS, AST_TOOLS, SANDBOX_TOOLS, VECDB_TOOLS]:
            for t in tools:
                if t.get("requires_approval"):
                    approval_tools.add(t["name"])
        # 合并配置中的审批工具
        settings = get_settings()
        approval_tools.update(settings.approval_tools)
        return approval_tools

    async def execute_tool(
        self, tool_name: str, params: dict[str, Any]
    ) -> str:
        """执行工具调用 - 根据工具名称路由到对应模块."""
        logger.info("MCP tool execution", tool=tool_name)

        # 路由到对应工具模块
        if tool_name.startswith("fs_"):
            return await self.fs.execute(tool_name, params)
        elif tool_name.startswith("ast_"):
            return await self.ast.execute(tool_name, params)
        elif tool_name.startswith("sandbox_"):
            return await self.sandbox.execute(tool_name, params)
        elif tool_name.startswith("vecdb_"):
            return await self.vec.execute(tool_name, params)
        else:
            return f"Error: Unknown tool '{tool_name}'"

    async def close(self) -> None:
        """关闭客户端连接."""
        pass


# 全局客户端实例
_mcp_client: MCPClient | None = None


def get_mcp_client() -> MCPClient:
    global _mcp_client
    if _mcp_client is None:
        _mcp_client = MCPClient()
    return _mcp_client
