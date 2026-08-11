"""MCP 工具定义 - 文件系统操作.

提供安全的文件读写、列表、搜索等基础操作。
所有高风险操作（删除、覆盖）需要经过 HITL 审批。
"""

from __future__ import annotations

import os
from pathlib import Path
from typing import Any

from src.config.logging_config import get_logger
from src.config.settings import get_settings

logger = get_logger(__name__)

TOOL_DEFINITIONS = [
    {
        "name": "fs_read_file",
        "description": "读取指定路径的文件内容",
        "parameters": {
            "type": "object",
            "properties": {
                "path": {"type": "string", "description": "文件路径（相对于沙箱目录）"},
                "encoding": {"type": "string", "default": "utf-8"},
            },
            "required": ["path"],
        },
    },
    {
        "name": "fs_write_file",
        "description": "写入内容到指定文件（会创建父目录）",
        "parameters": {
            "type": "object",
            "properties": {
                "path": {"type": "string", "description": "文件路径"},
                "content": {"type": "string", "description": "文件内容"},
            },
            "required": ["path", "content"],
        },
    },
    {
        "name": "fs_list_dir",
        "description": "列出目录内容",
        "parameters": {
            "type": "object",
            "properties": {
                "path": {"type": "string", "description": "目录路径，默认根目录"},
            },
        },
    },
    {
        "name": "fs_search_files",
        "description": "按 glob 模式搜索文件",
        "parameters": {
            "type": "object",
            "properties": {
                "pattern": {"type": "string", "description": "glob 模式，如 **/*.py"},
            },
            "required": ["pattern"],
        },
    },
    {
        "name": "fs_delete_file",
        "description": "删除指定文件（需要人工审批）",
        "parameters": {
            "type": "object",
            "properties": {
                "path": {"type": "string", "description": "文件路径"},
            },
            "required": ["path"],
        },
        "requires_approval": True,
    },
]


class FileSystemTools:
    """文件系统工具集 - 所有操作限定在沙箱目录内."""

    def __init__(self, sandbox_dir: str | None = None) -> None:
        settings = get_settings()
        self._root = Path(sandbox_dir or settings.sandbox_dir).resolve()
        self._root.mkdir(parents=True, exist_ok=True)

    def _resolve(self, path: str) -> Path:
        """解析路径并确保在沙箱内."""
        resolved = (self._root / path).resolve()
        if not str(resolved).startswith(str(self._root)):
            raise ValueError(f"Path {path} escapes sandbox directory")
        return resolved

    async def execute(self, tool_name: str, params: dict[str, Any]) -> str:
        """执行工具调用."""
        if tool_name == "fs_read_file":
            return await self._read_file(params)
        elif tool_name == "fs_write_file":
            return await self._write_file(params)
        elif tool_name == "fs_list_dir":
            return await self._list_dir(params)
        elif tool_name == "fs_search_files":
            return await self._search_files(params)
        elif tool_name == "fs_delete_file":
            return await self._delete_file(params)
        else:
            return f"Unknown tool: {tool_name}"

    async def _read_file(self, params: dict) -> str:
        path = self._resolve(params["path"])
        encoding = params.get("encoding", "utf-8")
        if not path.exists():
            return f"Error: File not found: {path}"
        if path.stat().st_size > 10 * 1024 * 1024:  # 10MB limit
            return f"Error: File too large: {path}"
        return path.read_text(encoding=encoding)

    async def _write_file(self, params: dict) -> str:
        path = self._resolve(params["path"])
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(params["content"], encoding="utf-8")
        logger.info("File written", path=str(path))
        return f"File written: {path} ({len(params['content'])} bytes)"

    async def _list_dir(self, params: dict) -> str:
        path = self._resolve(params.get("path", "."))
        if not path.is_dir():
            return f"Error: Not a directory: {path}"
        items = []
        for entry in sorted(path.iterdir()):
            suffix = "/" if entry.is_dir() else ""
            items.append(f"  {entry.name}{suffix}")
        return "\n".join(items) if items else "(empty)"

    async def _search_files(self, params: dict) -> str:
        pattern = params["pattern"]
        matches = list(self._root.glob(pattern))
        if not matches:
            return f"No files matching: {pattern}"
        # 限制返回数量
        result = "\n".join(f"  {m.relative_to(self._root)}" for m in matches[:200])
        if len(matches) > 200:
            result += f"\n  ... and {len(matches) - 200} more"
        return result

    async def _delete_file(self, params: dict) -> str:
        path = self._resolve(params["path"])
        if not path.exists():
            return f"Error: File not found: {path}"
        path.unlink()
        logger.warning("File deleted", path=str(path))
        return f"File deleted: {path}"


# 全局工具集实例
_fs_tools: FileSystemTools | None = None


def get_fs_tools() -> FileSystemTools:
    global _fs_tools
    if _fs_tools is None:
        _fs_tools = FileSystemTools()
    return _fs_tools
