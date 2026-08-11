"""MCP 工具定义 - Docker 沙箱执行.

在隔离的 Docker 容器中执行代码，确保安全性。
执行操作需要 HITL 审批。
"""

from __future__ import annotations

import asyncio
import subprocess
import tempfile
import uuid
from pathlib import Path
from typing import Any

from src.config.logging_config import get_logger

logger = get_logger(__name__)

TOOL_DEFINITIONS = [
    {
        "name": "sandbox_exec_python",
        "description": "在 Docker 沙箱中执行 Python 代码（需要人工审批）",
        "parameters": {
            "type": "object",
            "properties": {
                "code": {"type": "string", "description": "Python 代码"},
                "timeout_seconds": {"type": "integer", "default": 30},
                "env": {"type": "object", "description": "环境变量"},
            },
            "required": ["code"],
        },
        "requires_approval": True,
    },
    {
        "name": "sandbox_exec_shell",
        "description": "在 Docker 沙箱中执行 Shell 命令（需要人工审批）",
        "parameters": {
            "type": "object",
            "properties": {
                "command": {"type": "string", "description": "Shell 命令"},
                "timeout_seconds": {"type": "integer", "default": 30},
            },
            "required": ["command"],
        },
        "requires_approval": True,
    },
    {
        "name": "sandbox_run_tests",
        "description": "在沙箱中运行 pytest 测试",
        "parameters": {
            "type": "object",
            "properties": {
                "test_code": {"type": "string", "description": "测试代码"},
                "source_code": {"type": "string", "description": "被测源代码"},
            },
            "required": ["test_code"],
        },
        "requires_approval": True,
    },
]


class SandboxTools:
    """Docker 沙箱执行工具集.

    本地开发时可使用 subprocess (无 Docker 模式)，生产环境必须使用 Docker。
    """

    def __init__(self, use_docker: bool = False) -> None:
        self._use_docker = use_docker
        self._sandbox_image = "python:3.11-slim"

    async def execute(self, tool_name: str, params: dict[str, Any]) -> str:
        if tool_name == "sandbox_exec_python":
            return await self._exec_python(params)
        elif tool_name == "sandbox_exec_shell":
            return await self._exec_shell(params)
        elif tool_name == "sandbox_run_tests":
            return await self._run_tests(params)
        else:
            return f"Unknown tool: {tool_name}"

    async def _exec_python(self, params: dict) -> str:
        code = params["code"]
        timeout = params.get("timeout_seconds", 30)
        env = params.get("env", {})

        if self._use_docker:
            return await self._docker_exec("python3", ["-c", code], timeout, env)
        else:
            return await self._local_exec(["python", "-c", code], timeout, env)

    async def _exec_shell(self, params: dict) -> str:
        command = params["command"]
        timeout = params.get("timeout_seconds", 30)

        if self._use_docker:
            return await self._docker_exec("sh", ["-c", command], timeout)
        else:
            return await self._local_exec(["powershell", "-Command", command], timeout)

    async def _run_tests(self, params: dict) -> str:
        test_code = params["test_code"]
        source_code = params.get("source_code", "")

        # 写入临时文件并执行
        tmp_dir = Path(tempfile.mkdtemp(prefix="sandbox_test_"))
        try:
            test_file = tmp_dir / f"test_{uuid.uuid4().hex[:8]}.py"
            if source_code:
                src_file = tmp_dir / f"src_{uuid.uuid4().hex[:8]}.py"
                src_file.write_text(source_code, encoding="utf-8")
            test_file.write_text(test_code, encoding="utf-8")

            cmd = ["python", "-m", "pytest", str(test_file), "-v", "--tb=short"]
            return await self._local_exec(cmd, timeout=60)
        finally:
            # 清理
            import shutil
            shutil.rmtree(tmp_dir, ignore_errors=True)

    async def _local_exec(
        self, cmd: list[str], timeout: int = 30, env: dict | None = None
    ) -> str:
        """本地 subprocess 执行."""
        try:
            proc = await asyncio.create_subprocess_exec(
                *cmd,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
                env=env,
            )
            stdout, stderr = await asyncio.wait_for(
                proc.communicate(), timeout=timeout
            )
            result = stdout.decode("utf-8", errors="replace")
            if stderr:
                result += "\n[stderr]\n" + stderr.decode("utf-8", errors="replace")
            if proc.returncode != 0:
                result += f"\n[exit code: {proc.returncode}]"
            return result.strip() or "(no output)"
        except asyncio.TimeoutError:
            return f"Error: Execution timed out ({timeout}s)"
        except FileNotFoundError:
            return "Error: Python not found in PATH"
        except Exception as e:
            return f"Error: {e}"

    async def _docker_exec(
        self, entrypoint: str, args: list[str], timeout: int = 30, env: dict | None = None
    ) -> str:
        """Docker 容器执行."""
        docker_cmd = [
            "docker", "run", "--rm",
            "--network", "none",
            "--memory", "512m",
            "--cpus", "1",
            "--timeout", str(timeout),
        ]
        if env:
            for k, v in env.items():
                docker_cmd.extend(["-e", f"{k}={v}"])

        docker_cmd.extend([self._sandbox_image, entrypoint] + args)

        try:
            proc = await asyncio.create_subprocess_exec(
                *docker_cmd,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
            )
            stdout, stderr = await asyncio.wait_for(
                proc.communicate(), timeout=timeout + 5
            )
            return stdout.decode("utf-8", errors="replace") or "(no output)"
        except asyncio.TimeoutError:
            return f"Error: Docker execution timed out ({timeout}s)"
        except FileNotFoundError:
            return "Error: Docker not available"
        except Exception as e:
            return f"Error: {e}"


# 全局实例
_sandbox_tools: SandboxTools | None = None


def get_sandbox_tools() -> SandboxTools:
    global _sandbox_tools
    if _sandbox_tools is None:
        _sandbox_tools = SandboxTools(use_docker=False)
    return _sandbox_tools
