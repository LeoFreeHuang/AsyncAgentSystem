"""MCP 工具定义 - AST 代码解析.

提供 Python/JavaScript 代码的 AST 解析、结构化分析能力。
"""

from __future__ import annotations

import ast
from typing import Any

from src.config.logging_config import get_logger

logger = get_logger(__name__)

TOOL_DEFINITIONS = [
    {
        "name": "ast_parse_python",
        "description": "解析 Python 代码的 AST 结构，返回函数、类、导入等信息",
        "parameters": {
            "type": "object",
            "properties": {
                "code": {"type": "string", "description": "Python 源代码"},
            },
            "required": ["code"],
        },
    },
    {
        "name": "ast_get_function_info",
        "description": "获取指定函数/方法的签名、参数、返回类型、docstring",
        "parameters": {
            "type": "object",
            "properties": {
                "code": {"type": "string", "description": "Python 源代码"},
                "function_name": {"type": "string", "description": "函数名"},
            },
            "required": ["code", "function_name"],
        },
    },
    {
        "name": "ast_list_symbols",
        "description": "列出代码中所有符号（类、函数、变量、导入）",
        "parameters": {
            "type": "object",
            "properties": {
                "code": {"type": "string", "description": "源代码"},
            },
            "required": ["code"],
        },
    },
]


class ASTTools:
    """AST 解析工具集."""

    @staticmethod
    def _safe_parse(code: str) -> ast.AST | None:
        try:
            return ast.parse(code)
        except SyntaxError as e:
            return None

    async def execute(self, tool_name: str, params: dict[str, Any]) -> str:
        code = params.get("code", "")

        if tool_name == "ast_parse_python":
            return self._parse_python(code)
        elif tool_name == "ast_get_function_info":
            return self._get_function_info(code, params.get("function_name", ""))
        elif tool_name == "ast_list_symbols":
            return self._list_symbols(code)
        else:
            return f"Unknown tool: {tool_name}"

    def _parse_python(self, code: str) -> str:
        tree = self._safe_parse(code)
        if tree is None:
            return "Error: Invalid Python syntax"

        functions = []
        classes = []
        imports = []

        for node in ast.walk(tree):
            if isinstance(node, ast.FunctionDef):
                args = [a.arg for a in node.args.args]
                functions.append(f"  def {node.name}({', '.join(args)})")
            elif isinstance(node, ast.AsyncFunctionDef):
                args = [a.arg for a in node.args.args]
                functions.append(f"  async def {node.name}({', '.join(args)})")
            elif isinstance(node, ast.ClassDef):
                bases = [ast.unparse(b) for b in node.bases] if node.bases else []
                base_str = f"({', '.join(bases)})" if bases else ""
                classes.append(f"  class {node.name}{base_str}")
            elif isinstance(node, ast.Import):
                for alias in node.names:
                    imports.append(f"  import {alias.name}")
            elif isinstance(node, ast.ImportFrom):
                names = ", ".join(a.name for a in node.names)
                imports.append(f"  from {node.module} import {names}")

        parts = []
        if imports:
            parts.append("Imports:\n" + "\n".join(imports[:30]))
        if classes:
            parts.append("Classes:\n" + "\n".join(classes[:30]))
        if functions:
            parts.append("Functions:\n" + "\n".join(functions[:50]))

        return "\n\n".join(parts) if parts else "No symbols found"

    def _get_function_info(self, code: str, function_name: str) -> str:
        tree = self._safe_parse(code)
        if tree is None:
            return "Error: Invalid Python syntax"

        for node in ast.walk(tree):
            if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)) and node.name == function_name:
                args = []
                for a in node.args.args:
                    arg_str = a.arg
                    if a.annotation:
                        arg_str += f": {ast.unparse(a.annotation)}"
                    args.append(arg_str)

                returns = ""
                if node.returns:
                    returns = f" -> {ast.unparse(node.returns)}"

                docstring = ast.get_docstring(node) or "(no docstring)"

                decorators = []
                for dec in node.decorator_list:
                    decorators.append(f"@{ast.unparse(dec)}")

                result = f"def {function_name}({', '.join(args)}){returns}:\n"
                if decorators:
                    result = "\n".join(decorators) + "\n" + result
                result += f'    """{docstring}"""\n'
                result += f"    # {len(node.body)} statements"
                return result

        return f"Function '{function_name}' not found"

    def _list_symbols(self, code: str) -> str:
        tree = self._safe_parse(code)
        if tree is None:
            return "Error: Invalid syntax"

        symbols = []
        for node in ast.walk(tree):
            if isinstance(node, ast.FunctionDef):
                symbols.append(f"  [func] {node.name} (line {node.lineno})")
            elif isinstance(node, ast.AsyncFunctionDef):
                symbols.append(f"  [async func] {node.name} (line {node.lineno})")
            elif isinstance(node, ast.ClassDef):
                symbols.append(f"  [class] {node.name} (line {node.lineno})")
            elif isinstance(node, ast.Name) and isinstance(node.ctx, ast.Store):
                symbols.append(f"  [var] {node.id} (line {node.lineno})")

        return "\n".join(symbols[:100]) if symbols else "No symbols found"


# 全局实例
_ast_tools: ASTTools | None = None


def get_ast_tools() -> ASTTools:
    global _ast_tools
    if _ast_tools is None:
        _ast_tools = ASTTools()
    return _ast_tools
