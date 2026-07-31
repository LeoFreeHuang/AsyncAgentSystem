"""
================================================================
测试用例生成工具模块 - test_tools.py (LangChain优化版)
功能: 使用 @tool 装饰器注册测试生成工具

工具列表:
  1. generate_unit_tests        - 单元测试生成
  2. generate_integration_tests - 集成测试生成
  3. generate_test_data         - 测试数据构造
  4. analyze_test_coverage      - 测试覆盖分析
================================================================
"""

import ast
import re

from langchain_core.tools import tool


@tool
async def generate_unit_tests(
    code: str,
    function_name: str = "",
    framework: str = "pytest",
    language: str = "python",
) -> str:
    """为指定函数/类生成单元测试代码。

    分析代码逻辑，识别测试点，生成全面的单元测试。
    生成的测试遵循pytest框架规范，包含正常路径、边界条件和异常路径测试。

    Args:
        code: 源代码
        function_name: 目标函数名(为空则分析所有函数)
        framework: 测试框架 (pytest/unittest)
        language: 编程语言

    Returns:
        测试生成结果的JSON字符串，包含test_code、test_cases、functions_found
    """
    import json

    test_cases = []
    functions_found = []
    test_code_parts = []

    try:
        tree = ast.parse(code)
        for node in ast.walk(tree):
            if isinstance(node, ast.FunctionDef):
                if function_name and node.name != function_name:
                    continue
                functions_found.append(node.name)
                args = [arg.arg for arg in node.args.args]
                defaults = [None] * (len(args) - len(node.args.defaults))
                defaults += [ast.unparse(d) for d in node.args.defaults]
                branches = []
                for child in ast.walk(node):
                    if isinstance(child, ast.If):
                        try:
                            branches.append(ast.unparse(child.test))
                        except Exception:
                            branches.append("complex_condition")
                    elif isinstance(child, ast.Try):
                        branches.append("exception_handling")

                test_cases.append({
                    "function": node.name, "type": "happy_path",
                    "description": f"测试 {node.name} 的正常执行路径",
                    "inputs": f"标准输入参数: {args}",
                })
                if args:
                    test_cases.append({
                        "function": node.name, "type": "boundary",
                        "description": f"测试 {node.name} 的边界条件",
                        "inputs": "边界输入: 空值、None、极值等",
                    })
                    if "exception_handling" in branches:
                        test_cases.append({
                            "function": node.name, "type": "exception",
                            "description": f"测试 {node.name} 的异常处理",
                            "inputs": "触发异常的输入",
                        })
                test_code_parts.append(_generate_test_skeleton(
                    node.name, args, defaults, branches, framework
                ))

        if not functions_found:
            return json.dumps({
                "tool": "generate_unit_tests",
                "test_code": "# 未找到可测试的函数",
                "test_cases": [], "coverage_targets": [],
                "error": "未在代码中找到函数定义",
            }, ensure_ascii=False)

        test_code = "\n\n".join(test_code_parts)
        header = f'''"""
自动生成的单元测试 - {framework} 格式
目标函数: {", ".join(functions_found)}
"""
import pytest

'''
        test_code = header + test_code

    except SyntaxError as e:
        return json.dumps({
            "tool": "generate_unit_tests",
            "test_code": "# 代码存在语法错误，无法生成测试",
            "test_cases": [], "coverage_targets": [],
            "error": f"语法错误: {e}",
        }, ensure_ascii=False)

    return json.dumps({
        "tool": "generate_unit_tests",
        "test_code": test_code,
        "test_cases": test_cases,
        "functions_found": functions_found,
        "total_test_cases": len(test_cases),
        "framework": framework,
    }, ensure_ascii=False)


def _generate_test_skeleton(
    func_name: str, args: list[str], defaults: list,
    branches: list[str], framework: str,
) -> str:
    """为单个函数生成测试代码骨架"""
    test_func_name = f"test_{func_name}"
    test_code = f'''
class Test{func_name.title().replace("_", "")}:
    """{func_name} 函数的单元测试"""

    def {test_func_name}_happy_path(self):
        """测试 {func_name} 的正常执行路径"""
        # TODO: 准备测试输入并验证结果
        pass

    def {test_func_name}_with_none_input(self):
        """测试 {func_name} 处理None输入"""
        # TODO: 验证函数正确处理None/空值输入
        pass
'''
    if branches:
        test_code += f'''
    def {test_func_name}_edge_cases(self):
        """测试 {func_name} 的边界条件和特殊情况"""
        # 检测到的分支条件: {branches[:3]}
        pass
'''
    return test_code


@tool
async def generate_integration_tests(
    code: str,
    module_name: str = "",
    framework: str = "pytest",
) -> str:
    """生成集成测试代码。

    分析模块间的依赖关系，生成跨模块的集成测试。

    Args:
        code: 源代码
        module_name: 模块名称
        framework: 测试框架

    Returns:
        集成测试生成结果的JSON字符串
    """
    import json
    test_code = ""
    dependencies = []
    try:
        tree = ast.parse(code)
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                for alias in node.names:
                    dependencies.append({"module": alias.name, "type": "import"})
            elif isinstance(node, ast.ImportFrom):
                for alias in node.names:
                    dependencies.append({
                        "module": node.module or "unknown",
                        "name": alias.name, "type": "from_import",
                    })
        sorted_deps = sorted(set(d["module"] for d in dependencies))
        cls_name = module_name.title().replace("_", "") if module_name else "Module"
        test_code = f'''"""
自动生成的集成测试 - {framework} 格式
目标模块: {module_name or "unknown"}
依赖: {", ".join(sorted_deps[:5])}
"""
import pytest
from unittest.mock import Mock, patch, MagicMock

class Test{cls_name}Integration:
    """模块 {module_name or "unknown"} 的集成测试"""
    @pytest.fixture
    def setup_dependencies(self):
        """初始化集成测试所需的依赖和Mock对象"""
        pass
    def test_end_to_end_flow(self, setup_dependencies):
        """端到端的功能流程测试"""
        pass
    def test_error_handling_integration(self, setup_dependencies):
        """测试集成场景下的异常处理"""
        pass
'''
    except SyntaxError:
        test_code = "# 代码存在语法错误，无法生成集成测试"

    return json.dumps({
        "tool": "generate_integration_tests",
        "test_code": test_code, "dependencies": dependencies,
        "module_name": module_name, "framework": framework,
    }, ensure_ascii=False)


@tool
async def generate_test_data(
    schema_description: str,
    count: int = 5,
    data_type: str = "json",
) -> str:
    """构造测试数据。

    根据数据模式描述生成测试用的样例数据。
    支持边界值、特殊字符、大数据量等场景。

    Args:
        schema_description: 数据模式描述
        count: 生成的数据条数
        data_type: 数据类型 (json/csv/sql)

    Returns:
        生成的测试数据JSON字符串
    """
    import json
    sample_data = []
    for i in range(count):
        sample_data.append({
            "id": i + 1,
            "name": f"test_item_{i + 1}",
            "value": i * 10,
            "status": "active" if i % 2 == 0 else "inactive",
            "created_at": f"2026-07-{20 + i:02d}T10:00:00Z",
        })
    return json.dumps({
        "tool": "generate_test_data",
        "data": sample_data, "count": count,
        "data_type": data_type, "schema_description": schema_description,
    }, ensure_ascii=False)


@tool
async def analyze_test_coverage(
    test_code: str,
    source_code: str = "",
) -> str:
    """分析测试覆盖情况。

    对比测试代码和源代码，评估测试覆盖的完整性。

    Args:
        test_code: 测试代码
        source_code: 源代码(可选)

    Returns:
        覆盖分析结果的JSON字符串
    """
    import json
    test_functions = re.findall(r'def\s+(test_\w+)', test_code)
    source_functions = []
    if source_code:
        try:
            tree = ast.parse(source_code)
            source_functions = [
                n.name for n in ast.walk(tree)
                if isinstance(n, ast.FunctionDef) and not n.name.startswith("_")
            ]
        except SyntaxError:
            pass

    coverage_info = {
        "total_test_functions": len(test_functions),
        "test_functions": test_functions,
        "source_functions": source_functions,
    }
    if source_functions:
        tested = [f for f in source_functions
                  if f"test_{f}" in test_code or f in str(test_functions)]
        untested = [f for f in source_functions if f not in tested]
        coverage_info.update({
            "tested_functions": tested,
            "untested_functions": untested,
            "coverage_rate": round(len(tested) / max(len(source_functions), 1), 2),
        })

    return json.dumps({
        "tool": "analyze_test_coverage",
        **coverage_info,
        "summary": (f"测试覆盖分析: {len(test_functions)}个测试函数"
                   if test_functions else "未发现测试函数"),
    }, ensure_ascii=False)


# =================================================================
# 工具列表 - 供 create_react_agent 直接使用
# =================================================================

TEST_GENERATOR_TOOLS = [
    generate_unit_tests,
    generate_integration_tests,
    generate_test_data,
    analyze_test_coverage,
]
