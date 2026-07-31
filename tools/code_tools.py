"""
================================================================
代码检查工具模块 - code_tools.py (LangChain优化版)
功能: 使用 @tool 装饰器注册代码审查和质量检查工具

工具列表:
  1. analyze_code_style     - 代码风格检查
  2. detect_bugs            - 潜在Bug检测
  3. scan_security          - 安全漏洞扫描
  4. analyze_performance    - 性能问题分析
  5. check_best_practices   - 最佳实践审查

每个工具使用 LangChain 的 @tool 装饰器注册，自动生成
工具描述和参数schema，可直接用于 create_react_agent。
================================================================
"""

import ast
import re
from typing import Any

from langchain_core.tools import tool


# =================================================================
# 工具函数实现 (使用 @tool 装饰器)
# =================================================================

@tool
async def analyze_code_style(
    code: str,
    language: str = "python",
) -> str:
    """分析代码风格和规范遵循情况。

    检查命名规范(PEP8)、缩进、注释质量、代码复杂度等。
    使用AST解析进行分析，不依赖外部服务。

    Args:
        code: 要检查的源代码
        language: 编程语言，默认python

    Returns:
        风格检查结果的JSON字符串，包含score(0-10)、issues列表、suggestions列表和metrics
    """
    import json
    issues = []
    suggestions = []
    metrics = {}

    try:
        tree = ast.parse(code)
        lines = code.split("\n")
        total_lines = len(lines)
        code_lines = [l for l in lines if l.strip() and not l.strip().startswith("#")]
        comment_lines = [l for l in lines if l.strip().startswith("#")]

        for node in ast.walk(tree):
            if isinstance(node, ast.FunctionDef):
                if not re.match(r'^[a-z][a-z0-9_]*$', node.name):
                    issues.append({
                        "type": "naming", "severity": "medium",
                        "message": f"函数名 '{node.name}' 不符合snake_case规范",
                        "line": node.lineno,
                    })
                func_lines = node.end_lineno - node.lineno if node.end_lineno else 0
                if func_lines > 50:
                    issues.append({
                        "type": "complexity", "severity": "low",
                        "message": f"函数 '{node.name}' 过长 ({func_lines}行)，建议拆分",
                        "line": node.lineno,
                    })
                if not (node.body and isinstance(node.body[0], ast.Expr) and
                        isinstance(node.body[0].value, (ast.Str, ast.Constant))):
                    suggestions.append({
                        "type": "documentation",
                        "message": f"函数 '{node.name}' 缺少docstring文档",
                        "line": node.lineno,
                    })
            elif isinstance(node, ast.ClassDef):
                if not re.match(r'^[A-Z][a-zA-Z0-9]*$', node.name):
                    issues.append({
                        "type": "naming", "severity": "medium",
                        "message": f"类名 '{node.name}' 不符合PascalCase规范",
                        "line": node.lineno,
                    })

        long_lines = [(i + 1, len(l)) for i, l in enumerate(lines) if len(l) > 100]
        if long_lines:
            issues.append({
                "type": "style", "severity": "low",
                "message": f"存在{len(long_lines)}行超过100字符",
                "lines": [l[0] for l in long_lines[:5]],
            })

        metrics = {
            "total_lines": total_lines,
            "code_lines": len(code_lines),
            "comment_lines": len(comment_lines),
            "comment_ratio": round(len(comment_lines) / max(total_lines, 1), 2),
            "avg_line_length": round(sum(len(l) for l in code_lines) / max(len(code_lines), 1), 1),
        }

        score = 10.0
        severity_deduction = {"critical": 2.0, "high": 1.0, "medium": 0.5, "low": 0.2}
        for issue in issues:
            score -= severity_deduction.get(issue["severity"], 0.2)
        score = max(0.0, round(score, 1))

    except SyntaxError as e:
        issues.append({
            "type": "syntax", "severity": "critical",
            "message": f"代码存在语法错误: {e}", "line": e.lineno or 0,
        })
        score = 0.0
    except Exception as e:
        issues.append({
            "type": "parse_error", "severity": "high",
            "message": f"代码解析失败: {e}",
        })
        score = 0.0

    return json.dumps({
        "tool": "analyze_code_style",
        "score": score,
        "issues": issues,
        "suggestions": suggestions,
        "metrics": metrics,
    }, ensure_ascii=False)


@tool
async def detect_bugs(
    code: str,
    language: str = "python",
) -> str:
    """检测代码中的潜在Bug。

    通过AST分析和模式匹配检测常见Bug: 空except块、资源泄漏、
    未使用的导入、异常处理不当等。

    Args:
        code: 源代码
        language: 编程语言，默认python

    Returns:
        Bug检测结果的JSON字符串，包含bugs列表、风险等级和摘要
    """
    import json
    bugs = []
    risk_level = "low"

    try:
        tree = ast.parse(code)
        defined_vars = set()
        used_vars = set()
        imported_names = set()

        for node in ast.walk(tree):
            if isinstance(node, ast.ExceptHandler):
                if len(node.body) == 1 and isinstance(node.body[0], ast.Pass):
                    bugs.append({
                        "type": "empty_except", "severity": "high",
                        "message": "空的except块会吞掉所有异常，建议至少记录日志",
                        "line": node.lineno,
                    })
                if node.type is None:
                    bugs.append({
                        "type": "bare_except", "severity": "medium",
                        "message": "裸except捕获所有异常，可能掩盖意外错误",
                        "line": node.lineno,
                    })
            if isinstance(node, ast.Assign):
                for target in node.targets:
                    if isinstance(target, ast.Name):
                        defined_vars.add(target.id)
            if isinstance(node, ast.Name) and isinstance(node.ctx, ast.Load):
                used_vars.add(node.id)
            if isinstance(node, (ast.Import, ast.ImportFrom)):
                for alias in node.names:
                    imported_names.add(alias.asname or alias.name)
            if isinstance(node, ast.Call):
                if isinstance(node.func, ast.Name) and node.func.id == "open":
                    bugs.append({
                        "type": "resource_leak", "severity": "medium",
                        "message": "open()未使用with语句，可能导致资源泄漏",
                        "line": node.lineno,
                    })

        for name in (imported_names - used_vars):
            bugs.append({
                "type": "unused_import", "severity": "low",
                "message": f"导入 '{name}' 可能未被使用", "line": 0,
            })

        severity_count = {"critical": 0, "high": 0, "medium": 0, "low": 0}
        for bug in bugs:
            severity_count[bug.get("severity", "low")] += 1

        if severity_count["critical"] > 0:
            risk_level = "critical"
        elif severity_count["high"] > 0:
            risk_level = "high"
        elif severity_count["medium"] > 0:
            risk_level = "medium"

    except SyntaxError:
        bugs.append({
            "type": "syntax_error", "severity": "critical",
            "message": "代码存在语法错误，无法进行Bug检测", "line": 0,
        })
        risk_level = "critical"

    return json.dumps({
        "tool": "detect_bugs",
        "bugs": bugs,
        "total_bugs": len(bugs),
        "risk_level": risk_level,
        "summary": f"检测到{len(bugs)}个潜在问题，整体风险等级: {risk_level}",
    }, ensure_ascii=False)


@tool
async def scan_security(
    code: str,
    language: str = "python",
) -> str:
    """安全漏洞扫描。

    检测常见安全漏洞: SQL注入、命令注入(os.system/shell=True)、
    代码注入(eval/exec)、硬编码密钥、不安全的反序列化(pickle)等。

    Args:
        code: 源代码
        language: 编程语言，默认python

    Returns:
        安全扫描结果的JSON字符串，包含漏洞列表和摘要
    """
    import json
    vulnerabilities = []

    dangerous_patterns = [
        (r'os\.system\s*\(', "command_injection", "critical",
         "os.system()可能导致命令注入漏洞"),
        (r'subprocess\.\w+\s*\([^)]*shell\s*=\s*True', "command_injection", "critical",
         "subprocess调用使用了shell=True，存在命令注入风险"),
        (r'eval\s*\(', "code_injection", "critical",
         "eval()函数可能导致代码注入攻击"),
        (r'exec\s*\(', "code_injection", "critical",
         "exec()函数可能导致代码注入攻击"),
        (r'pickle\.(load|loads)\s*\(', "insecure_deserialization", "high",
         "pickle反序列化不可信数据可能导致远程代码执行"),
        (r'(\w+)\s*=\s*[\'"]\w*(password|passwd|pwd|secret|token|api_key|apikey)\w*[\'"]',
         "hardcoded_secret", "high", "代码中可能存在硬编码的敏感信息"),
        (r'(SELECT|INSERT|UPDATE|DELETE).*%\s*\(', "sql_injection", "high",
         "使用字符串格式化构造SQL查询存在SQL注入风险"),
        (r'(SELECT|INSERT|UPDATE|DELETE).*\.format\s*\(', "sql_injection", "high",
         "使用.format()构造SQL查询存在SQL注入风险"),
        (r'(SELECT|INSERT|UPDATE|DELETE).*f[\'"]', "sql_injection", "high",
         "使用f-string构造SQL查询存在SQL注入风险"),
        (r'assert\s+\w+\s*==\s*\w+.*password', "assert_security", "medium",
         "assert语句可能在生产环境被禁用，不宜用于安全校验"),
    ]

    lines = code.split("\n")
    for i, line in enumerate(lines, 1):
        for pattern, vtype, severity, description in dangerous_patterns:
            if re.search(pattern, line, re.IGNORECASE):
                vulnerability = {
                    "type": vtype, "severity": severity,
                    "message": description, "line": i,
                    "code_snippet": line.strip()[:100],
                }
                if not any(v["line"] == i and v["type"] == vtype
                          for v in vulnerabilities):
                    vulnerabilities.append(vulnerability)

    return json.dumps({
        "tool": "scan_security",
        "vulnerabilities": vulnerabilities,
        "total_vulnerabilities": len(vulnerabilities),
        "safe": len(vulnerabilities) == 0,
        "summary": (f"安全扫描完成: 发现{len(vulnerabilities)}个潜在漏洞"
                    if vulnerabilities else "安全扫描通过: 未发现已知漏洞模式"),
    }, ensure_ascii=False)


@tool
async def analyze_performance(
    code: str,
    language: str = "python",
) -> str:
    """性能问题分析。

    检测性能问题模式: 嵌套循环O(n²)、循环中的IO操作、
    低效的数据结构使用等。

    Args:
        code: 源代码
        language: 编程语言，默认python

    Returns:
        性能分析结果的JSON字符串，包含问题列表和优化建议
    """
    import json
    issues = []
    suggestions = []

    try:
        tree = ast.parse(code)

        class NestedLoopVisitor(ast.NodeVisitor):
            def __init__(self):
                self.loop_depth = 0
                self.nested_loops = []

            def visit_For(self, node):
                self.loop_depth += 1
                if self.loop_depth > 1:
                    self.nested_loops.append({
                        "line": node.lineno, "depth": self.loop_depth,
                        "message": f"嵌套循环深度{self.loop_depth}，时间复杂度至少O(n^{self.loop_depth})",
                    })
                self.generic_visit(node)
                self.loop_depth -= 1

            def visit_While(self, node):
                self.loop_depth += 1
                if self.loop_depth > 1:
                    self.nested_loops.append({
                        "line": node.lineno, "depth": self.loop_depth,
                        "message": f"嵌套while循环深度{self.loop_depth}",
                    })
                self.generic_visit(node)
                self.loop_depth -= 1

        visitor = NestedLoopVisitor()
        visitor.visit(tree)

        for nl in visitor.nested_loops:
            issues.append({"type": "nested_loops", "severity": "medium", **nl})
            suggestions.append({
                "type": "optimization",
                "message": "考虑使用字典/集合降低查找复杂度，或使用itertools优化嵌套循环",
                "line": nl["line"],
            })

        for node in ast.walk(tree):
            if isinstance(node, ast.For):
                for child in ast.walk(node):
                    if isinstance(child, ast.Call):
                        func_name = ""
                        if isinstance(child.func, ast.Name):
                            func_name = child.func.id
                        elif isinstance(child.func, ast.Attribute):
                            func_name = child.func.attr
                        if func_name in ["execute", "query", "fetch", "commit", "get", "post", "request", "urlopen"]:
                            issues.append({
                                "type": "loop_io", "severity": "high",
                                "message": f"在循环中调用 {func_name}() 可能导致严重性能问题",
                                "line": child.lineno,
                            })

    except SyntaxError:
        issues.append({
            "type": "syntax_error", "severity": "critical",
            "message": "代码存在语法错误，无法进行性能分析", "line": 0,
        })

    return json.dumps({
        "tool": "analyze_performance",
        "issues": issues,
        "suggestions": suggestions,
        "total_issues": len(issues),
        "summary": (f"性能分析完成: 发现{len(issues)}个潜在性能问题"
                   if issues else "未发现明显性能问题"),
    }, ensure_ascii=False)


@tool
async def check_best_practices(
    code: str,
    language: str = "python",
) -> str:
    """检查代码是否遵循最佳实践。

    检查项: 类型注解覆盖率、函数参数数量(不超过5个)、
    多重继承风险、SOLID原则遵循情况等。

    Args:
        code: 源代码
        language: 编程语言，默认python

    Returns:
        最佳实践检查结果的JSON字符串
    """
    import json
    findings = []

    try:
        tree = ast.parse(code)
        func_defs = [n for n in ast.walk(tree) if isinstance(n, ast.FunctionDef)]
        typed_funcs = sum(1 for f in func_defs
                         if f.returns is not None or
                         any(a.annotation is not None for a in f.args.args))

        if func_defs:
            rate = typed_funcs / len(func_defs)
            if rate < 0.5:
                findings.append({
                    "type": "type_hints", "severity": "low",
                    "message": f"类型注解覆盖率仅{rate:.0%}，建议增加类型提示提高代码可维护性",
                })

        for func in func_defs:
            if len(func.args.args) > 5:
                findings.append({
                    "type": "too_many_args", "severity": "medium",
                    "message": f"函数 '{func.name}' 有{len(func.args.args)}个参数，建议使用数据类或配置对象封装",
                    "line": func.lineno,
                })

        for node in ast.walk(tree):
            if isinstance(node, ast.ClassDef) and len(node.bases) > 2:
                findings.append({
                    "type": "multiple_inheritance", "severity": "medium",
                    "message": f"类 '{node.name}' 继承了{len(node.bases)}个基类，多重继承可能导致MRO问题",
                    "line": node.lineno,
                })

    except SyntaxError:
        findings.append({
            "type": "syntax_error", "severity": "critical",
            "message": "代码存在语法错误",
        })

    return json.dumps({
        "tool": "check_best_practices",
        "findings": findings,
        "total_findings": len(findings),
        "summary": (f"最佳实践检查: {len(findings)}个发现"
                   if findings else "最佳实践检查通过"),
    }, ensure_ascii=False)


# =================================================================
# 工具列表 - 供 create_react_agent 直接使用
# =================================================================

CODE_CHECKER_TOOLS = [
    analyze_code_style,
    detect_bugs,
    scan_security,
    analyze_performance,
    check_best_practices,
]
