"""
================================================================
测试报告分析工具模块 - report_tools.py
功能: 提供测试报告解析和分析的工具函数

工具列表:
  1. parse_coverage_report    - 解析覆盖率报告
  2. analyze_test_failures    - 分析测试失败原因
  3. generate_quality_report  - 生成综合质量报告
  4. analyze_trends           - 分析测试趋势
================================================================
"""

import json
import re
from datetime import datetime

from langchain_core.tools import tool


@tool
async def parse_coverage_report(
    report_content: str,
    report_format: str = "json",
) -> str:
    """解析代码覆盖率报告
    
    支持多种格式的覆盖率报告解析:
    - JSON格式 (pytest-cov, coverage.py输出)
    - XML格式 (Cobertura)
    - 文本格式
    
    Args:
        report_content: 覆盖率报告内容
        report_format: 报告格式 (json/xml/text)
        
    Returns:
        结构化的覆盖率数据
    """
    coverage_data = {
        "line_coverage": 0.0,
        "branch_coverage": 0.0,
        "function_coverage": 0.0,
        "total_lines": 0,
        "covered_lines": 0,
        "uncovered_lines": [],
        "file_details": [],
    }
    
    try:
        if report_format == "json":
            data = json.loads(report_content)
            totals = data.get("totals", {})
            coverage_data.update({
                "line_coverage": round(totals.get("percent_covered", 0), 2),
                "total_lines": totals.get("num_statements", 0),
                "covered_lines": totals.get("covered_lines", 0),
                "branch_coverage": round(totals.get("branch_coverage", 0), 2),
            })
            
            # 解析文件级别的覆盖详情
            for file_info in data.get("files", {}).values():
                coverage_data["file_details"].append({
                    "file": file_info.get("path", "unknown"),
                    "line_coverage": round(
                        file_info.get("summary", {}).get("percent_covered", 0), 2
                    ),
                    "uncovered_lines": file_info.get("missing_lines", []),
                })
                
        elif report_format == "text":
            # 解析文本格式的覆盖率报告
            # 例如: "TOTAL 123 0 45 78%"
            match = re.search(
                r'TOTAL\s+(\d+)\s+\d+\s+(\d+)\s+(\d+)%',
                report_content,
            )
            if match:
                total_lines = int(match.group(1))
                uncovered = int(match.group(2))
                pct = int(match.group(3))
                coverage_data.update({
                    "total_lines": total_lines,
                    "covered_lines": total_lines - uncovered,
                    "uncovered_lines_count": uncovered,
                    "line_coverage": pct,
                })
                
        elif report_format == "xml":
            # 简化的XML解析
            match = re.search(
                r'line-rate="([\d.]+)"',
                report_content,
            )
            if match:
                coverage_data["line_coverage"] = round(
                    float(match.group(1)) * 100, 2
                )
                branch_match = re.search(
                    r'branch-rate="([\d.]+)"',
                    report_content,
                )
                if branch_match:
                    coverage_data["branch_coverage"] = round(
                        float(branch_match.group(1)) * 100, 2
                    )
    
    except json.JSONDecodeError:
        coverage_data["error"] = "无法解析JSON格式的覆盖率报告"
    except Exception as e:
        coverage_data["error"] = f"解析覆盖率报告失败: {e}"
    
    
    return {
        "tool": "parse_coverage_report",
        **coverage_data,
        "summary": (f"覆盖率分析: 行覆盖率 {coverage_data['line_coverage']}%，"
                   f"分支覆盖率 {coverage_data['branch_coverage']}%"),
    }


@tool
async def analyze_test_failures(
    test_results: str,
    result_format: str = "pytest",
) -> str:
    """分析测试失败原因
    
    解析测试结果，识别失败模式，提供修复建议。
    
    Args:
        test_results: 测试结果输出
        result_format: 结果格式 (pytest/unittest/junit)
        
    Returns:
        失败分析结果
    """
    failures = []
    error_patterns = []
    
    if result_format == "pytest":
        # 解析pytest输出
        # 提取 FAILED 行
        failed_pattern = re.findall(
            r'FAILED\s+([^\n]+)',
            test_results,
        )
        for fail in failed_pattern:
            failures.append({
                "test": fail.strip(),
                "status": "FAILED",
            })
        
        # 提取错误类型
        error_types = re.findall(
            r'(\w+Error|\w+Exception):\s*([^\n]+)',
            test_results,
        )
        for err_type, err_msg in error_types:
            error_patterns.append({
                "type": err_type,
                "message": err_msg.strip(),
                "frequency": 1,
            })
        
        # 统计摘要
        passed = len(re.findall(r'(\d+)\s+passed', test_results))
        failed = len(re.findall(r'(\d+)\s+failed', test_results))
        error_count = len(re.findall(r'(\d+)\s+error', test_results))
    
    elif result_format == "unittest":
        failures = re.findall(r'FAIL:\s*([^\n]+)', test_results)
        errors = re.findall(r'ERROR:\s*([^\n]+)', test_results)
        failures.extend([{"test": e.strip(), "status": "ERROR"} for e in errors])
    
    else:
        # 通用解析
        failures = re.findall(r'(?:FAIL|ERROR).*?[:：]\s*([^\n]+)', test_results)
    
    
    return {
        "tool": "analyze_test_failures",
        "total_failures": len(failures),
        "failures": failures,
        "error_patterns": error_patterns,
        "summary": (f"测试失败分析: {len(failures)}个失败用例, "
                   f"{len(error_patterns)}种错误模式"),
    }


@tool
async def generate_quality_report(
    coverage_data: dict = None,
    failure_data: dict = None,
    metrics: dict = None,
) -> str:
    """生成综合软件质量报告
    
    整合覆盖率、失败分析、代码度量等数据，生成全面的质量评估。
    
    Args:
        coverage_data: 覆盖率数据 (来自parse_coverage_report)
        failure_data: 失败分析数据 (来自analyze_test_failures)
        metrics: 额外的代码度量指标
        
    Returns:
        综合质量报告
    """
    coverage_data = coverage_data or {}
    failure_data = failure_data or {}
    metrics = metrics or {}
    
    # 计算综合质量分数
    quality_score = 100.0
    
    # 覆盖率影响
    line_coverage = coverage_data.get("line_coverage", 0)
    if line_coverage < 60:
        quality_score -= 30
    elif line_coverage < 80:
        quality_score -= 15
    elif line_coverage < 90:
        quality_score -= 5
    
    # 失败用例影响
    total_failures = failure_data.get("total_failures", 0)
    if total_failures > 10:
        quality_score -= 25
    elif total_failures > 5:
        quality_score -= 15
    elif total_failures > 0:
        quality_score -= 5 * total_failures
    
    quality_score = max(0, quality_score)
    
    # 确定质量等级
    if quality_score >= 90:
        grade = "A"
        assessment = "优秀"
    elif quality_score >= 80:
        grade = "B"
        assessment = "良好"
    elif quality_score >= 70:
        grade = "C"
        assessment = "一般"
    elif quality_score >= 60:
        grade = "D"
        assessment = "较差"
    else:
        grade = "F"
        assessment = "不合格"
    
    # 生成改进建议
    improvements = []
    if line_coverage < 80:
        improvements.append({
            "priority": "high",
            "area": "测试覆盖率",
            "suggestion": f"当前行覆盖率{line_coverage}%，建议提升至80%以上",
            "action": "为未覆盖的关键代码路径添加测试用例",
        })
    if total_failures > 0:
        improvements.append({
            "priority": "critical",
            "area": "测试失败",
            "suggestion": f"存在{total_failures}个失败的测试用例，需要立即修复",
            "action": "优先修复高频失败的错误模式",
        })
    
    
    return {
        "tool": "generate_quality_report",
        "quality_score": quality_score,
        "grade": grade,
        "assessment": assessment,
        "metrics": {
            "line_coverage": line_coverage,
            "total_failures": total_failures,
            **metrics,
        },
        "improvements": improvements,
        "generated_at": datetime.now().isoformat(),
        "summary": f"综合质量评估: {grade}级 ({quality_score}分) - {assessment}",
    }


@tool
async def analyze_trends(
    historical_data: list[dict],
    metric: str = "coverage",
) -> str:
    """分析测试趋势
    
    对比历史数据，识别测试质量的趋势变化。
    
    Args:
        historical_data: 历史数据列表，每项包含 date 和 value
        metric: 分析指标
        
    Returns:
        趋势分析结果
    """
    if not historical_data:
        return {
            "tool": "analyze_trends",
            "trend": "no_data",
            "summary": "无历史数据，无法进行趋势分析",
        }
    
    # 按日期排序
    sorted_data = sorted(historical_data, key=lambda x: x.get("date", ""))
    
    # 计算趋势
    values = [d.get("value", 0) for d in sorted_data]
    
    if len(values) >= 2:
        first = values[0]
        last = values[-1]
        change = last - first
        change_pct = round((change / max(first, 1)) * 100, 1)
        
        if change_pct > 5:
            trend = "improving"
            trend_desc = f"上升趋势 (+{change_pct}%)"
        elif change_pct < -5:
            trend = "declining" 
            trend_desc = f"下降趋势 ({change_pct}%)"
        else:
            trend = "stable"
            trend_desc = f"稳定 ({change_pct:+.1f}%)"
    else:
        trend = "insufficient_data"
        trend_desc = "数据不足"
    
    
    return {
        "tool": "analyze_trends",
        "metric": metric,
        "trend": trend,
        "trend_description": trend_desc,
        "data_points": len(historical_data),
        "current_value": values[-1] if values else None,
        "avg_value": round(sum(values) / len(values), 2) if values else 0,
        "summary": f"{metric}趋势: {trend_desc}",
    }


# =================================================================
# 工具列表 - 供 create_react_agent 直接使用
# =================================================================

REPORT_ANALYZER_TOOLS = [
    parse_coverage_report,
    analyze_test_failures,
    generate_quality_report,
    analyze_trends,
]
