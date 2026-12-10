"""The eval report, `report.json`, in the format of `cognite agents eval --report-dir`."""

import json
from pathlib import Path
from typing import Any

from ._errors import AgentEvalError
from ._runner import CaseResult, EvalSummary, case_verdict_passed, count_verdict_passes, is_unexpected_pass

REPORT_JSON = "report.json"
REPORT_VERSION = 1


def serialize_error(error: BaseException) -> dict[str, Any]:
    output: dict[str, Any] = {
        "name": type(error).__name__,
        "message": error.message if isinstance(error, AgentEvalError) else str(error),
    }
    if isinstance(error, AgentEvalError) and error.hint:
        output["hint"] = error.hint
    if isinstance(error.__cause__, Exception):
        output["cause"] = serialize_error(error.__cause__)
    return output


def _serialize_case(result: CaseResult) -> dict[str, Any]:
    case = result.eval_case
    output: dict[str, Any] = {"id": case.id, "source": case.source}
    if case.tags:
        output["tags"] = case.tags
    output["expectPass"] = case.expect_pass
    output["scorersPassed"] = result.passed
    output["verdictPassed"] = case_verdict_passed(result)
    if case.context_information is not None:
        output["contextInformation"] = case.context_information.dump()
    if result.run is not None:
        output["turns"] = [
            {
                "input": turn.input,
                "output": turn.output,
                "toolCalls": [call.dump() for call in turn.tool_calls],
            }
            for turn in result.run.turns
        ]
    scores: list[dict[str, Any]] = []
    for score in result.scores:
        item: dict[str, Any] = {"turnIndex": score.turn_index, "scorerType": score.scorer_type, "score": score.score}
        if score.label is not None:
            item["label"] = score.label
        if score.explanation is not None:
            item["explanation"] = score.explanation
        item["passed"] = score.passed
        scores.append(item)
    output["scores"] = scores
    if result.invoke_error is not None:
        output["invokeError"] = serialize_error(result.invoke_error)
    if result.score_error is not None:
        output["scoreError"] = serialize_error(result.score_error)
    output["chatDurationMs"] = result.chat_duration_ms
    if result.judge_duration_ms is not None:
        output["judgeDurationMs"] = result.judge_duration_ms
    output["durationMs"] = result.duration_ms
    return output


def build_report_document(summary: EvalSummary, meta: dict[str, Any]) -> dict[str, Any]:
    results = summary.results
    passed = sum(1 for result in results if result.passed)
    met_expectations = count_verdict_passes(results)
    return {
        "version": REPORT_VERSION,
        "meta": meta,
        "summary": {
            "totalCases": len(results) + summary.skipped_cases,
            "passedCases": passed,
            "failedCases": len(results) - passed,
            "skippedCases": summary.skipped_cases,
            "metExpectations": met_expectations,
            "verdictFailures": len(results) - met_expectations,
            "unexpectedPassCount": sum(1 for result in results if is_unexpected_pass(result)),
            "chatDurationMs": sum(result.chat_duration_ms for result in results),
            "judgeDurationMs": sum(result.judge_duration_ms or 0 for result in results),
            "durationMs": sum(result.duration_ms for result in results),
        },
        "cases": [_serialize_case(result) for result in results],
    }


def write_report(report_dir: Path, summary: EvalSummary, meta: dict[str, Any]) -> Path:
    """Write report.json to the directory, and return its path."""
    report_dir.mkdir(parents=True, exist_ok=True)
    # The report holds the agent's answers and tool results, so git ignores it unless the user decides otherwise.
    gitignore = report_dir / ".gitignore"
    if not gitignore.exists():
        gitignore.write_text("# Written by cdf dev run agent-eval.\n*\n", encoding="utf-8")
    document = build_report_document(summary, {**meta, "reportDir": str(report_dir)})
    json_path = report_dir / REPORT_JSON
    json_path.write_text(json.dumps(document, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    return json_path
