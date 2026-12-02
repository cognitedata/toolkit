"""The LLM judge that scores agent answers.

@cognite/cli scores with the Phoenix evaluators (@arizeai/phoenix-evals) and sends the judge prompt to CDF
chat completions. This module sends the same prompt: a system message that asks for a JSON object
with `explanation` and `label`, followed by the Phoenix prompt template with the case's values filled in.
"""

import json
import re
from collections.abc import Callable, Sequence
from typing import Any

from cognite_toolkit._cdf_tk.client.resource_classes.openai import ChatCompletionRequest, OpenAIMessage

from ._errors import AgentEvalError
from ._judge_templates import JUDGE_TEMPLATES, JudgeTemplate
from ._runner import CaseRun, EvalChatService, ScoreResult, ToolCall, format_tool_invocation, format_tool_names
from ._suite import (
    CorrectnessScorer,
    EvalCase,
    EvalTool,
    FaithfulnessScorer,
    Scorer,
    ToolInvocationScorer,
    ToolSelectionScorer,
)

DEFAULT_JUDGE_MODEL = "azure/gpt-5"
PASS_THRESHOLD = 0.5
_PASS_FAIL_LABELS: dict[str, tuple[str, str]] = {
    "correctness": ("correct", "incorrect"),
    "faithfulness": ("faithful", "unfaithful"),
    "toolSelection": ("correct", "incorrect"),
    "toolInvocation": ("correct", "incorrect"),
}
_PLACEHOLDER = re.compile(r"\{\{\s*(\w+)\s*\}\}")


def render_template(template: str, variables: dict[str, str]) -> str:
    return _PLACEHOLDER.sub(lambda match: variables.get(match.group(1), ""), template)


def _response_schema(labels: Sequence[str]) -> dict[str, Any]:
    # Same JSON Schema, with the same key order, as the Phoenix classifier sends through the AI SDK.
    return {
        "$schema": "http://json-schema.org/draft-07/schema#",
        "type": "object",
        "properties": {"explanation": {"type": "string"}, "label": {"type": "string", "enum": list(labels)}},
        "required": ["explanation", "label"],
        "additionalProperties": False,
    }


def json_response_instruction(labels: Sequence[str]) -> str:
    schema = json.dumps(_response_schema(labels), separators=(",", ":"))
    return (
        "Respond with a single valid JSON object only. No markdown code fences or extra text.\n"
        f"The JSON must conform to this schema: {schema}"
    )


class CdfJudge:
    """Classifies an answer with a judge prompt template, using a CDF language model."""

    def __init__(self, model_id: str, service: EvalChatService) -> None:
        self.model_id = model_id
        self.service = service

    def classify(self, template: JudgeTemplate, variables: dict[str, str]) -> dict[str, Any]:
        labels = list(template.choices)
        request = ChatCompletionRequest(
            model=self.model_id,
            messages=[
                OpenAIMessage(role="system", content=json_response_instruction(labels)),
                OpenAIMessage(role="user", content=render_template(template.template, variables)),
            ],
        )
        response = self.service.post_chat_completions(request)
        content = response.choices[0].message.content if response.choices else None
        label, explanation = _parse_classification(content or "", labels)
        return {"score": template.choices[label], "label": label, "explanation": explanation}


def _parse_classification(content: str, labels: Sequence[str]) -> tuple[str, str]:
    try:
        parsed = json.loads(content)
    except ValueError:
        raise ValueError("No object generated: could not parse the response.") from None
    if (
        not isinstance(parsed, dict)
        or parsed.get("label") not in labels
        or not isinstance(parsed.get("explanation"), str)
    ):
        raise ValueError("No object generated: response did not match schema.")
    return parsed["label"], parsed["explanation"]


def scorer_passed(scorer_type: str, result: dict[str, Any]) -> bool:
    labels = _PASS_FAIL_LABELS.get(scorer_type)
    if labels is not None:
        if result.get("label") == labels[0]:
            return True
        if result.get("label") == labels[1]:
            return False
    score = result.get("score")
    return (score if isinstance(score, int | float) else 0) >= PASS_THRESHOLD


def conversation_context(run: CaseRun, turn_index: int) -> str:
    previous = run.turns[:turn_index]
    if not previous:
        return ""
    lines = "\n".join(f"User: {turn.input}\nAssistant: {turn.output}" for turn in previous)
    return f"Conversation so far:\n{lines}\n"


def format_available_tools(tools: Sequence[EvalTool]) -> str:
    return "\n".join(f"{tool.name}: {tool.description}" for tool in tools)


def _format_tool_selection(calls: Sequence[ToolCall]) -> str:
    return format_tool_names(calls) if calls else "No tools called"


def _format_tool_invocations(calls: Sequence[ToolCall]) -> str:
    return "\n".join(format_tool_invocation(call) for call in calls) if calls else "No tools called"


def _run_judge(
    judge: CdfJudge, case_id: str, turn_index: int, scorer_type: str, variables: dict[str, str]
) -> ScoreResult:
    try:
        result = judge.classify(JUDGE_TEMPLATES[scorer_type], variables)
    except AgentEvalError:
        raise
    except Exception as error:
        raise AgentEvalError(
            f"Phoenix {scorer_type} judge failed ({error}). Judge uses CDF POST .../ai/openai/chat/completions."
        ) from error
    return ScoreResult(
        case_id=case_id,
        turn_index=turn_index,
        scorer_type=scorer_type,
        score=result["score"],
        passed=scorer_passed(scorer_type, result),
        label=result.get("label"),
        explanation=result.get("explanation"),
    )


WarnFn = Callable[[str, str | None], None]


def evaluate_scorer(
    case: EvalCase, turn_index: int, scorer: Scorer, run: CaseRun, judge: CdfJudge, warn: WarnFn | None = None
) -> ScoreResult | None:
    """Score one scorer on one turn. Returns None if a tool scorer is skipped because no tools are declared."""
    if turn_index >= len(run.turns):
        raise AgentEvalError(
            f'No agent response recorded for turn {turn_index + 1} of case "{case.id}" ({case.source}).',
            hint="This is an internal mismatch between scored turns and executed turns.",
        )
    turn = run.turns[turn_index]
    context = conversation_context(run, turn_index)

    if isinstance(scorer, CorrectnessScorer):
        variables = {
            "input": f"{context}User question:\n{turn.input}\n\nCriteria:\n{scorer.criteria}",
            "output": turn.output,
        }
        return _run_judge(judge, case.id, turn_index, scorer.type, variables)

    current_question = f"{context}Current question:\n{turn.input}" if context else turn.input
    if isinstance(scorer, FaithfulnessScorer):
        variables = {"input": current_question, "output": turn.output, "context": scorer.ground_truth}
        return _run_judge(judge, case.id, turn_index, scorer.type, variables)

    if not isinstance(scorer, ToolSelectionScorer | ToolInvocationScorer):
        raise AgentEvalError(f"Unsupported scorer type: {scorer.type}")
    tools = scorer.tools if scorer.tools is not None else case.tools
    if not tools:
        if warn is not None:
            warn(
                f'Warning: Skipping {scorer.type} scorer on case "{case.id}": no tools available.',
                "Add a tools field to the scorer, case, or eval.yaml root.",
            )
        return None
    selection = (
        _format_tool_selection(turn.tool_calls)
        if isinstance(scorer, ToolSelectionScorer)
        else _format_tool_invocations(turn.tool_calls)
    )
    variables = {"input": current_question, "availableTools": format_available_tools(tools), "toolSelection": selection}
    return _run_judge(judge, case.id, turn_index, scorer.type, variables)


def make_case_scorer(judge: CdfJudge, warn: WarnFn | None = None) -> Callable[[EvalCase, CaseRun], list[ScoreResult]]:
    """Scores all scorers of all turns of a case, in order."""

    def score_case(case: EvalCase, run: CaseRun) -> list[ScoreResult]:
        results = (
            evaluate_scorer(case, turn_index, scorer, run, judge, warn)
            for turn_index, turn in enumerate(case.turns)
            for scorer in turn.scorers or []
        )
        return [result for result in results if result is not None]

    return score_case
