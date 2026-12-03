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
from ._judge_templates import JudgeTemplate
from ._models import CaseRun, ScoreResult
from ._runner import EvalChatService
from ._scorers import ScoringContext
from ._suite import EvalCase

DEFAULT_JUDGE_MODEL = "azure/gpt-5"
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


WarnFn = Callable[[str, str | None], None]


def make_case_scorer(judge: CdfJudge, warn: WarnFn | None = None) -> Callable[[EvalCase, CaseRun], list[ScoreResult]]:
    """Scores all scorers of all turns of a case, in order. Skipped scorers are left out, with a warning."""

    def score_case(case: EvalCase, run: CaseRun) -> list[ScoreResult]:
        if len(run.turns) < len(case.turns):
            raise AgentEvalError(
                f'Only {len(run.turns)} of {len(case.turns)} turns of case "{case.id}" ({case.source}) were run.',
                hint="This is an internal mismatch between scored turns and executed turns.",
            )
        results: list[ScoreResult] = []
        for turn_index, turn in enumerate(case.turns):
            context = ScoringContext(case.id, turn_index, run.turns[turn_index], run.turns[:turn_index], case.tools)
            for scorer in turn.scorers or []:
                result = scorer.evaluate(context, judge)
                if result is not None:
                    results.append(result)
                elif warn is not None:
                    warn(
                        f'Warning: Skipping {scorer.type} scorer on case "{case.id}": no tools available.',
                        "Add a tools field to the scorer, case, or eval.yaml root.",
                    )
        return results

    return score_case
