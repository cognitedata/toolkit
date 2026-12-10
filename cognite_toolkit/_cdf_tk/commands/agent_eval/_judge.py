"""The LLM judge that scores agent answers.

@cognite/cli scores with the Phoenix evaluators (@arizeai/phoenix-evals) and sends the judge prompt to CDF
chat completions. This module sends the same prompt: a system message that asks for a JSON object
with `explanation` and `label`, followed by the Phoenix prompt template with the case's values filled in.
"""

import json
import os
import re
from collections.abc import Sequence
from typing import Any

from cognite_toolkit._cdf_tk.client.resource_classes.openai import ChatCompletionRequest, OpenAIMessage

from ._errors import AgentEvalError
from ._judge_templates import JudgeTemplate
from ._models import Classification, ScoreResult
from ._scorers import ScorerBase, ScoringContext
from ._service import EvalService

DEFAULT_JUDGE_MODEL = "azure/gpt-5"
JUDGE_MODEL_ENV = "EVAL_JUDGE_MODEL"
_PLACEHOLDER = re.compile(r"\{\{\s*(\w+)\s*\}\}")


def _non_blank(value: str | None) -> str | None:
    return value.strip() if value and value.strip() else None


def configured_judge_model(judge_model: str | None = None) -> str | None:
    """The judge model set by --judge-model, then EVAL_JUDGE_MODEL. None if neither is set to a non-blank value."""
    return _non_blank(judge_model) or _non_blank(os.environ.get(JUDGE_MODEL_ENV))


def resolve_judge_model_id(judge_model: str | None = None, agent_model: str | None = None) -> str:
    """The judge model: --judge-model, then EVAL_JUDGE_MODEL, then the agent's model, then azure/gpt-5."""
    return configured_judge_model(judge_model) or _non_blank(agent_model) or DEFAULT_JUDGE_MODEL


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

    def __init__(self, model_id: str, service: EvalService) -> None:
        self.model_id = model_id
        self.service = service

    def classify(self, template: JudgeTemplate, variables: dict[str, str]) -> Classification:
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
        return Classification(label=label, score=template.choices[label], explanation=explanation)

    def evaluate(self, scorer: ScorerBase, context: ScoringContext) -> ScoreResult | None:
        """Score the turn. Returns None if the scorer is skipped."""
        variables = scorer.judge_variables(context)
        if variables is None:
            return None
        try:
            verdict = self.classify(scorer.template, variables)
        except AgentEvalError:
            raise
        except Exception as error:
            raise AgentEvalError(
                f"Phoenix {scorer.type} judge failed ({error}). Judge uses CDF POST .../ai/openai/chat/completions."
            ) from error
        return ScoreResult(
            case_id=context.case_id,
            turn_index=context.turn_index,
            scorer_type=scorer.type,
            score=verdict.score,
            passed=verdict.label == scorer.passing_label,
            label=verdict.label,
            explanation=verdict.explanation,
        )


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
