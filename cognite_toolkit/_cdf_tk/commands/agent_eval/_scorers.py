"""The scorers of an eval turn.

Each scorer is both its entry in the eval suite file and the logic that scores a turn with it: it picks
its judge prompt template, fills in the template variables from the turn, and decides whether the judge's
label passes. Adding a scorer means adding a class here and to `Scorer`.
"""

from abc import ABC, abstractmethod
from collections.abc import Sequence
from dataclasses import dataclass
from typing import Annotated, Any, ClassVar, Literal, Protocol

from pydantic import Field

from ._errors import AgentEvalError
from ._judge_templates import JUDGE_TEMPLATES, JudgeTemplate
from ._models import EvalModel, EvalTool, ScoreResult, ToolList, TurnRun

PASS_THRESHOLD = 0.5
NO_TOOLS_CALLED = "No tools called"


class Judge(Protocol):
    """Classifies an answer with a judge prompt template. `CdfJudge` implements it against CDF."""

    def classify(self, template: JudgeTemplate, variables: dict[str, str]) -> dict[str, Any]: ...


@dataclass(frozen=True)
class ScoringContext:
    """What a scorer sees of a case: the turn to score, the turns before it, and the case's tools."""

    case_id: str
    turn_index: int
    turn: TurnRun
    history: Sequence[TurnRun]
    # Tools for the tool scorers that do not declare their own.
    tools: Sequence[EvalTool] | None = None

    @property
    def conversation(self) -> str:
        if not self.history:
            return ""
        lines = "\n".join(f"User: {turn.input}\nAssistant: {turn.output}" for turn in self.history)
        return f"Conversation so far:\n{lines}\n"

    @property
    def question(self) -> str:
        """The turn's input, after the earlier turns if there are any."""
        conversation = self.conversation
        return f"{conversation}Current question:\n{self.turn.input}" if conversation else self.turn.input


class ScorerBase(EvalModel, ABC):
    type: str
    template: ClassVar[JudgeTemplate]
    passing_label: ClassVar[str]

    @abstractmethod
    def judge_variables(self, context: ScoringContext) -> dict[str, str] | None:
        """The template variables for the turn, or None if the scorer cannot run on it."""

    def passed(self, label: str | None, score: int | float) -> bool:
        if label in self.template.choices:
            return label == self.passing_label
        return score >= PASS_THRESHOLD

    def evaluate(self, context: ScoringContext, judge: Judge) -> ScoreResult | None:
        """Score the turn. Returns None if the scorer is skipped."""
        variables = self.judge_variables(context)
        if variables is None:
            return None
        try:
            result = judge.classify(self.template, variables)
        except AgentEvalError:
            raise
        except Exception as error:
            raise AgentEvalError(
                f"Phoenix {self.type} judge failed ({error}). Judge uses CDF POST .../ai/openai/chat/completions."
            ) from error
        score = result["score"]
        label = result.get("label")
        return ScoreResult(
            case_id=context.case_id,
            turn_index=context.turn_index,
            scorer_type=self.type,
            score=score,
            passed=self.passed(label, score),
            label=label,
            explanation=result.get("explanation"),
        )


class CorrectnessScorer(ScorerBase):
    type: Literal["correctness"]
    criteria: str = Field(min_length=1)
    template = JUDGE_TEMPLATES["correctness"]
    passing_label = "correct"

    def judge_variables(self, context: ScoringContext) -> dict[str, str]:
        question = f"{context.conversation}User question:\n{context.turn.input}\n\nCriteria:\n{self.criteria}"
        return {"input": question, "output": context.turn.output}


class FaithfulnessScorer(ScorerBase):
    type: Literal["faithfulness"]
    ground_truth: str = Field(min_length=1)
    template = JUDGE_TEMPLATES["faithfulness"]
    passing_label = "faithful"

    def judge_variables(self, context: ScoringContext) -> dict[str, str]:
        return {"input": context.question, "output": context.turn.output, "context": self.ground_truth}


class ToolScorer(ScorerBase):
    """A scorer that judges the agent's tool calls against the available tools. Skipped if there are none."""

    tools: ToolList | None = None
    passing_label = "correct"

    @abstractmethod
    def format_tool_calls(self, turn: TurnRun) -> str:
        """The agent's tool calls, as the judge sees them."""

    def judge_variables(self, context: ScoringContext) -> dict[str, str] | None:
        tools = self.tools if self.tools is not None else context.tools
        if not tools:
            return None
        return {
            "input": context.question,
            "availableTools": "\n".join(f"{tool.name}: {tool.description}" for tool in tools),
            "toolSelection": self.format_tool_calls(context.turn) if context.turn.tool_calls else NO_TOOLS_CALLED,
        }


class ToolSelectionScorer(ToolScorer):
    type: Literal["toolSelection"]
    template = JUDGE_TEMPLATES["toolSelection"]

    def format_tool_calls(self, turn: TurnRun) -> str:
        return ", ".join(call.name for call in turn.tool_calls)


class ToolInvocationScorer(ToolScorer):
    type: Literal["toolInvocation"]
    template = JUDGE_TEMPLATES["toolInvocation"]

    def format_tool_calls(self, turn: TurnRun) -> str:
        return "\n".join(call.format_invocation() for call in turn.tool_calls)


Scorer = Annotated[
    CorrectnessScorer | FaithfulnessScorer | ToolSelectionScorer | ToolInvocationScorer,
    Field(discriminator="type"),
]
