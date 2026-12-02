"""Runs eval cases against an agent: chats with the agent turn by turn and scores the answers.

The chat loop, the parsing of agent responses and the pass/fail rules match `cognite agents eval`
in @cognite/cli.
"""

import json
from collections.abc import Callable, Sequence
from dataclasses import dataclass, field
from typing import Any, Protocol

from pydantic import JsonValue

from cognite_toolkit._cdf_tk.client import ToolkitClient
from cognite_toolkit._cdf_tk.client.http_client import ToolkitAPIError
from cognite_toolkit._cdf_tk.client.resource_classes.agent_chat import (
    AgentChatAgentMessage,
    AgentChatResponse,
    AgentChatResult,
    AgentChatTextContent,
    AgentChatUserMessage,
)
from cognite_toolkit._cdf_tk.client.resource_classes.openai import ChatCompletionRequest, ChatCompletionResponse

from ._errors import AgentEvalError
from ._suite import EvalCase, EvalTool


class EvalChatService(Protocol):
    """The calls the runner and the judge make. `EvalService` implements them against CDF."""

    def post_agent_chat(
        self, agent_external_id: str, messages: list[AgentChatUserMessage], cursor: str | None = None
    ) -> AgentChatResponse: ...

    def post_chat_completions(self, request: ChatCompletionRequest) -> ChatCompletionResponse: ...


class EvalService:
    """The CDF calls made during an eval: agent chat and chat completions (the judge)."""

    def __init__(self, client: ToolkitClient) -> None:
        self.client = client

    def post_agent_chat(
        self, agent_external_id: str, messages: list[AgentChatUserMessage], cursor: str | None = None
    ) -> AgentChatResponse:
        try:
            return self.client.agents.chat(agent_external_id, messages, cursor=cursor)
        except ToolkitAPIError as error:
            raise wrap_api_error(error, "Agent chat") from error

    def post_chat_completions(self, request: ChatCompletionRequest) -> ChatCompletionResponse:
        try:
            return self.client.openai.chat_completions(request)
        except ToolkitAPIError as error:
            raise wrap_api_error(error, "Chat completions") from error


def wrap_api_error(error: ToolkitAPIError, label: str) -> AgentEvalError:
    detail = error.response.error.message if error.response is not None else error.message
    suffix = f": {detail}" if detail else ""
    return AgentEvalError(f"{label} failed ({error.code}){suffix}")


@dataclass
class ToolCall:
    name: str
    input: dict[str, JsonValue] = field(default_factory=dict)
    result: dict[str, JsonValue] = field(default_factory=dict)


@dataclass
class AgentTurn:
    output: str
    tool_calls: list[ToolCall]
    cursor: str | None


@dataclass
class TurnRun:
    input: str
    output: str
    tool_calls: list[ToolCall] = field(default_factory=list)


@dataclass
class CaseRun:
    case_id: str
    turns: list[TurnRun]


@dataclass
class ScoreResult:
    case_id: str
    turn_index: int
    scorer_type: str
    score: int | float
    passed: bool
    label: str | None = None
    explanation: str | None = None


@dataclass
class CaseResult:
    eval_case: EvalCase
    scores: list[ScoreResult]
    passed: bool
    run: CaseRun | None = None
    invoke_error: Exception | None = None
    score_error: Exception | None = None


@dataclass
class EvalSummary:
    results: list[CaseResult] = field(default_factory=list)


def case_verdict_passed(result: CaseResult) -> bool:
    """Whether a case met expectations."""
    if result.invoke_error is not None or result.score_error is not None:
        return False
    return result.passed


def count_verdict_passes(results: Sequence[CaseResult]) -> int:
    return sum(1 for result in results if case_verdict_passed(result))


def compact_json(value: Any) -> str:
    try:
        return json.dumps(value, separators=(",", ":"), ensure_ascii=False)
    except (TypeError, ValueError):
        return str(value)


def format_tool_invocation(call: ToolCall) -> str:
    arguments = ", ".join(f"{key}={compact_json(value)}" for key, value in call.input.items())
    return f"{call.name}({arguments})"


def format_tool_names(calls: Sequence[ToolCall | EvalTool]) -> str:
    return ", ".join(call.name for call in calls)


def message_text(message: AgentChatAgentMessage) -> str:
    if message.content.text:
        return message.content.text
    parts = [content.text for reasoning in message.reasoning or [] for content in reasoning.content if content.text]
    return "\n".join(parts).strip()


def _extract_tool_calls(messages: Sequence[AgentChatAgentMessage]) -> list[ToolCall]:
    return [
        ToolCall(name=data.tool_call.name, input=data.tool_call.input, result=data.tool_call.result)
        for message in messages
        for reasoning in message.reasoning or []
        for data in reasoning.data or []
        if data.tool_call is not None and data.tool_call.name
    ]


def extract_agent_turn(response: AgentChatResponse) -> AgentTurn:
    result = response.response
    if not isinstance(result, AgentChatResult) or not result.messages:
        raise AgentEvalError("Unexpected agent chat response shape: no result messages")
    last = result.messages[-1]
    action = next((action.type for action in last.actions or []), None)
    if action is not None:
        raise AgentEvalError(
            f"Agent requested a {action} action, which agent-eval does not support yet",
            hint="Use `cognite agents eval` from @cognite/cli for agents with tool confirmations or user sessions.",
        )
    return AgentTurn(message_text(last), _extract_tool_calls(result.messages), result.cursor)


def invoke_agent_case(
    service: EvalChatService, agent_external_id: str, input: str, cursor: str | None = None
) -> AgentTurn:
    """Send one user message, continuing the conversation at the cursor, and return the agent's answer."""
    message = AgentChatUserMessage(content=AgentChatTextContent(text=input))
    return extract_agent_turn(service.post_agent_chat(agent_external_id, [message], cursor=cursor))


def _annotate_turn_failure(error: Exception, turn_index: int, turn_count: int) -> Exception:
    if turn_count <= 1:
        return error
    message = error.message if isinstance(error, AgentEvalError) else str(error)
    hint = error.hint if isinstance(error, AgentEvalError) else None
    annotated = AgentEvalError(f"turn {turn_index + 1}/{turn_count}: {message}", hint=hint)
    annotated.__cause__ = error
    return annotated


ScoreCase = Callable[[EvalCase, CaseRun], list[ScoreResult]]


def run_case(case: EvalCase, service: EvalChatService, agent_external_id: str, score_case: ScoreCase) -> CaseResult:
    turns: list[TurnRun] = []
    cursor: str | None = None
    for turn_index, turn in enumerate(case.turns):
        try:
            agent_turn = invoke_agent_case(service, agent_external_id, turn.input, cursor)
        except Exception as error:
            return CaseResult(case, [], False, invoke_error=_annotate_turn_failure(error, turn_index, len(case.turns)))
        cursor = agent_turn.cursor
        if cursor is None and turn_index < len(case.turns) - 1:
            error = AgentEvalError("Agent response has no cursor, so the conversation cannot be continued")
            return CaseResult(case, [], False, invoke_error=_annotate_turn_failure(error, turn_index, len(case.turns)))
        turns.append(TurnRun(turn.input, agent_turn.output, agent_turn.tool_calls))
    run = CaseRun(case.id, turns)
    try:
        scores = score_case(case, run)
    except Exception as error:
        return CaseResult(case, [], False, run=run, score_error=error)
    passed = bool(scores) and all(score.passed for score in scores)
    return CaseResult(case, scores, passed, run=run)


def run_eval(
    cases: Sequence[EvalCase],
    service: EvalChatService,
    agent_external_id: str,
    score_case: ScoreCase,
    on_case_done: Callable[[CaseResult], None] | None = None,
) -> EvalSummary:
    summary = EvalSummary()
    for case in cases:
        result = run_case(case, service, agent_external_id, score_case)
        summary.results.append(result)
        if on_case_done is not None:
            on_case_done(result)
    return summary
