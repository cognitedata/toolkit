"""Runs eval cases against an agent: chats with the agent turn by turn and scores the answers.

The chat loop, the parsing of agent responses and the pass/fail rules match `cognite agents eval`
in @cognite/cli.
"""

import json
from collections.abc import Callable, Sequence
from dataclasses import dataclass, field

from pydantic import JsonValue

from cognite_toolkit._cdf_tk.client.resource_classes.agent_chat import (
    AgentChatAgentMessage,
    AgentChatMessage,
    AgentChatResponse,
    AgentChatResult,
    AgentChatTextContent,
    AgentChatToolConfirmation,
    AgentChatToolConfirmationRequest,
    AgentChatUserMessage,
    AgentChatUserSession,
    AgentChatUserSessionRequest,
)

from ._errors import AgentEvalError
from ._judge import CdfJudge
from ._models import CaseRun, ScoreResult, ToolCall, TurnRun
from ._scorers import ScoringContext
from ._service import EvalService
from ._suite import EvalCase

WarnFn = Callable[[str, str | None], None]
# The most chat requests for one turn: the user message plus the answers to the agent's actions.
MAX_ROUND_TRIPS = 8

PendingAction = AgentChatToolConfirmationRequest | AgentChatUserSessionRequest


@dataclass
class AgentTurn:
    output: str
    tool_calls: list[ToolCall]
    cursor: str | None
    # A tool confirmation or user session the agent waits for before it continues.
    pending_action: PendingAction | None = None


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


def _confirmation_tool_calls(messages: Sequence[AgentChatAgentMessage]) -> list[ToolCall]:
    """Tool calls the agent asked to confirm, for messages that do not report the call in their reasoning."""
    calls: list[ToolCall] = []
    for message in messages:
        if _extract_tool_calls([message]):
            continue
        for action in message.actions or []:
            if isinstance(action, AgentChatToolConfirmationRequest):
                info = action.tool_confirmation
                calls.append(ToolCall(name=info.tool_name, input=info.tool_arguments, synthesized=True))
    return calls


def _stable_json(value: dict[str, JsonValue]) -> str:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False)


def merge_tool_calls(existing: list[ToolCall], new: Sequence[ToolCall]) -> None:
    """Add new tool calls. A real call replaces the call recorded from its confirmation (same tool and input)."""
    for call in new:
        index = None
        if not call.synthesized:
            index = next(
                (
                    no
                    for no, current in enumerate(existing)
                    if current.synthesized
                    and current.name == call.name
                    and _stable_json(current.input) == _stable_json(call.input)
                ),
                None,
            )
        if index is None:
            existing.append(call)
        else:
            existing[index] = call


def _turn_failure(error: Exception, turn_index: int, turn_count: int) -> AgentEvalError:
    """The error of a failed turn, prefixed with which turn it was (`turn 2/3: ...`) in a multi-turn case."""
    message = error.message if isinstance(error, AgentEvalError) else str(error)
    hint = error.hint if isinstance(error, AgentEvalError) else None
    prefix = f"turn {turn_index + 1}/{turn_count}: " if turn_count > 1 else ""
    return AgentEvalError(prefix + message, hint=hint)


class EvalRunner:
    """Runs eval cases against the service's agent and scores the answers with the judge."""

    def __init__(
        self, service: EvalService, judge: CdfJudge, warn: WarnFn | None = None, allow_tool_confirmation: bool = True
    ) -> None:
        self._service = service
        self._judge = judge
        self._warn = warn
        self._allow_tool_confirmation = allow_tool_confirmation

    def run_case(self, case: EvalCase) -> CaseResult:
        """Chat through the case's turns, then score them. Failures are recorded on the result, not raised."""
        try:
            run = self._run_conversation(case)
        except AgentEvalError as error:
            return CaseResult(case, [], False, invoke_error=error)
        try:
            scores = self._score_case(case, run)
        except Exception as error:
            return CaseResult(case, [], False, run=run, score_error=error)
        passed = bool(scores) and all(score.passed for score in scores)
        return CaseResult(case, scores, passed, run=run)

    def _run_conversation(self, case: EvalCase) -> CaseRun:
        """Chat through the turns of a case, each one continuing the conversation at the previous answer's cursor."""
        turns: list[TurnRun] = []
        cursor: str | None = None
        for turn_index, turn in enumerate(case.turns):
            is_last_turn = turn_index == len(case.turns) - 1
            try:
                agent_turn = self._invoke_turn(turn.input, cursor)
                if agent_turn.cursor is None and not is_last_turn:
                    raise AgentEvalError("Agent response has no cursor, so the conversation cannot be continued")
            except Exception as error:
                raise _turn_failure(error, turn_index, len(case.turns)) from error
            cursor = agent_turn.cursor
            turns.append(TurnRun(turn.input, agent_turn.output, agent_turn.tool_calls))
        return CaseRun(case.id, turns)

    def _invoke_turn(self, input: str, cursor: str | None) -> AgentTurn:
        """Send the user's message, then answer the agent's tool confirmations and user sessions until it is done."""
        messages: list[AgentChatMessage] = [AgentChatUserMessage(content=AgentChatTextContent(text=input))]
        tool_calls: list[ToolCall] = []
        output = ""
        for _ in range(MAX_ROUND_TRIPS):
            agent_turn = self._as_agent_turn(self._service.post_agent_chat(messages, cursor=cursor))
            merge_tool_calls(tool_calls, agent_turn.tool_calls)
            output = agent_turn.output or output
            action = agent_turn.pending_action
            if action is None:
                # The cursor identifies the conversation, so keep the one we have if the response leaves it out.
                return AgentTurn(output, tool_calls, agent_turn.cursor or cursor)
            if agent_turn.cursor is None:
                raise AgentEvalError(
                    f"Agent requested a {action.type} action without a cursor, so it cannot be answered",
                    hint="This may be an API bug. Retry, or report it to CDF support.",
                )
            cursor = agent_turn.cursor
            messages = [self._answer(action)]
        raise AgentEvalError(
            f"Agent chat exceeded {MAX_ROUND_TRIPS} round trips (action loop?)",
            hint="The agent may be stuck in a tool-confirmation or user-session loop. Inspect the agent configuration.",
        )

    def _answer(self, action: PendingAction) -> AgentChatMessage:
        if isinstance(action, AgentChatUserSessionRequest):
            return AgentChatUserSession(action_id=action.action_id, nonce=self._service.create_session_nonce())
        if not self._allow_tool_confirmation:
            raise AgentEvalError(
                f"Agent requested tool confirmation ({action.tool_confirmation.tool_name}) "
                "but --fail-on-tool-confirmation is set",
                hint="Re-run without --fail-on-tool-confirmation, or adjust the agent to avoid confirmation prompts.",
            )
        return AgentChatToolConfirmation(action_id=action.action_id, status="ALLOW")

    def _score_case(self, case: EvalCase, run: CaseRun) -> list[ScoreResult]:
        results: list[ScoreResult] = []
        for turn_index, (turn, turn_run) in enumerate(zip(case.turns, run.turns, strict=True)):
            context = ScoringContext(case.id, turn_index, turn_run, run.turns[:turn_index], case.tools)
            for scorer in turn.scorers or []:
                result = self._judge.evaluate(scorer, context)
                if result is not None:
                    results.append(result)
                elif self._warn is not None:
                    self._warn(
                        f'Warning: Skipping {scorer.type} scorer on case "{case.id}": no tools available.',
                        "Add a tools field to the scorer, case, or eval.yaml root.",
                    )
        return results

    @staticmethod
    def _as_agent_turn(response: AgentChatResponse) -> AgentTurn:
        result = response.response
        if not isinstance(result, AgentChatResult) or not result.messages:
            raise AgentEvalError("Unexpected agent chat response shape: no result messages")
        last = result.messages[-1]
        actions = last.actions or []
        # A tool confirmation is answered before a user session, as in the CLI.
        pending = next((a for a in actions if isinstance(a, AgentChatToolConfirmationRequest)), None) or next(
            (a for a in actions if isinstance(a, AgentChatUserSessionRequest)), None
        )
        if pending is None and actions:
            raise AgentEvalError(
                f"Agent requested a {actions[0].type} action, which agent-eval does not support",
                hint="agent-eval answers tool confirmations and user sessions, but cannot run client tools.",
            )
        tool_calls = [*_extract_tool_calls(result.messages), *_confirmation_tool_calls(result.messages)]
        return AgentTurn(message_text(last), tool_calls, result.cursor, pending)
