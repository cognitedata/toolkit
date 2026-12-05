"""Runs eval cases against an agent: chats with the agent turn by turn and scores the answers.

The chat loop, the parsing of agent responses and the pass/fail rules match `cognite agents eval`
in @cognite/cli.
"""

from collections.abc import Callable, Sequence
from dataclasses import dataclass, field
from typing import Any, TypeAlias

from cognite_toolkit._cdf_tk.client.resource_classes.agent_chat import (
    AgentChatAgentMessage,
    AgentChatContextInformation,
    AgentChatMessage,
    AgentChatRequest,
    AgentChatResponse,
    AgentChatResult,
    AgentChatTextContent,
    AgentChatToolConfirmation,
    AgentChatToolConfirmationRequest,
    AgentChatUserMessage,
    AgentChatUserSession,
    AgentChatUserSessionRequest,
)

from ._agent_file import AGENT_FILE_GLOB
from ._errors import AgentEvalError
from ._judge import CdfJudge
from ._models import CaseRun, EvalTool, ScoreResult, ToolCall, TurnRun
from ._scorers import ScoringContext
from ._service import EvalService
from ._suite import EvalCase
from ._trace import EvalLogger, NoOpEvalLogger, elapsed_ms, format_duration_log, now_ms

WarnFn: TypeAlias = Callable[[str, str | None], None]
# The most chat requests for one turn: the user message plus the answers to the agent's actions, as in the CLI.
MAX_ROUND_TRIPS = 8

PendingAction: TypeAlias = AgentChatToolConfirmationRequest | AgentChatUserSessionRequest


@dataclass
class AgentTurn:
    """What the agent did in one turn, after its actions were answered."""

    output: str
    tool_calls: list[ToolCall]
    cursor: str | None
    # The chat requests the turn took: the user message plus the answers to the agent's actions.
    round_trips: int = 1


@dataclass
class AgentReply:
    """One chat response. `pending_action` is a tool confirmation or user session the agent waits on."""

    output: str
    tool_calls: list[ToolCall]
    cursor: str | None
    pending_action: PendingAction | None = None


@dataclass
class CaseResult:
    eval_case: EvalCase
    scores: list[ScoreResult]
    passed: bool
    run: CaseRun | None = None
    invoke_error: Exception | None = None
    score_error: Exception | None = None
    # Time spent chatting with the agent (all turns), and scoring. The judge time is None if scoring was not tried.
    chat_duration_ms: int = 0
    judge_duration_ms: int | None = None

    @property
    def duration_ms(self) -> int:
        return self.chat_duration_ms + (self.judge_duration_ms or 0)


@dataclass
class EvalSummary:
    results: list[CaseResult] = field(default_factory=list)
    # Cases not run because --fail-fast stopped the run.
    skipped_cases: int = 0


def case_verdict_passed(result: CaseResult) -> bool:
    """Whether a case met expectations. With `expectPass: false`, the scorers are expected to fail."""
    if result.invoke_error is not None or result.score_error is not None:
        return False
    return result.passed if result.eval_case.expect_pass else not result.passed


def is_unexpected_pass(result: CaseResult) -> bool:
    """Whether a case with `expectPass: false` ran and its scorers passed."""
    return (
        not result.eval_case.expect_pass
        and result.invoke_error is None
        and result.score_error is None
        and result.passed
    )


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
    """Tool calls the agent asked to confirm, unless the same message reports the call in its reasoning."""
    calls: list[ToolCall] = []
    for message in messages:
        reported = {call.name for call in _extract_tool_calls([message])}
        for action in message.actions or []:
            if (
                isinstance(action, AgentChatToolConfirmationRequest)
                and action.tool_confirmation.tool_name not in reported
            ):
                info = action.tool_confirmation
                calls.append(ToolCall(name=info.tool_name, input=info.tool_arguments, synthesized=True))
    return calls


def _merge_tool_calls(existing: list[ToolCall], new: Sequence[ToolCall]) -> None:
    """Add new tool calls. A real call replaces the call recorded from its confirmation.

    The confirmation with the same tool and input is replaced first. If there is none, for example because the
    real call reports default arguments the confirmation left out, the first confirmation of the same tool is.
    """
    for call in new:
        recorded = [no for no, current in enumerate(existing) if current.synthesized and current.name == call.name]
        if call.synthesized or not recorded:
            existing.append(call)
            continue
        same_input = [no for no in recorded if existing[no].input == call.input]
        existing[(same_input or recorded)[0]] = call


def _pick_action(actions: Sequence[object]) -> PendingAction | None:
    """The action to answer next: a tool confirmation before a user session, as in the CLI."""
    for action_type in (AgentChatToolConfirmationRequest, AgentChatUserSessionRequest):
        for action in actions:
            if isinstance(action, action_type):
                return action
    return None


def _turn_failure(error: Exception, turn_index: int, turn_count: int) -> AgentEvalError:
    """The error of a failed turn, prefixed with which turn it was (`turn 2/3: ...`) in a multi-turn case."""
    message = error.message if isinstance(error, AgentEvalError) else str(error)
    hint = error.hint if isinstance(error, AgentEvalError) else None
    prefix = f"turn {turn_index + 1}/{turn_count}: " if turn_count > 1 else ""
    return AgentEvalError(prefix + message, hint=hint)


class EvalRunner:
    """Runs eval cases against the service's agent and scores the answers with the judge."""

    def __init__(
        self,
        service: EvalService,
        judge: CdfJudge,
        warn: WarnFn | None = None,
        fail_on_tool_confirmation: bool = False,
        agent_tools: Sequence[EvalTool] | None = None,
        logger: EvalLogger | None = None,
    ) -> None:
        """
        Args:
            service: The CDF calls of the eval.
            judge: Scores the agent's answers.
            warn: Prints a warning and an optional hint.
            fail_on_tool_confirmation: Fail a case when the agent asks to confirm a tool, instead of approving it.
            agent_tools: The tools of the local agent definition, for tool scorers when the suite declares none.
                None when the agent was given with --external-id or --system-agent, so no agent file is read.
            logger: Gets the traces of the run, for --verbose and --report-dir.
        """
        self._service = service
        self._judge = judge
        self._warn = warn
        self._fail_on_tool_confirmation = fail_on_tool_confirmation
        self._agent_tools = agent_tools
        self._logger = logger or NoOpEvalLogger()

    def run_case(self, case: EvalCase) -> CaseResult:
        """Chat through the case's turns, then score them. Failures are recorded on the result, not raised."""
        log = self._logger.log
        log(f'--- case "{case.id}" ({case.source}) invoke ---')
        chat_start = now_ms()
        try:
            run = self._run_conversation(case)
        except AgentEvalError as error:
            chat_ms = elapsed_ms(chat_start)
            log(format_duration_log(f'chat (case "{case.id}")', chat_ms))
            return CaseResult(case, [], False, invoke_error=error, chat_duration_ms=chat_ms)
        finally:
            self._revoke_sessions(case)
        chat_ms = elapsed_ms(chat_start)
        log(format_duration_log(f'chat (case "{case.id}")', chat_ms))

        log(f'--- case "{case.id}" ({case.source}) score (Phoenix) ---')
        judge_start = now_ms()
        try:
            scores = self._score_case(case, run)
        except Exception as error:
            judge_ms = elapsed_ms(judge_start)
            log(format_duration_log(f'judge (case "{case.id}")', judge_ms))
            return CaseResult(
                case, [], False, run, score_error=error, chat_duration_ms=chat_ms, judge_duration_ms=judge_ms
            )
        judge_ms = elapsed_ms(judge_start)
        log(format_duration_log(f'judge (case "{case.id}")', judge_ms))
        passed = bool(scores) and all(score.passed for score in scores)
        return CaseResult(case, scores, passed, run, chat_duration_ms=chat_ms, judge_duration_ms=judge_ms)

    def _run_conversation(self, case: EvalCase) -> CaseRun:
        """Chat through the turns of a case, each one continuing the conversation at the previous answer's cursor."""
        turns: list[TurnRun] = []
        cursor: str | None = None
        for turn_index, turn in enumerate(case.turns):
            is_last_turn = turn_index == len(case.turns) - 1
            self._logger.log(f'  turn {turn_index + 1}/{len(case.turns)}: "{turn.input}"')
            try:
                agent_turn = self._invoke_turn(case, turn.input, cursor)
                if agent_turn.cursor is None and not is_last_turn:
                    raise AgentEvalError("Agent response has no cursor, so the conversation cannot be continued")
            except Exception as error:
                raise _turn_failure(error, turn_index, len(case.turns)) from error
            cursor = agent_turn.cursor
            turns.append(TurnRun(turn.input, agent_turn.output, agent_turn.tool_calls, agent_turn.round_trips))
        return CaseRun(case.id, turns)

    def _invoke_turn(self, case: EvalCase, text: str, cursor: str | None) -> AgentTurn:
        """Send the user's message, then answer the agent's tool confirmations and user sessions until it is done."""
        log = self._logger.log
        log(
            f"agentExternalId={self._service.agent_external_id} | "
            f"auto-allow tools={str(not self._fail_on_tool_confirmation).lower()}"
        )
        messages: list[AgentChatMessage] = [AgentChatUserMessage(content=AgentChatTextContent(text=text))]
        tool_calls: list[ToolCall] = []
        output = ""
        # The cursor of this turn's last action. The cursor passed in belongs to the previous turn.
        action_cursor: str | None = None
        for round_trip in range(1, MAX_ROUND_TRIPS + 1):
            label = f"turn {round_trip}/{MAX_ROUND_TRIPS}"
            log(f"{label}: sending chat request…")
            # The agent does not keep the context between requests, so it is sent with the answers to actions too.
            context = case.context_information
            self._logger.log_json(f"{label} request body", self._request_body(messages, cursor, context))
            response = self._service.post_agent_chat(messages, cursor=cursor, context_information=context)
            self._logger.log_json(f"{label} response", response.dump())
            reply = self._as_reply(response)
            _merge_tool_calls(tool_calls, reply.tool_calls)
            log(
                f"{label}: extracted output length={len(reply.output)}, "
                f"tools=[{', '.join(call.name for call in reply.tool_calls)}]"
            )
            # An action message can have no text, so keep the last text the agent gave in this turn.
            output = reply.output or output
            action = reply.pending_action
            if action is None:
                log(f"{label}: conversation complete")
                # If the final answer leaves out the cursor, continue from the last action of this turn.
                return AgentTurn(output, tool_calls, reply.cursor or action_cursor, round_trip)
            if reply.cursor is None:
                raise AgentEvalError(
                    f"Agent requested a {action.type} action without a cursor, so it cannot be answered"
                )
            cursor = action_cursor = reply.cursor
            messages = [self._answer(case, action, label)]
        raise AgentEvalError(
            f"Agent chat exceeded {MAX_ROUND_TRIPS} round trips (action loop?)",
            hint="The agent may be stuck in a tool-confirmation or user-session loop. Inspect the agent configuration.",
        )

    def _request_body(
        self,
        messages: Sequence[AgentChatMessage],
        cursor: str | None,
        context_information: AgentChatContextInformation | None,
    ) -> dict[str, Any]:
        """The chat request as it is logged, with the session nonces redacted."""
        request = AgentChatRequest(agent_external_id=self._service.agent_external_id, messages=list(messages))
        if cursor is not None:
            request.cursor = cursor
        if context_information is not None:
            request.context_information = context_information
        body = request.dump()
        body["messages"] = [
            {**message, "nonce": "<redacted>"} if message.get("type") == "userSession" else message
            for message in body["messages"]
        ]
        return body

    def _answer(self, case: EvalCase, action: PendingAction, label: str) -> AgentChatMessage:
        log = self._logger.log
        if isinstance(action, AgentChatUserSessionRequest):
            log(f"{label}: userSession requested — actionId={action.action_id}, creating nonce…")
            nonce = self._service.create_session_nonce()
            log(f"{label}: created nonce, continuing with cursor…")
            return AgentChatUserSession(action_id=action.action_id, nonce=nonce)
        tool_name = action.tool_confirmation.tool_name
        log(f"{label}: tool confirmation requested — tool={tool_name} actionId={action.action_id}")
        if self._fail_on_tool_confirmation:
            raise AgentEvalError(
                f"Agent requested tool confirmation ({action.tool_confirmation.tool_name}), "
                "and tool confirmations are set to fail the case",
                hint="Approve tool confirmations (the default), or adjust the agent to avoid confirmation prompts.",
            )
        if self._warn is not None:
            self._warn(f'Approved tool call {tool_name} on case "{case.id}".', None)
        log(f"{label}: auto-ALLOW, continuing with cursor…")
        return AgentChatToolConfirmation(action_id=action.action_id, status="ALLOW")

    def _revoke_sessions(self, case: EvalCase) -> None:
        try:
            self._service.revoke_sessions()
        except AgentEvalError as error:
            if self._warn is not None:
                self._warn(f'Warning: Could not revoke the sessions of case "{case.id}": {error.message}', error.hint)

    def _score_case(self, case: EvalCase, run: CaseRun) -> list[ScoreResult]:
        results: list[ScoreResult] = []
        for turn_index, (turn, turn_run) in enumerate(zip(case.turns, run.turns, strict=True)):
            tools = case.tools or self._agent_tools
            context = ScoringContext(case.id, turn_index, turn_run, run.turns[:turn_index], tools)
            for scorer in turn.scorers or []:
                result = self._judge.evaluate(scorer, context)
                if result is not None:
                    results.append(result)
                    continue
                message = f'Warning: Skipping {scorer.type} scorer on case "{case.id}": no tools available.'
                self._logger.log(message)
                if self._warn is not None:
                    self._warn(message, self._no_tools_hint())
        return results

    def _no_tools_hint(self) -> str:
        if self._agent_tools is None:
            return (
                f"Add a tools field to the scorer, case, or eval.yaml root ({AGENT_FILE_GLOB} is not used with "
                "--external-id/--system-agent)."
            )
        return f"Add a tools field to the scorer, case, or eval.yaml root, or declare tools in {AGENT_FILE_GLOB}."

    @staticmethod
    def _as_reply(response: AgentChatResponse) -> AgentReply:
        result = response.response
        if not isinstance(result, AgentChatResult) or not result.messages:
            raise AgentEvalError("Unexpected agent chat response shape: no result messages")
        last = result.messages[-1]
        actions = [action for message in result.messages for action in message.actions or []]
        tool_calls = [*_extract_tool_calls(result.messages), *_confirmation_tool_calls(result.messages)]
        return AgentReply(message_text(last), tool_calls, result.cursor, _pick_action(actions))
