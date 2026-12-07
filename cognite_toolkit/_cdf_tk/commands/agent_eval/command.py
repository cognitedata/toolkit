"""`cdf dev run agent-eval`: run an eval suite against an Atlas AI agent, the same way as `cognite agents eval`."""

from collections.abc import Callable, Sequence
from dataclasses import dataclass, replace
from pathlib import Path

import questionary
from rich.markup import escape
from rich.progress import BarColumn, MofNCompleteColumn, Progress, SpinnerColumn, TextColumn

from cognite_toolkit._cdf_tk.client import ToolkitClient
from cognite_toolkit._cdf_tk.client.http_client import ToolkitAPIError
from cognite_toolkit._cdf_tk.client.identifiers import ExternalId
from cognite_toolkit._cdf_tk.client.resource_classes.agent import AgentResponse
from cognite_toolkit._cdf_tk.client.resource_classes.agent_chat import AgentChatContextInformation
from cognite_toolkit._cdf_tk.commands._base import ToolkitCommand

from ._errors import AgentEvalError
from ._judge import CdfJudge, configured_judge_model, resolve_judge_model_id
from ._models import TOOL_TEXT_LIMIT, EvalTool, ToolCall, truncate
from ._report import write_report
from ._runner import (
    CaseResult,
    EvalRunner,
    EvalSummary,
    WarnFn,
    case_verdict_passed,
    count_verdict_passes,
    is_unexpected_pass,
)
from ._service import EvalService, wrap_api_error
from ._suite import EvalCase, check_tool_scorers_have_tools, filter_eval_cases, load_eval_cases

# Cognite's system agents. Only these accept extra subagents in the session context.
SYSTEM_AGENT_PREFIX = "cdf_"
PUBLISHED_LABEL = "published"


def format_session_context(context: AgentChatContextInformation | None) -> str:
    if context is None:
        return "(none)"
    parts: list[str] = []
    model_count, space_count = len(context.data_models or []), len(context.instance_spaces or [])
    if model_count or space_count:
        parts.append(f"{model_count} data model(s), {space_count} space(s)")
    if context.app_context:
        parts.append("app context")
    if context.skills:
        parts.append(f"{len(context.skills)} skill(s)")
    if context.subagents:
        parts.append(f"{len(context.subagents)} subagent(s)")
    return ", ".join(parts) if parts else "(none)"


def summarize_session_context(cases: Sequence[EvalCase]) -> str | None:
    """The session context of the cases, if all have the same, or how many cases have one."""
    with_context = [case for case in cases if case.context_information is not None]
    if not with_context:
        return None
    first = with_context[0].context_information
    if len(with_context) == len(cases) and all(case.context_information == first for case in with_context):
        return format_session_context(first)
    return f"varies by case ({len(with_context)}/{len(cases)})"


def _indent(text: str, level: int = 1) -> str:
    return "  " * level + text


@dataclass
class AgentEvalResult:
    summary: EvalSummary
    has_failures: bool
    # report.json, if --report-dir was given and it was written.
    report_path: Path | None = None


class AgentEvalCommand(ToolkitCommand):
    """Runs eval suites (`eval/eval.yaml`) against Atlas AI agents."""

    def eval(
        self,
        client: ToolkitClient,
        external_id: str | None,
        directory: Path | None = None,
        case_filter: Sequence[str] | None = None,
        tag_filter: Sequence[str] | None = None,
        judge_model: str | None = None,
        fail_fast: bool = False,
        fail_on_tool_confirmation: bool = False,
        verbose: bool = False,
        report_dir: Path | None = None,
    ) -> AgentEvalResult:
        """Run the eval cases of an agent project directory against a deployed agent.

        The judge model defaults to the deployed agent's model, and the agent's tools are used by the tool scorers
        when the suite declares none. Without an external ID the command is interactive: the user selects the agent,
        and, unless they are given with flags or EVAL_JUDGE_MODEL, the cases to run and the judge model.

        Args:
            client: Toolkit client used to call CDF.
            external_id: External ID of the deployed agent to evaluate. If None, the user selects one.
            directory: Directory with `eval/eval.yaml`. Defaults to the current working directory.
            case_filter: Only run the cases with these ids.
            tag_filter: Only run the cases with at least one of these tags.
            judge_model: Language model for the judge. Defaults to EVAL_JUDGE_MODEL, then the agent's model.
            fail_fast: Stop after the first case that does not meet expectations.
            fail_on_tool_confirmation: Fail a case when the agent asks to confirm a tool, instead of approving it.
            verbose: Also print the agent's answers and the results of its tool calls.
            report_dir: Write report.json to this directory.

        Returns:
            The eval summary. `has_failures` is True if any case did not meet expectations.
        """
        out = client.console

        def warn(message: str, hint: str | None = None) -> None:
            out.print(f"[yellow]{escape(message)}[/]")
            if hint:
                out.print(_indent(f"[yellow]💡 {escape(hint)}[/]"))

        if external_id is not None and not external_id.strip():
            raise AgentEvalError("--external-id cannot be empty.", hint="Provide a valid agent external ID.")
        directory = (directory or Path.cwd()).resolve()
        interactive = external_id is None
        all_cases = load_eval_cases(directory)
        cases = filter_eval_cases(all_cases, case_filter, tag_filter)
        sources = list(dict.fromkeys(case.source for case in all_cases))
        multi_source = len(sources) > 1
        agent = (
            self._retrieve_agent(client, external_id.strip()) if external_id is not None else self._select_agent(client)
        )
        if interactive and not case_filter and not tag_filter and len(cases) > 1:
            cases = self._select_cases(cases)
        agent_external_id = agent.external_id
        self._check_runtime_subagents_allowed(agent_external_id, cases)
        cases = self._drop_unpublished_subagents(client, cases, warn)
        agent_tools = [EvalTool(name=tool.name, description=tool.description) for tool in agent.tools or []]
        check_tool_scorers_have_tools(cases, agent_tools)

        service = EvalService(client, agent_external_id)
        judge_model_id = resolve_judge_model_id(judge_model, agent.model)
        if interactive and configured_judge_model(judge_model) is None:
            judge_model_id = self._select_judge_model(client, judge_model_id)
        runner = EvalRunner(
            service,
            CdfJudge(judge_model_id, service),
            warn=warn,
            fail_on_tool_confirmation=fail_on_tool_confirmation,
            agent_tools=agent_tools,
        )

        if multi_source:
            out.print(f"Matched {len(cases)} of {len(all_cases)} case(s) across {len(sources)} file(s)")
        if (session_context := summarize_session_context(cases)) is not None:
            out.print(f"Session context: {escape(session_context)}")
        out.print(f"Judge model: [cyan]{escape(judge_model_id)}[/]")

        columns = (SpinnerColumn(), TextColumn("{task.description}"), BarColumn(), MofNCompleteColumn())
        summary = EvalSummary()
        with Progress(*columns, console=out, transient=True) as progress:
            task = progress.add_task(f"Running eval cases against {escape(agent_external_id)}", total=len(cases))
            for case in cases:
                result = runner.run_case(case)
                summary.results.append(result)
                self._print_case_result(result, progress.console.print, multi_source, verbose)
                if is_unexpected_pass(result):
                    warn(f'Warning: case "{case.id}" expected scorers to fail but they passed.')
                progress.advance(task)
                if fail_fast and not case_verdict_passed(result):
                    break
        summary.skipped_cases = len(cases) - len(summary.results)

        has_failures = any(not case_verdict_passed(result) for result in summary.results)
        met = f"{count_verdict_passes(summary.results)}/{len(summary.results)} cases met expectations"
        out.print(f"\n[bold {'red' if has_failures else 'green'}]{met}[/]")
        if summary.skipped_cases:
            out.print(f"[yellow]Stopped early (--fail-fast): {summary.skipped_cases} case(s) not run.[/]")
        report_path: Path | None = None
        if report_dir is not None:
            meta = {"agentExternalId": agent_external_id, "judgeModelId": judge_model_id, "route": "public"}
            try:
                report_path = write_report(report_dir.resolve(), summary, meta)
            except OSError as error:
                warn(f"Warning: failed to write eval report: {error}")
            else:
                out.print(f"Wrote eval report: {escape(str(report_path))}")
        return AgentEvalResult(summary=summary, has_failures=has_failures, report_path=report_path)

    @staticmethod
    def _check_runtime_subagents_allowed(agent_external_id: str, cases: Sequence[EvalCase]) -> None:
        if agent_external_id.startswith(SYSTEM_AGENT_PREFIX):
            return
        with_subagents = [case.id for case in cases if case.context_information and case.context_information.subagents]
        if with_subagents:
            raise AgentEvalError(
                "Runtime subagents are only supported when evaluating a Cognite builtin agent (external ID "
                f"starting with `{SYSTEM_AGENT_PREFIX}`).",
                hint="Remove runtime subagents (additionalSubagents or includeExtension) from: "
                f"{', '.join(with_subagents)}. Or evaluate a Cognite builtin agent with --external-id "
                f"{SYSTEM_AGENT_PREFIX}<name>.",
            )

    @staticmethod
    def _drop_unpublished_subagents(client: ToolkitClient, cases: list[EvalCase], warn: WarnFn) -> list[EvalCase]:
        """Drop the subagents of a published extension that do not exist or are not published.

        Atlas runs only the published subagents of a published extension, so the eval does the same.
        """
        wanted = list(dict.fromkeys(name for case in cases for name in case.published_subagents or []))
        if not wanted:
            return cases
        try:
            found = client.agents.retrieve([ExternalId(external_id=name) for name in wanted], ignore_unknown_ids=True)
        except ToolkitAPIError as error:
            raise wrap_api_error(error, "Looking up the subagents of the published extension") from error
        labels = {agent.external_id: agent.labels or [] for agent in found}
        missing = [name for name in wanted if name not in labels]
        unpublished = [name for name in wanted if name in labels and PUBLISHED_LABEL not in labels[name]]
        for name in unpublished:
            warn(f'Warning: subagent "{name}" in the published includeExtension is not published; ignoring it.', None)
        for name in missing:
            warn(f'Warning: subagent "{name}" in the published includeExtension does not exist; ignoring it.', None)
        ignored = {*missing, *unpublished}
        if not ignored:
            return cases
        output: list[EvalCase] = []
        for case in cases:
            context = case.context_information
            if not case.published_subagents or context is None or not context.subagents:
                output.append(case)
                continue
            kept = [name for name in context.subagents if name not in ignored]
            values = context.model_dump(exclude_unset=True, exclude={"subagents"})
            new_context = AgentChatContextInformation(**values, **({"subagents": kept} if kept else {}))
            output.append(replace(case, context_information=new_context))
        return output

    @staticmethod
    def _retrieve_agent(client: ToolkitClient, external_id: str) -> AgentResponse:
        try:
            agents = client.agents.retrieve([ExternalId(external_id=external_id)], ignore_unknown_ids=True)
        except ToolkitAPIError as error:
            raise wrap_api_error(error, f'Retrieving agent "{external_id}"') from error
        if not agents:
            raise AgentEvalError(
                f'Agent "{external_id}" not found in project {client.config.project}.',
                hint="Deploy the agent with cdf deploy, or omit --external-id to select one of the deployed agents.",
            )
        return agents[0]

    @staticmethod
    def _select_agent(client: ToolkitClient) -> AgentResponse:
        agents = sorted(client.agents.list(limit=None), key=lambda agent: agent.name.casefold())
        if not agents:
            raise AgentEvalError(
                f"No agents found in project {client.config.project}.", hint="Deploy an agent before running evals."
            )
        choices = [questionary.Choice(title=f"{agent.name} ({agent.external_id})", value=agent) for agent in agents]
        return questionary.select("Select the agent to evaluate", choices=choices).unsafe_ask()

    @staticmethod
    def _select_cases(cases: Sequence[EvalCase]) -> list[EvalCase]:
        choices = [
            questionary.Choice(
                title=f"{case.id} ({', '.join(case.tags)})" if case.tags else case.id, value=case, checked=True
            )
            for case in cases
        ]
        return questionary.checkbox(
            "Select the cases to run",
            choices=choices,
            validate=lambda selected: bool(selected) or "Select at least one case.",
        ).unsafe_ask()

    @staticmethod
    def _select_judge_model(client: ToolkitClient, default: str) -> str:
        """The judge model, selected from the language models of the project. `default` if they cannot be listed."""
        try:
            availability = client.agents.service_availability()
        except ToolkitAPIError:
            return default
        models = sorted(model.name for model in availability.language_models)
        if not models:
            return default
        if default not in models:
            models.insert(0, default)
        return questionary.select("Select the judge model", choices=models, default=default).unsafe_ask()

    @classmethod
    def _print_case_result(
        cls, result: CaseResult, write: Callable[[str], None], multi_source: bool, verbose: bool
    ) -> None:
        case = result.eval_case
        mark = "[green]✓[/]" if case_verdict_passed(result) else "[red]✗[/]"
        name = f"{case.id} ({case.source})" if multi_source else case.id
        expected_fail = " [dim](expected fail)[/]" if not case.expect_pass else ""
        write(f"{mark} {escape(name)}{expected_fail}")
        for label, error in (("invoke", result.invoke_error), ("score", result.score_error)):
            if error is None:
                continue
            write(_indent(f"[red]{label}: fail[/]"))
            write(_indent(escape(error.message if isinstance(error, AgentEvalError) else str(error)), 2))
            if isinstance(error, AgentEvalError) and error.hint:
                write(_indent(f"[yellow]💡 {escape(error.hint)}[/]", 2))
            if label == "invoke":
                return
        # Every turn that ran is shown, so the tool calls are visible for turns without scorers and when scoring failed.
        turns = result.run.turns if result.run is not None else []
        indices = sorted({*range(len(turns)), *(score.turn_index for score in result.scores)})
        multi_turn = len(indices) > 1
        level = 2 if multi_turn else 1
        for index in indices:
            if multi_turn:
                write(_indent(f"[dim]turn {index + 1}[/]"))
            if index < len(turns):
                if verbose:
                    answer = truncate(turns[index].output, TOOL_TEXT_LIMIT)
                    write(_indent(f"[dim]answer: {escape(answer)}[/]", level))
                cls._print_tool_calls(turns[index].tool_calls, write, level, verbose)
            for score in (score for score in result.scores if score.turn_index == index):
                verdict = "[green]pass[/]" if score.passed else "[red]fail[/]"
                write(_indent(f"{escape(score.scorer_type)}: {verdict}", level))
                if score.explanation:
                    write(_indent(f"[dim]{escape(score.explanation)}[/]", level + 1))

    @staticmethod
    def _print_tool_calls(calls: Sequence[ToolCall], write: Callable[[str], None], level: int, verbose: bool) -> None:
        """The tool calls the agent made in a turn. The results are shown with --verbose, as they can be long."""
        if not calls:
            return
        write(_indent("[dim]toolsCalled:[/]", level))
        for call in calls:
            text = escape(call.format_invocation(TOOL_TEXT_LIMIT))
            if verbose and (result := call.format_result()) is not None:
                text += f" [dim]→ {escape(result)}[/]"
            write(_indent(text, level + 1))
