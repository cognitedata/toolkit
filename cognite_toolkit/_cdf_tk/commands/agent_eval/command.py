"""`cdf dev run agent-eval`: run an eval suite against an Atlas AI agent, the same way as `cognite agents eval`."""

import os
from collections.abc import Callable, Sequence
from dataclasses import dataclass, replace
from pathlib import Path

import questionary
from rich.console import Console
from rich.markup import escape
from rich.progress import BarColumn, MofNCompleteColumn, Progress, SpinnerColumn, TextColumn

from cognite_toolkit._cdf_tk.client import ToolkitClient
from cognite_toolkit._cdf_tk.client.http_client import ToolkitAPIError
from cognite_toolkit._cdf_tk.client.identifiers import ExternalId
from cognite_toolkit._cdf_tk.client.resource_classes.agent_chat import AgentChatContextInformation
from cognite_toolkit._cdf_tk.commands._base import ToolkitCommand

from ._agent_file import (
    AGENT_FILE_GLOB,
    LocalAgent,
    detect_agent_drift,
    format_agent_drift_warning,
    read_local_agent,
    resolve_agent_file,
)
from ._errors import AgentEvalError
from ._judge import JUDGE_MODEL_ENV, CdfJudge, resolve_judge_model_id
from ._models import TOOL_TEXT_LIMIT, ToolCall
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
from ._trace import TraceCapture, create_logger

# The Atlas AI system agent, evaluated with --system-agent.
SYSTEM_AGENT_EXTERNAL_ID = "cdf_atlas_ai"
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
    # report.json and report.md, if --report-dir was given and they were written.
    report_paths: tuple[Path, Path] | None = None


class AgentEvalCommand(ToolkitCommand):
    """Runs eval suites (`eval/eval.yaml`) against Atlas AI agents."""

    def eval(
        self,
        client: ToolkitClient,
        external_id: str | None = None,
        directory: Path | None = None,
        case_filter: Sequence[str] | None = None,
        tag_filter: Sequence[str] | None = None,
        judge_model: str | None = None,
        system_agent: bool = False,
        upsert: bool = False,
        fail_fast: bool = False,
        fail_on_tool_confirmation: bool = False,
        verbose: bool = False,
        report_dir: Path | None = None,
        trace_console: Console | None = None,
    ) -> AgentEvalResult:
        """Run the eval cases of an agent project directory.

        The agent is the one given with `--external-id` or `--system-agent`, else the one in the directory's
        `<name>.agent.yaml`. If there is neither, the user selects one of the agents in the project.

        Args:
            client: Toolkit client used to call CDF.
            external_id: External ID of the deployed agent to evaluate.
            directory: Directory with `eval/eval.yaml`, and optionally `<name>.agent.yaml`. Defaults to the current
                working directory.
            case_filter: Only run the cases with these ids.
            tag_filter: Only run the cases with at least one of these tags.
            judge_model: Language model for the judge. Defaults to EVAL_JUDGE_MODEL, then the agent's model.
            system_agent: Evaluate the Atlas AI system agent.
            upsert: Push the local agent definition to CDF before running the cases.
            fail_fast: Stop after the first case that does not meet expectations.
            fail_on_tool_confirmation: Fail a case when the agent asks to confirm a tool, instead of approving it.
            verbose: Print the request and response traces, and the tool call results.
            report_dir: Write report.json and report.md, with the full traces, to this directory.
            trace_console: Console for the --verbose traces. Defaults to stderr.

        Returns:
            The eval summary. `has_failures` is True if any case did not meet expectations.
        """
        out = client.console

        def warn(message: str, hint: str | None = None) -> None:
            out.print(f"[yellow]{escape(message)}[/]")
            if hint:
                out.print(_indent(f"[yellow]💡 {escape(hint)}[/]"))

        directory = (directory or Path.cwd()).resolve()
        if external_id is not None and system_agent:
            raise AgentEvalError("--external-id and --system-agent cannot be used together.")
        if upsert and (external_id is not None or system_agent):
            raise AgentEvalError("--upsert cannot be used with --external-id or --system-agent.")
        agent_external_id, local_agent = self._resolve_agent_identity(directory, external_id, system_agent)
        if upsert and local_agent is None:
            raise AgentEvalError(
                f"--upsert requires a local {AGENT_FILE_GLOB} to push.",
                hint=f"Remove --upsert, or add an agent definition ({AGENT_FILE_GLOB}) to this directory.",
            )

        agent_tools = local_agent.eval_tools() if local_agent is not None else None
        all_cases = load_eval_cases(directory)
        cases = filter_eval_cases(all_cases, case_filter, tag_filter)
        sources = list(dict.fromkeys(case.source for case in all_cases))
        multi_source = len(sources) > 1
        check_tool_scorers_have_tools(cases, agent_tools)
        agent_external_id = agent_external_id or self._select_agent(client)
        self._check_runtime_subagents_allowed(agent_external_id, cases)
        cases = self._drop_unpublished_subagents(client, cases, warn)
        if local_agent is not None:
            self._ensure_agent_config(client, local_agent, upsert, verbose, warn)

        service = EvalService(client, agent_external_id)
        agent_model = local_agent.request.model if local_agent else None
        judge_model_id = resolve_judge_model_id(judge_model, agent_model)
        capture = TraceCapture() if report_dir is not None else None
        trace_console = (trace_console or Console(stderr=True)) if verbose else None
        logger = create_logger(trace_console, capture)
        runner = EvalRunner(
            service,
            CdfJudge(judge_model_id, service, logger),
            warn=warn,
            fail_on_tool_confirmation=fail_on_tool_confirmation,
            agent_tools=agent_tools,
            logger=logger,
        )

        if multi_source:
            out.print(f"Matched {len(cases)} of {len(all_cases)} case(s) across {len(sources)} file(s)")
        if (session_context := summarize_session_context(cases)) is not None:
            out.print(f"Session context: {escape(session_context)}")
        out.print(f"Judge model: [cyan]{escape(judge_model_id)}[/]")
        logger.log(f"Agent: {agent_external_id}")
        for case in cases:
            logger.log(f"  {case.id}: {format_session_context(case.context_information)}")
        for source in sources:
            logger.log(f"  {source} ({sum(1 for case in all_cases if case.source == source)} case(s))")
        logger.log(f"Loaded {len(cases)} case(s): {', '.join(case.id for case in cases)}")
        logger.log(f"judge model: {judge_model_id} (source: {self._judge_model_source(judge_model, agent_model)})")
        logger.log(f"agent chat URL: {service.agent_chat_url}")
        logger.log(f"chat completions URL: {service.chat_completions_url}")

        columns = (SpinnerColumn(), TextColumn("{task.description}"), BarColumn(), MofNCompleteColumn())
        summary = EvalSummary()
        # The --verbose traces go to another console, which would break the live progress display.
        with Progress(*columns, console=out, transient=True, disable=verbose) as progress:
            task = progress.add_task(f"Running eval cases against {escape(agent_external_id)}", total=len(cases))
            for case in cases:
                result = runner.run_case(case)
                summary.results.append(result)
                self._print_case_result(result, progress.console.print, multi_source, verbose)
                if is_unexpected_pass(result):
                    warn(f'Warning: case "{case.id}" expected scorers to fail but they passed.')
                progress.advance(task)
                if fail_fast and not case_verdict_passed(result):
                    logger.log(f'--- fail-fast: stopping after failed case "{case.id}" ({case.source}) ---')
                    break
        summary.skipped_cases = len(cases) - len(summary.results)

        has_failures = any(not case_verdict_passed(result) for result in summary.results)
        met = f"{count_verdict_passes(summary.results)}/{len(summary.results)} cases met expectations"
        out.print(f"\n[bold {'red' if has_failures else 'green'}]{met}[/]")
        if summary.skipped_cases:
            out.print(f"[yellow]Stopped early (--fail-fast): {summary.skipped_cases} case(s) not run.[/]")

        report_paths: tuple[Path, Path] | None = None
        if report_dir is not None and capture is not None:
            meta = {"agentExternalId": agent_external_id, "judgeModelId": judge_model_id, "route": "public"}
            try:
                report_paths = write_report(report_dir.resolve(), summary, capture.events, meta)
            except OSError as error:
                warn(f"Warning: failed to write eval report: {error}")
            else:
                for path in report_paths:
                    out.print(f"Wrote eval report: {escape(str(path))}")
        return AgentEvalResult(summary=summary, has_failures=has_failures, report_paths=report_paths)

    @staticmethod
    def _judge_model_source(judge_model: str | None, agent_model: str | None) -> str:
        # Same order and blank-value handling as resolve_judge_model_id.
        candidates = (
            ("--judge-model flag", judge_model),
            (f"{JUDGE_MODEL_ENV} env", os.environ.get(JUDGE_MODEL_ENV)),
            (f"{AGENT_FILE_GLOB} model fallback", agent_model),
        )
        return next((source for source, value in candidates if value and value.strip()), "default")

    @staticmethod
    def _resolve_agent_identity(
        directory: Path, external_id: str | None, system_agent: bool
    ) -> tuple[str | None, LocalAgent | None]:
        """The agent to evaluate, and its local definition if it is read from the directory.

        The external ID is None if there is no flag and no agent file, so the user has to select an agent.
        """
        if external_id is not None:
            if not external_id.strip():
                raise AgentEvalError(
                    "--external-id cannot be empty.",
                    hint=f"Provide a valid agent external ID, or omit the flag to read from {AGENT_FILE_GLOB}.",
                )
            return external_id.strip(), None
        if system_agent:
            return SYSTEM_AGENT_EXTERNAL_ID, None
        agent_file = resolve_agent_file(directory)
        if agent_file is None:
            return None, None
        local_agent = read_local_agent(agent_file)
        return local_agent.external_id, local_agent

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
                f"{', '.join(with_subagents)}. Or evaluate a Cognite builtin agent via --system-agent or "
                f"--external-id with a {SYSTEM_AGENT_PREFIX} ID.",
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
    def _ensure_agent_config(
        client: ToolkitClient, local_agent: LocalAgent, upsert: bool, verbose: bool, warn: WarnFn
    ) -> None:
        """Push the local agent with --upsert, or else warn if it is not deployed or differs from the deployed one."""
        if upsert:
            try:
                client.agents.create([local_agent.request])
            except ToolkitAPIError as error:
                raise wrap_api_error(error, f'Pushing agent "{local_agent.external_id}"') from error
            client.console.print(
                f'[green]Pushed agent "{escape(local_agent.external_id)}" to project '
                f'"{escape(client.config.project)}"[/]'
            )
            return
        try:
            deployed = client.agents.retrieve(
                [ExternalId(external_id=local_agent.external_id)], ignore_unknown_ids=True
            )
        except ToolkitAPIError as error:
            warn(f'Warning: failed to fetch deployed agent "{local_agent.external_id}": {error.message}', None)
            return
        if not deployed:
            warn(
                f'Warning: agent "{local_agent.external_id}" is not deployed in CDF. Run with --upsert to push local '
                "config before evaluating.",
                None,
            )
            return
        drift = detect_agent_drift(local_agent.request, deployed[0])
        if drift:
            warn(format_agent_drift_warning(drift, verbose), None)

    @staticmethod
    def _select_agent(client: ToolkitClient) -> str:
        agents = sorted(client.agents.list(limit=None), key=lambda agent: agent.name.casefold())
        if not agents:
            raise AgentEvalError(
                f"No agents found in project {client.config.project}.", hint="Deploy an agent before running evals."
            )
        choices = [
            questionary.Choice(title=f"{agent.name} ({agent.external_id})", value=agent.external_id) for agent in agents
        ]
        return questionary.select("Select the agent to evaluate", choices=choices).unsafe_ask()

    @staticmethod
    def _print_case_result(result: CaseResult, write: Callable[[str], None], multi_source: bool, verbose: bool) -> None:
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
                AgentEvalCommand._print_tool_calls(turns[index].tool_calls, write, level, verbose)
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
