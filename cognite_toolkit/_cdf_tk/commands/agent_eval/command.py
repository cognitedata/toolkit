"""`cdf dev run agent-eval`: run an eval suite against an Atlas AI agent, the same way as `cognite agents eval`."""

from collections.abc import Callable, Sequence
from dataclasses import dataclass
from pathlib import Path

import questionary
from rich.markup import escape
from rich.progress import BarColumn, MofNCompleteColumn, Progress, SpinnerColumn, TextColumn

from cognite_toolkit._cdf_tk.client import ToolkitClient
from cognite_toolkit._cdf_tk.client.http_client import ToolkitAPIError
from cognite_toolkit._cdf_tk.client.identifiers import ExternalId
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
from ._judge import CdfJudge, resolve_judge_model_id
from ._runner import (
    CaseResult,
    EvalRunner,
    EvalSummary,
    WarnFn,
    case_verdict_passed,
    count_verdict_passes,
)
from ._service import EvalService, wrap_api_error
from ._suite import check_tool_scorers_have_tools, filter_eval_cases, load_eval_cases

# The Atlas AI system agent, evaluated with --system-agent.
SYSTEM_AGENT_EXTERNAL_ID = "cdf_atlas_ai"


def _indent(text: str, level: int = 1) -> str:
    return "  " * level + text


@dataclass
class AgentEvalResult:
    summary: EvalSummary
    has_failures: bool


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
        cases = filter_eval_cases(load_eval_cases(directory), case_filter, tag_filter)
        check_tool_scorers_have_tools(cases, agent_tools)
        agent_external_id = agent_external_id or self._select_agent(client)
        if local_agent is not None:
            self._ensure_agent_config(client, local_agent, upsert, warn)

        service = EvalService(client, agent_external_id)
        judge_model_id = resolve_judge_model_id(judge_model, local_agent.request.model if local_agent else None)
        runner = EvalRunner(
            service,
            CdfJudge(judge_model_id, service),
            warn=warn,
            fail_on_tool_confirmation=fail_on_tool_confirmation,
            agent_tools=agent_tools,
        )

        out.print(f"Judge model: [cyan]{escape(judge_model_id)}[/]")

        columns = (SpinnerColumn(), TextColumn("{task.description}"), BarColumn(), MofNCompleteColumn())
        summary = EvalSummary()
        with Progress(*columns, console=out, transient=True) as progress:
            task = progress.add_task(f"Running eval cases against {escape(agent_external_id)}", total=len(cases))
            for case in cases:
                result = runner.run_case(case)
                summary.results.append(result)
                self._print_case_result(result, progress.console.print)
                progress.advance(task)
                if fail_fast and not case_verdict_passed(result):
                    break
        summary.skipped_cases = len(cases) - len(summary.results)

        has_failures = any(not case_verdict_passed(result) for result in summary.results)
        met = f"{count_verdict_passes(summary.results)}/{len(summary.results)} cases met expectations"
        out.print(f"\n[bold {'red' if has_failures else 'green'}]{met}[/]")
        if summary.skipped_cases:
            out.print(f"[yellow]Stopped early (--fail-fast): {summary.skipped_cases} case(s) not run.[/]")
        return AgentEvalResult(summary=summary, has_failures=has_failures)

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
    def _ensure_agent_config(client: ToolkitClient, local_agent: LocalAgent, upsert: bool, warn: WarnFn) -> None:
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
            warn(format_agent_drift_warning(drift), None)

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
    def _print_case_result(result: CaseResult, write: Callable[[str], None]) -> None:
        case = result.eval_case
        mark = "[green]✓[/]" if case_verdict_passed(result) else "[red]✗[/]"
        write(f"{mark} {escape(case.id)}")
        for label, error in (("invoke", result.invoke_error), ("score", result.score_error)):
            if error is None:
                continue
            write(_indent(f"[red]{label}: fail[/]"))
            write(_indent(escape(error.message if isinstance(error, AgentEvalError) else str(error)), 2))
            if isinstance(error, AgentEvalError) and error.hint:
                write(_indent(f"[yellow]💡 {escape(error.hint)}[/]", 2))
            if label == "invoke":
                return

        for score in result.scores:
            verdict = "[green]pass[/]" if score.passed else "[red]fail[/]"
            write(_indent(f"{escape(score.scorer_type)}: {verdict}"))
            if score.explanation:
                write(_indent(f"[dim]{escape(score.explanation)}[/]", 2))
