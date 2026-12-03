"""`cdf dev run agent-eval`: run an eval suite against an Atlas AI agent, the same way as `cognite agents eval`."""

from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path

import questionary
from rich.markup import escape
from rich.progress import BarColumn, MofNCompleteColumn, Progress, SpinnerColumn, TextColumn

from cognite_toolkit._cdf_tk.client import ToolkitClient
from cognite_toolkit._cdf_tk.commands._base import ToolkitCommand

from ._errors import AgentEvalError
from ._judge import DEFAULT_JUDGE_MODEL, CdfJudge
from ._runner import (
    CaseResult,
    EvalRunner,
    EvalSummary,
    case_verdict_passed,
    count_verdict_passes,
)
from ._service import EvalService
from ._suite import load_eval_cases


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
        external_id: str | None,
        directory: Path | None = None,
        fail_on_tool_confirmation: bool = False,
    ) -> AgentEvalResult:
        """Run the eval cases of an agent project directory.

        Args:
            client: Toolkit client used to call CDF.
            external_id: External ID of the deployed agent to evaluate. If None, the user selects one.
            directory: Directory with `eval/eval.yaml`. Defaults to the current working directory.
            fail_on_tool_confirmation: Fail a case when the agent asks to confirm a tool, instead of approving it.

        Returns:
            The eval summary. `has_failures` is True if any case did not meet expectations.
        """
        out = client.console
        if external_id is not None and not external_id.strip():
            raise AgentEvalError("--external-id cannot be empty.", hint="Provide a valid agent external ID.")
        directory = (directory or Path.cwd()).resolve()
        cases = load_eval_cases(directory)
        agent_external_id = external_id.strip() if external_id is not None else self._select_agent(client)

        def warn(message: str, hint: str | None) -> None:
            out.print(f"[yellow]{escape(message)}[/]")
            if hint:
                out.print(_indent(f"[yellow]💡 {escape(hint)}[/]"))

        service = EvalService(client, agent_external_id)
        judge_model_id = DEFAULT_JUDGE_MODEL
        runner = EvalRunner(
            service,
            CdfJudge(judge_model_id, service),
            warn=warn,
            allow_tool_confirmation=not fail_on_tool_confirmation,
        )

        out.print(f"Judge model: [cyan]{escape(judge_model_id)}[/]")

        columns = (SpinnerColumn(), TextColumn("{task.description}"), BarColumn(), MofNCompleteColumn())
        with Progress(*columns, console=out, transient=True) as progress:
            task = progress.add_task(f"Running eval cases against {escape(agent_external_id)}", total=len(cases))

            summary = EvalSummary()
            for case in cases:
                result = runner.run_case(case)
                summary.results.append(result)
                self._print_case_result(result, progress.console.print)
                progress.advance(task)

        has_failures = any(not case_verdict_passed(result) for result in summary.results)
        met = f"{count_verdict_passes(summary.results)}/{len(summary.results)} cases met expectations"
        out.print(f"\n[bold {'red' if has_failures else 'green'}]{met}[/]")
        return AgentEvalResult(summary=summary, has_failures=has_failures)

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
