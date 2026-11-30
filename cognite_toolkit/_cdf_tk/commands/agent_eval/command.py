"""`cdf dev run agent-eval`: run an eval suite against an Atlas AI agent, the same way as `cognite agents eval`."""

from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path

from rich.markup import escape

from cognite_toolkit._cdf_tk.client import ToolkitClient
from cognite_toolkit._cdf_tk.commands._base import ToolkitCommand

from ._errors import AgentEvalError
from ._judge import DEFAULT_JUDGE_MODEL, CdfJudge, make_case_scorer
from ._runner import CaseResult, EvalService, EvalSummary, case_verdict_passed, count_verdict_passes, run_eval
from ._suite import load_eval_cases


def _indent(text: str, level: int = 1) -> str:
    return "  " * level + text


@dataclass
class AgentEvalResult:
    summary: EvalSummary
    has_failures: bool


class AgentEvalCommand(ToolkitCommand):
    """Runs eval suites (`eval/eval.yaml`) against Atlas AI agents."""

    def eval(self, client: ToolkitClient, external_id: str, directory: Path | None = None) -> AgentEvalResult:
        """Run the eval cases of an agent project directory.

        Args:
            client: Toolkit client used to call CDF.
            external_id: External ID of the deployed agent to evaluate.
            directory: Directory with `eval/eval.yaml` (or `eval.yaml`). Defaults to the current working directory.

        Returns:
            The eval summary. `has_failures` is True if any case did not meet expectations.
        """
        out = client.console
        if not external_id.strip():
            raise AgentEvalError("--external-id cannot be empty.", hint="Provide a valid agent external ID.")
        agent_external_id = external_id.strip()
        directory = (directory or Path.cwd()).resolve()
        cases = load_eval_cases(directory)

        service = EvalService(client)
        judge_model_id = DEFAULT_JUDGE_MODEL
        out.print(f"Judge model: [cyan]{escape(judge_model_id)}[/]")
        score_case = make_case_scorer(CdfJudge(judge_model_id, service))
        summary = run_eval(cases, service, agent_external_id, score_case)

        for result in summary.results:
            self._print_case_result(result, out.print)

        has_failures = any(not case_verdict_passed(result) for result in summary.results)
        met = f"{count_verdict_passes(summary.results)}/{len(summary.results)} cases met expectations"
        out.print(f"\n[bold {'red' if has_failures else 'green'}]{met}[/]")
        return AgentEvalResult(summary=summary, has_failures=has_failures)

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
