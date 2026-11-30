from pathlib import Path
from typing import Any

import typer

from cognite_toolkit._cdf_tk.apps._helpers import print_help_if_no_subcommand
from cognite_toolkit._cdf_tk.commands import AgentEvalCommand
from cognite_toolkit._cdf_tk.commands.auth import EnvironmentVariables


class AgentsApp(typer.Typer):
    def __init__(self, *args: Any, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)
        self.callback(invoke_without_command=True)(self.main)
        self.command("eval")(self.eval)

    @staticmethod
    def main(ctx: typer.Context) -> None:
        """Commands to work with Atlas AI agents"""
        print_help_if_no_subcommand(ctx)

    @staticmethod
    def eval(
        external_id: str = typer.Option(..., "--external-id", help="External ID of the deployed agent to evaluate"),
        directory: Path | None = typer.Argument(
            None,
            help="Agent directory, with eval/eval.yaml. Defaults to the current directory.",
            exists=True,
            file_okay=False,
            dir_okay=True,
        ),
    ) -> None:
        """Run eval cases for an agent

        Runs the cases in eval/eval.yaml against a deployed Atlas AI agent and scores the answers with an LLM
        judge. The suite format and the scoring are the same as `cognite agents eval` in @cognite/cli. The
        command exits with code 1 if any case does not meet expectations.

        \b
        Examples:
          Run the eval suite in the current directory against a deployed agent:
          cdf agents eval --external-id my_agent
        """
        client = EnvironmentVariables.create_from_environment().get_client()
        cmd = AgentEvalCommand()
        result = cmd.run(lambda: cmd.eval(client, external_id=external_id, directory=directory))
        if result.has_failures:
            raise typer.Exit(code=1)
