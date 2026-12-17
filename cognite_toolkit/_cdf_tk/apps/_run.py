from pathlib import Path
from typing import Annotated, Any

import typer
from rich import print

from cognite_toolkit._cdf_tk.cdf_toml import CDFToml
from cognite_toolkit._cdf_tk.commands import (
    AgentEvalCommand,
    RunFunctionAppCommand,
    RunFunctionCommand,
    RunTransformationV2Command,
    RunWorkflowV2Command,
)
from cognite_toolkit._cdf_tk.commands.auth import EnvironmentVariables
from cognite_toolkit._cdf_tk.feature_flags import FeatureFlag, Flags

from ._helpers import print_help_if_no_subcommand

CDF_TOML = CDFToml.load_module_context(Path.cwd())

DATA_HELP = (
    "Input data for the function as a JSON object, for example "
    '--data \'{"key": "value"}\'. To read it from a file, use --data "$(cat payload.json)". '
    "Use this for functions that are called on demand without a schedule. "
    "Cannot be combined with --schedule."
)


class RunApp(typer.Typer):
    def __init__(self, *args: Any, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)
        self.callback(invoke_without_command=True)(self.main)
        self.command("transformation")(self.run_transformation)
        if Flags.v010.is_enabled():
            self.command("transformation-local")(self.run_transformation_local)
        self.command("workflow")(self.run_workflow)
        self.add_typer(RunFunctionApp(*args, **kwargs), name="function")
        if FeatureFlag.is_enabled(Flags.FUNCTION_APPS):
            self.command("function-app")(self.function_app)
        if FeatureFlag.is_enabled(Flags.AGENT_EVALS):
            self.command("agent-eval")(self.agent_eval)

    @staticmethod
    def _print_deprecation_warning() -> None:
        """Print deprecation warning for the run plugin."""
        print("The run plugin is deprecated and will be replaced by the dev plugin in v0.8.0.")

    @staticmethod
    def main(ctx: typer.Context) -> None:
        """Commands to execute processes in CDF."""
        if ctx.parent is None or ctx.parent.info_name != "dev":
            RunApp._print_deprecation_warning()
        print_help_if_no_subcommand(ctx)

    @staticmethod
    def agent_eval(
        external_id: Annotated[
            str | None,
            typer.Option(
                "--external-id",
                help="External ID of the deployed agent to evaluate. If not given, you select one from the project.",
            ),
        ] = None,
        directory: Annotated[
            Path | None,
            typer.Argument(
                help="Agent directory, with eval.yaml or eval/eval.yaml (or a single eval.yaml in a subdirectory). "
                "Defaults to the current directory.",
                exists=True,
                file_okay=False,
                dir_okay=True,
            ),
        ] = None,
        case: Annotated[
            list[str] | None,
            typer.Option("--case", help="Run only the case with this id. Can be repeated."),
        ] = None,
        tag: Annotated[
            list[str] | None,
            typer.Option("--tag", help="Run only the cases with this tag. Can be repeated."),
        ] = None,
        judge_model: Annotated[
            str | None,
            typer.Option(
                "--judge-model",
                help="Language model that scores the answers, for example azure/gpt-5. Defaults to the "
                "EVAL_JUDGE_MODEL environment variable, then the agent's model, then azure/gpt-5.",
            ),
        ] = None,
        fail_fast: Annotated[
            bool,
            typer.Option("--fail-fast", help="Stop after the first case that fails, and skip the rest."),
        ] = False,
        fail_on_tool_confirmation: Annotated[
            bool,
            typer.Option(
                "--fail-on-tool-confirmation",
                help="Fail a case when the agent asks to confirm a tool call. By default, tool calls are approved.",
            ),
        ] = False,
        verbose: Annotated[
            bool,
            typer.Option(
                "--verbose",
                "-v",
                help="Turn on to get more verbose output when running the command",
            ),
        ] = False,
        report_dir: Annotated[
            Path | None,
            typer.Option(
                "--report-dir",
                help="Write the results to report.json in this directory, for example eval-report.",
                file_okay=False,
                dir_okay=True,
            ),
        ] = None,
    ) -> None:
        """Run eval cases for an Atlas AI agent

        Runs the cases in eval/eval.yaml, and the files it includes, against a deployed Atlas AI agent and scores
        the answers with an LLM judge. Without --external-id, you select the agent, the cases to run and the judge
        model. The command approves the tool calls the agent asks to confirm, and creates a session when the agent
        asks for one. It exits with code 1 if any case does not meet expectations.

        \b
        Examples:
          Run the eval suite in the current directory against a deployed agent, and write a report:
          cdf dev run agent-eval --external-id my_agent --report-dir eval-report

          Run only the cases tagged smoke, and stop at the first failure:
          cdf dev run agent-eval --external-id my_agent --tag smoke --fail-fast

          Select the agent, the cases and the judge model:
          cdf dev run agent-eval
        """
        client = EnvironmentVariables.create_from_environment().get_client()
        cmd = AgentEvalCommand()
        result = cmd.run(
            lambda: cmd.eval(
                client,
                external_id=external_id,
                directory=directory,
                case_filter=case,
                tag_filter=tag,
                judge_model=judge_model,
                fail_fast=fail_fast,
                fail_on_tool_confirmation=fail_on_tool_confirmation,
                verbose=verbose,
                report_dir=report_dir,
            )
        )
        if result.has_failures:
            raise typer.Exit(code=1)

    @staticmethod
    def run_transformation(
        ctx: typer.Context,
        external_id: Annotated[
            str | None,
            typer.Option(
                "--external-id",
                "-e",
                help="External id of the transformation to run. If not provided, interactive mode will started and you will be prompted to select one.",
            ),
        ] = None,
        dry_run: Annotated[
            bool,
            typer.Option(
                "--dry-run",
                "-d",
                help="Whether to run the transformation in dry-run mode.",
            ),
        ] = False,
        wait: Annotated[
            bool,
            typer.Option(
                "--wait",
                "-w",
                help="Whether to wait for the transformation to complete.",
            ),
        ] = False,
        verbose: Annotated[
            bool,
            typer.Option(
                "--verbose",
                "-v",
                help="Turn on to get more verbose output when running the command",
            ),
        ] = False,
    ) -> None:
        """This command will run the specified transformation using a one-time session."""
        client = EnvironmentVariables.create_from_environment().get_client()
        cmd2 = RunTransformationV2Command(client=client)
        cmd2.run(lambda: cmd2.run_transformation(client, external_id, dry_run, wait))

    @staticmethod
    def run_transformation_local(
        external_id: Annotated[
            str | None,
            typer.Argument(
                help="External id of the transformation to run. If not provided, "
                "the transformation will be selected interactively.",
            ),
        ] = None,
        organization_dir: Annotated[
            Path,
            typer.Option(
                "--organization-dir",
                "-o",
                help="Path to organization directory with the modules. This is used to search for available transformations.",
            ),
        ] = CDF_TOML.cdf.default_organization_dir,
        env_name: Annotated[
            str | None,
            typer.Option(
                "--env",
                "-e",
                hidden=True,
                help="Name of the build environment to use. If not provided, the default environment will be used.",
            ),
        ] = CDF_TOML.cdf.default_env,
        config_yaml: Annotated[
            Path | None,
            typer.Option(
                "--config-yaml",
                "-c",
                exists=True,
                file_okay=True,
                dir_okay=False,
                help="Path to the config YAML file (for example config.<env>.yaml under the organization directory).",
            ),
        ] = Path(CDF_TOML.cdf.default_config_yaml) if CDF_TOML.cdf.default_config_yaml else None,
        limit: Annotated[
            int,
            typer.Option(
                "--limit",
                "-l",
                help="Maximum number of rows to return.",
            ),
        ] = 100,
        source_limit: Annotated[
            int,
            typer.Option(
                "--source-limit",
                help="Maximum number of rows to read from each data source.",
            ),
        ] = 100,
        verbose: Annotated[
            bool,
            typer.Option(
                "--verbose",
                "-v",
                help="Turn on to get more verbose output when running the command",
            ),
        ] = False,
    ) -> None:
        """Run the query of a transformation defined in your local modules as a preview in CDF.

        The modules are built, and the query of the selected transformation is run with the query preview
        endpoint. No data is written to CDF.

        \b
        Examples:
          Run the query of the transformation my_transformation:
          cdf dev run transformation-local my_transformation

          Select the transformation interactively:
          cdf dev run transformation-local
        """
        env_vars = EnvironmentVariables.create_from_environment()
        cmd = RunTransformationV2Command(client=env_vars.get_client())
        cmd.run(
            lambda: cmd.run_local(
                env_vars,
                organization_dir,
                env_name,
                external_id,
                config_yaml=config_yaml,
                limit=limit,
                source_limit=source_limit,
            )
        )

    @staticmethod
    def run_workflow(
        ctx: typer.Context,
        external_id: Annotated[
            str | None,
            typer.Option(
                "--external-id",
                "-x",
                help="External id of the workflow to run. If not provided, you will be prompted to select one.",
            ),
        ] = None,
        version: Annotated[
            str | None,
            typer.Option(
                "--version",
                "-n",
                help="Version of the workflow to run. If not provided, the first found version will be used.",
            ),
        ] = None,
        organization_dir: Annotated[
            Path,
            typer.Option(
                "--organization-dir",
                "-o",
                hidden=True,
                help="Path to project directory with the modules. This is used to search for available functions.",
            ),
        ] = CDF_TOML.cdf.default_organization_dir,
        env_name: Annotated[
            str | None,
            typer.Option(
                "--env",
                "-e",
                hidden=True,
                help="Name of the build environment to use. If not provided, the default environment will be used.",
            ),
        ] = CDF_TOML.cdf.default_env,
        wait: Annotated[
            bool,
            typer.Option(
                "--wait",
                "-w",
                help="Whether to wait for the workflow to complete.",
            ),
        ] = False,
        verbose: Annotated[
            bool,
            typer.Option(
                "--verbose",
                "-v",
                help="Turn on to get more verbose output when running the command",
            ),
        ] = False,
    ) -> None:
        """This command will run the specified workflow."""
        env_vars = EnvironmentVariables.create_from_environment()
        client = env_vars.get_client()
        cmd2 = RunWorkflowV2Command(client=client)
        cmd2.run(lambda: cmd2.run_workflow(client, external_id, version, wait))

    @staticmethod
    def function_app(
        path: Annotated[
            Path,
            typer.Argument(help="Path to the directory containing handler.py."),
        ],
        port: Annotated[int, typer.Option("--port", help="Port to bind to")] = 8000,
        log_level: Annotated[str, typer.Option("--log-level", help="Log level for the server")] = "info",
    ) -> None:
        """Start a local development server for a Function App handler."""
        command = RunFunctionAppCommand(client=None, skip_tracking=True)
        command.run(lambda: command.run_function_app(path, port, log_level))


class RunFunctionApp(typer.Typer):
    def __init__(self, *args: Any, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)
        self.callback(invoke_without_command=True)(self.main)
        self.command("local")(self.run_local)
        self.command("live")(self.run_cdf)

    @staticmethod
    def main(ctx: typer.Context) -> None:
        """Commands to execute function."""
        print_help_if_no_subcommand(ctx)

    @staticmethod
    def run_local(
        ctx: typer.Context,
        external_id: Annotated[
            str | None,
            typer.Argument(
                help="External id of the function to run.",
            ),
        ] = None,
        organization_dir: Annotated[
            Path,
            typer.Option(
                "--organization-dir",
                "-o",
                help="Path to project directory with the modules. This is used to search for available functions.",
            ),
        ] = CDF_TOML.cdf.default_organization_dir,
        env_name: Annotated[
            str | None,
            typer.Option(
                "--env",
                "-e",
                hidden=True,
                help="Name of the build environment to use. If not provided, the default environment will be used.",
            ),
        ] = CDF_TOML.cdf.default_env,
        config_yaml: Annotated[
            Path | None,
            typer.Option(
                "--config-yaml",
                "-c",
                exists=True,
                file_okay=True,
                dir_okay=False,
                help="Path to the config YAML file (for example config.<env>.yaml under the organization directory).",
            ),
        ] = Path(CDF_TOML.cdf.default_config_yaml) if CDF_TOML.cdf.default_config_yaml else None,
        schedule: Annotated[
            str | None,
            typer.Option(
                "--schedule",
                "-s",
                help="Schedule to run the function with (if any). The data and credentials "
                "will be taken from the schedule. If the schedule has no credentials, the "
                "default from the environment will be used.",
            ),
        ] = None,
        data: Annotated[
            str | None,
            typer.Option(
                "--data",
                "-d",
                hidden=not Flags.v010.is_enabled(),
                help=DATA_HELP,
            ),
        ] = None,
        rebuild_env: Annotated[
            bool,
            typer.Option(
                "--rebuild-env",
                help="Whether to rebuild the environment before running the function.",
            ),
        ] = False,
        verbose: Annotated[
            bool,
            typer.Option(
                "--verbose",
                "-v",
                help="Turn on to get more verbose output when running the command",
            ),
        ] = False,
    ) -> None:
        """This command will run the specified function locally."""
        RunFunctionApp._verify_data_option(data)
        env_vars = EnvironmentVariables.create_from_environment()
        cmd = RunFunctionCommand(client=env_vars.get_client())
        cmd.run(
            lambda: cmd.run_local(
                env_vars,
                organization_dir,
                env_name,
                external_id,
                schedule,
                rebuild_env,
                config_yaml=config_yaml,
                data=data,
            )
        )

    @staticmethod
    def run_cdf(
        ctx: typer.Context,
        external_id: Annotated[
            str | None,
            typer.Argument(
                help="External id of the function to run. If not provided, the function "
                "will be selected interactively.",
            ),
        ] = None,
        organization_dir: Annotated[
            Path,
            typer.Option(
                "--organization-dir",
                "-o",
                help="Path to organization directory with the modules. This is used to search for available functions.",
            ),
        ] = CDF_TOML.cdf.default_organization_dir,
        env_name: Annotated[
            str | None,
            typer.Option(
                "--env",
                "-e",
                hidden=True,
                help="Name of the build environment to use. If not provided, the default environment will be used.",
            ),
        ] = CDF_TOML.cdf.default_env,
        config_yaml: Annotated[
            Path | None,
            typer.Option(
                "--config-yaml",
                "-c",
                exists=True,
                file_okay=True,
                dir_okay=False,
                help="Path to the config YAML file (for example config.<env>.yaml under the organization directory).",
            ),
        ] = Path(CDF_TOML.cdf.default_config_yaml) if CDF_TOML.cdf.default_config_yaml else None,
        schedule: Annotated[
            str | None,
            typer.Option(
                "--schedule",
                "-s",
                help="The name of the schedule to pick the data from",
            ),
        ] = None,
        data: Annotated[
            str | None,
            typer.Option(
                "--data",
                "-d",
                hidden=not Flags.v010.is_enabled(),
                help=DATA_HELP,
            ),
        ] = None,
        wait: Annotated[
            bool,
            typer.Option(
                "--wait",
                "-w",
                help="Whether to wait for the function to complete.",
            ),
        ] = False,
        verbose: Annotated[
            bool,
            typer.Option(
                "--verbose",
                "-v",
                help="Turn on to get more verbose output when running the command",
            ),
        ] = False,
    ) -> None:
        """This command will run the specified function (assuming it is deployed) in CDF."""
        RunFunctionApp._verify_data_option(data)
        env_vars = EnvironmentVariables.create_from_environment()
        cmd = RunFunctionCommand(client=env_vars.get_client())
        cmd.run(
            lambda: cmd.run_cdf(
                env_vars, organization_dir, env_name, external_id, schedule, wait, config_yaml=config_yaml, data=data
            )
        )

    @staticmethod
    def _verify_data_option(data: str | None) -> None:
        if data is not None and not Flags.v010.is_enabled():
            raise typer.BadParameter(
                "The --data option is currently behind an alpha feature flag and is not enabled. "
                "Enable the flag `v010` under [alpha_flags] in cdf.toml.",
                param_hint="--data",
            )
