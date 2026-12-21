"""This is the core functionality of the Cognite Data Fusion Toolkit."""

import contextlib
import os
import sys
from dataclasses import dataclass
from datetime import date
from enum import StrEnum
from pathlib import Path
from typing import Annotated, TypeAlias

import typer
from dotenv import dotenv_values, load_dotenv
from rich import print
from rich.panel import Panel

from cognite_toolkit._cdf_tk.cdf_toml import CDFToml
from cognite_toolkit._cdf_tk.client import ToolkitClient
from cognite_toolkit._cdf_tk.commands import (
    BuildDeployValidateCommand,
    CheckCommand,
    CheckType,
    DeployOptions,
    DeployV2Command,
)
from cognite_toolkit._cdf_tk.commands._base import AVAILABLE_DATA_TYPES
from cognite_toolkit._cdf_tk.commands.auth import EnvironmentVariables
from cognite_toolkit._cdf_tk.commands.build_v2.data_classes import BuildParameters, ConfigYAML
from cognite_toolkit._cdf_tk.commands.build_v2.data_classes._build import PostBuildParameters
from cognite_toolkit._cdf_tk.constants import BUILD_MODULE_ARG, LOGS_DIRECTORY
from cognite_toolkit._cdf_tk.exceptions import ToolkitFileNotFoundError
from cognite_toolkit._cdf_tk.feature_flags import Flags
from cognite_toolkit._cdf_tk.tk_warnings import ToolkitDeprecationWarning
from cognite_toolkit._cdf_tk.utils import humanize_collection
from cognite_toolkit._cdf_tk.utils.file import relative_to_if_possible
from cognite_toolkit._version import __version__ as current_version

from ._helpers import OUTPUT_FORMAT_ARG, OUTPUT_FORMAT_DEFAULT, warn_if_missing_credentials


# Common parameters handled in common callback
@dataclass
class Common:
    override_env: bool
    env_file_found: bool = False


CDF_TOML = CDFToml.load_module_context(Path.cwd())
TODAY = date.today()


class InsightFormat(StrEnum):
    csv = "csv"
    json = "json"


class ValidateMode(StrEnum):
    syntax_only = "syntax-only"
    local = "local"
    remote = "remote"
    capacity = "capacity"
    auto = "auto"


def _version_callback(value: bool) -> None:
    if value:
        typer.echo(f"CDF-Toolkit version: {current_version}.")
        raise typer.Exit()


if Flags.MULTI_CONFIGS.is_enabled():
    CONFIG_YAML_ARG: TypeAlias = Annotated[
        list[Path] | None,
        typer.Option(
            "--config-yaml",
            "-c",
            exists=True,
            file_okay=True,
            dir_okay=False,
            help="Path to the config YAML file (for example config.<env>.yaml under the organization directory). Can be specified multiple times to pass multiple config YAMLs.",
        ),
    ]
else:
    CONFIG_YAML_ARG = Annotated[
        Path | None,
        typer.Option(
            "--config-yaml",
            "-c",
            exists=True,
            file_okay=True,
            dir_okay=False,
            help="Path to the config YAML file (for example config.<env>.yaml under the organization directory).",
        ),
    ]
if CDF_TOML.cdf.default_config_yaml:
    if Flags.MULTI_CONFIGS.is_enabled():
        CONFIG_YAML_DEFAULT: list[Path] | Path | None = [Path(CDF_TOML.cdf.default_config_yaml)]
    else:
        CONFIG_YAML_DEFAULT = Path(CDF_TOML.cdf.default_config_yaml)
else:
    CONFIG_YAML_DEFAULT = None


class CoreApp(typer.Typer):
    # Top-level commands that work without CDF credentials. A missing .env file
    # should not trigger a warning for these.
    COMMANDS_NOT_REQUIRING_CREDENTIALS: frozenset[str] = frozenset({"build", "modules", "repo", "init", "about"})

    def __init__(self, *args, **kwargs) -> None:  # type: ignore[no-untyped-def]
        super().__init__(*args, **kwargs)
        self.callback(invoke_without_command=True)(self.common)
        self.command("build")(self.build_v2)
        self.command("deploy")(self.deploy_v2)
        self.command("clean")(self.clean_v2)
        if Flags.CHECK.is_enabled():
            self.command("check")(self.check)

    def common(
        self,
        ctx: typer.Context,
        override_env: Annotated[
            bool,
            typer.Option(
                help="Load the .env file in this or the parent directory, but also override currently set environment variables",
            ),
        ] = True,
        env_path: Annotated[
            Path | None,
            typer.Option(
                help="Path to .env file to load. Defaults to .env in current or parent directory.",
            ),
        ] = None,
        version: Annotated[
            bool,
            typer.Option(
                "--version",
                help="See which version of the Toolkit is installed.",
                callback=_version_callback,
            ),
        ] = False,
    ) -> None:
        """
        Docs: https://docs.cognite.com/cdf/deploy/cdf_toolkit/guides/usage\n
        Resource reference: https://docs.cognite.com/cdf/deploy/cdf_toolkit/references/resource_library
        """
        ctx.obj = Common(override_env=override_env)
        if ctx.invoked_subcommand is None:
            print(
                Panel(
                    "\n".join(
                        [
                            "The Cognite Toolkit supports configuration of CDF projects from the command line or in CI/CD pipelines.",
                            "",
                            "[bold]Setup:[/]",
                            "1. Run [underline]cdf repo init[/] [italic]<directory name>[/] to set up a work directory.",
                            "2. Run [underline]cdf modules init[/] [italic]<directory name>[/] to initialise configuration modules.",
                            "",
                            "[bold]Configuration steps:[/]",
                            "3. Run [underline]cdf build[/] [italic]<directory name>[/] to verify the configuration for your project. Repeat for as many times as needed.",
                            "   Tip:[underline]cdf modules list[/] [italic]<directory name>[/] gives an overview of all your modules and their status.",
                            "",
                            "[bold]Deployment steps:[/]",
                            "4. Commit the [italic]<directory name>[/] to version control",
                            "5. Run [underline]cdf auth verify[/] to check that you have access to the relevant CDF project. ",
                            "    or [underline]cdf auth verify[/] if you have a .env file",
                            "6. Run [underline]cdf deploy --dry-run[/] to simulate the deployment of the configuration to the CDF project. Review the report provided.",
                            "7. Run [underline]cdf deploy[/] to deploy the configuration to the CDF project.",
                        ]
                    ),
                    title="Getting started",
                    style="green",
                    padding=(1, 2),
                )
            )
            return

        if env_path is None:
            candidates = [Path.cwd() / ".env", Path.cwd().parent / ".env"]
            for candidate in candidates:
                if candidate.is_file():
                    env_path = candidate
                    break
            else:
                # Did not find .env file. Command groups that contain both commands that
                # need credentials and commands that do not (e.g., 'modules') are listed in
                # COMMANDS_NOT_REQUIRING_CREDENTIALS and warn in their own callback.
                if ctx.invoked_subcommand not in self.COMMANDS_NOT_REQUIRING_CREDENTIALS:
                    warn_if_missing_credentials(ctx)
                return

        if not env_path.is_file():
            raise ToolkitFileNotFoundError(env_path)
        ctx.obj.env_file_found = True

        if override_env:
            dotenv_vars = dotenv_values(env_path)
            overridden_vars = [
                key for key, value in dotenv_vars.items() if key in os.environ and os.environ[key] != value
            ]
            if overridden_vars:
                display_path = relative_to_if_possible(env_path)
                print(
                    "  [bold yellow]WARNING:[/] Overriding the following environment variables with values "
                    f"from {display_path.as_posix()!r} file: {humanize_collection(overridden_vars)}",
                    file=sys.stderr,
                )
        has_loaded = load_dotenv(env_path, override=override_env)
        if not has_loaded:
            display_path = relative_to_if_possible(env_path)
            print(
                f"  [bold yellow]WARNING:[/] No environment variables found in {display_path.as_posix()!r} file.",
                file=sys.stderr,
            )

    def build_v2(
        self,
        ctx: typer.Context,
        organization_dir: Annotated[
            Path,
            typer.Option(
                "--organization-dir",
                "-o",
                help="Where to find the configuration YAMLs files inside a /modules structure to build from. Defaults to the value of 'default_organization_dir' in cdf.toml if set, otherwise current directory.",
                file_okay=False,
            ),
        ] = CDF_TOML.cdf.default_organization_dir,
        build_dir: Annotated[
            Path,
            typer.Option(
                "--build-dir",
                "-b",
                help="Where to save the built module files",
            ),
        ] = Path.cwd() / "build",
        selected: Annotated[
            list[str] | None,
            typer.Option(
                BUILD_MODULE_ARG,
                "-m",
                help="Specify paths or names to the modules to build",
            ),
        ] = None,
        config_yaml: CONFIG_YAML_ARG = CONFIG_YAML_DEFAULT,
        build_env_name: Annotated[
            str | None,
            typer.Option(
                "--env",
                "-e",
                help="Deprecated. Prefer --config-yaml. If set and --config-yaml is omitted, uses <organization-dir>/config.<env>.yaml.",
            ),
        ] = CDF_TOML.cdf.default_env,
        validate: Annotated[
            ValidateMode,
            typer.Option(
                "--validate",
                help=(
                    "Which validation to run on the built configuration files. Options: "
                    "'syntax-only' only builds the files and skips validation rules; "
                    "'local' runs the validation rules locally without contacting CDF; "
                    "'remote' runs the same rules as 'local' but with a CDF client available and requires CDF access; "
                    "'capacity' runs 'remote' and additionally performs a dry-run deploy against CDF to check capacity; "
                    "'auto' (default) runs the same rules as 'local', but if a CDF client is available it will run 'remote' instead."
                ),
                hidden=not Flags.BUILD_VALIDATE.is_enabled(),
            ),
        ] = ValidateMode.auto,
        insight_format: Annotated[
            InsightFormat,
            typer.Option(
                "--insight-format",
                help="File format for the insights file written to the build directory.",
            ),
        ] = InsightFormat.csv,
        verbose: Annotated[
            bool,
            typer.Option(
                "--verbose",
                "-v",
                help="Turn on to get more verbose output when running the command",
            ),
        ] = False,
        output_format: OUTPUT_FORMAT_ARG = OUTPUT_FORMAT_DEFAULT,
    ) -> None:
        """Build configuration files from the modules to the build directory."""
        client: ToolkitClient | None = None
        console = output_format.create_console()
        with contextlib.redirect_stdout(None), contextlib.suppress(Exception):
            # Remove the Error message from failing to load the config
            # This is verified in check_auth
            client = EnvironmentVariables.create_from_environment().get_client(console=console)

        cmd = BuildDeployValidateCommand(print_warning=True, client=client)

        if build_env_name is not None and config_yaml is None:
            ToolkitDeprecationWarning(
                feature="the --env / -e option in cdf build or default_env in cdf.toml",
                alternative="--config-yaml / -c or default_config_yaml in cdf.toml with the path to your config file "
                "(for example <organization-dir>/config.<env>.yaml)",
            ).print_warning(console=console)
            if config_yaml is None:
                config_yaml = organization_dir / ConfigYAML.get_filename(build_env_name)

        if isinstance(config_yaml, list) and len(config_yaml) > 1 and selected is not None:
            raise typer.BadParameter(
                f"Cannot use --config-yaml multiple times and {BUILD_MODULE_ARG} at the same time. "
                f"Please use either --config-yaml multiple times or {BUILD_MODULE_ARG}, but not both."
                f"Note that {BUILD_MODULE_ARG} is used to override the selected modules in the config YAML,"
                f" so it is only supported when using a single config YAML file."
            )
        if isinstance(config_yaml, Path):
            config_yamls = [config_yaml]
        else:
            config_yamls = config_yaml

        parameter = BuildParameters(
            organization_dir=organization_dir,
            build_dir=build_dir,
            config_yamls=config_yamls,
            user_selected_modules=selected,
            verbose=verbose,
        )
        post_parameters = PostBuildParameters(
            insight_format=insight_format.value,
            rules_ignore=set(CDF_TOML.rules.ignore),
            rules_enforce=CDF_TOML.rules.enforce,
        )

        cmd.run(
            lambda: cmd.pre_flight(
                parameters=parameter,
                post_build=post_parameters,
                validation=validate.value,
                client=client,
                output_format=output_format,
            )
        )

    def deploy_v2(
        self,
        ctx: typer.Context,
        build_dir: Annotated[
            Path,
            typer.Argument(
                help="Where to find the built resource configurations. This is the output of the cdf build command.",
                allow_dash=True,
                exists=True,
            ),
        ] = Path("./build"),
        dry_run: Annotated[
            bool,
            typer.Option(
                "--dry-run",
                "-r",
                help="Whether to do a dry-run, i.e., do not write to the CDF Project, but simulate the deployment"
                " and provide a report of the changes that would be made.",
            ),
        ] = False,
        drop: Annotated[
            bool,
            typer.Option(
                "--drop",
                "-d",
                help="[Deprecated, use 'cdf clean' instead] Whether to drop existing configurations, drop per resource if present.",
                hidden=Flags.v010.is_enabled(),
            ),
        ] = False,
        drop_data: Annotated[
            bool,
            typer.Option(
                "--drop-data",
                help="[Deprecated, use 'cdf clean --drop-data' instead] Only applicable if drop is set. Whether to drop configurations that contains data, such as data model containers and spaces. Use with caution.",
                hidden=Flags.v010.is_enabled(),
            ),
        ] = False,
        include: Annotated[
            list[str] | None,
            typer.Option(
                "--include",
                help=f"Specify which resources to deploy, available options: {humanize_collection(AVAILABLE_DATA_TYPES)}.",
            ),
        ] = None,
        force_update: Annotated[
            bool,
            typer.Option(
                "--force-update",
                help="Whether to force update the resources in the CDF project even if they are considered unchanged.",
            ),
        ] = False,
        deploy_dir: Annotated[
            Path,
            typer.Option(
                "--log-dir",
                "-l",
                help="Path to the directory where logs will be stored. If the directory does not exist, it will be created.",
            ),
        ] = (LOGS_DIRECTORY / f"deploy_logs_{TODAY!s}"),
        cdf_project: Annotated[
            str | None,
            typer.Option(
                "--cdf-project",
                help="The CDF Project you are deploying to. This is used to verify against the credentials you have set."
                "If it is not passed, Toolkit will validate against the CDF project the configurations were built"
                "for, and if that is missing you will be prompted for it.",
            ),
        ] = None,
        verbose: Annotated[
            bool,
            typer.Option(
                "--verbose",
                "-v",
                help="Turn on to get more verbose output when running the command",
            ),
        ] = False,
    ) -> None:
        """Deploys the configuration files in the build directory to the CDF project."""
        if drop:
            ToolkitDeprecationWarning(
                feature="--drop flag in cdf deploy",
                alternative="cdf clean",
                removal_version="0.10",
            ).print_warning()
        if drop_data:
            ToolkitDeprecationWarning(
                feature="--drop-data flag in cdf deploy",
                alternative="cdf clean --drop-data",
                removal_version="0.10",
            ).print_warning()
        if (drop or drop_data) and Flags.v010.is_enabled():
            raise typer.Exit(1)
        env_vars = EnvironmentVariables.create_from_environment()
        cmd = DeployV2Command(print_warning=True, client=env_vars.get_client())
        cmd.run(
            lambda: cmd.deploy(
                user_build_dir=build_dir,
                env_vars=env_vars,
                options=DeployOptions(
                    cdf_project=cdf_project,
                    dry_run=dry_run,
                    drop=drop,
                    drop_data=drop_data,
                    include=include,
                    force_update=force_update,
                    verbose=verbose,
                    environment_variables=env_vars.dump(),
                    deployment_dir=deploy_dir,
                ),
            )
        )

    def clean_v2(
        self,
        ctx: typer.Context,
        build_dir: Annotated[
            Path,
            typer.Argument(
                help="Where to find the resource configurations to clean.",
                allow_dash=True,
            ),
        ] = Path("./build"),
        dry_run: Annotated[
            bool,
            typer.Option(
                "--dry-run",
                "-r",
                help="Whether to do a dry-run, do dry-run if present",
            ),
        ] = False,
        drop_data: Annotated[
            bool,
            typer.Option(
                "--drop-data",
                help="Whether to drop configurations that contains data, such as data model containers and spaces. Use with caution.",
            ),
        ] = False,
        include: Annotated[
            list[str] | None,
            typer.Option(
                "--include",
                help=f"Specify which resource types to clean, supported types: {AVAILABLE_DATA_TYPES}",
            ),
        ] = None,
        clean_dir: Annotated[
            Path,
            typer.Option(
                "--log-dir",
                "-l",
                help="Path to the directory where logs will be stored. If the directory does not exist, it will be created.",
            ),
        ] = (LOGS_DIRECTORY / f"clean_logs_{TODAY!s}"),
        cdf_project: Annotated[
            str | None,
            typer.Option(
                "--cdf-project",
                help="The CDF Project you are cleaning. This is used to verify against the credentials you have set."
                "If it is not passed, Toolkit will validate against the CDF project the configurations were built"
                "for, and if that is missing you will be prompted for it.",
            ),
        ] = None,
        verbose: Annotated[
            bool,
            typer.Option(
                "--verbose",
                "-v",
                help="Turn on to get more verbose output when running the command",
            ),
        ] = False,
    ) -> None:
        """Cleans the resources in the build directory from the CDF project."""
        # Override cluster and project from the options/env variables
        env_vars = EnvironmentVariables.create_from_environment()
        cmd = DeployV2Command(print_warning=True, client=env_vars.get_client())
        cmd.run(
            lambda: cmd.deploy(
                user_build_dir=build_dir,
                env_vars=env_vars,
                options=DeployOptions(
                    operation="clean",
                    cdf_project=cdf_project,
                    drop=True,
                    drop_data=drop_data,
                    dry_run=dry_run,
                    include=include,
                    force_update=False,
                    verbose=verbose,
                    environment_variables=env_vars.dump(),
                    deployment_dir=clean_dir,
                ),
            )
        )

    @staticmethod
    def check(
        checks: Annotated[
            list[CheckType],
            typer.Argument(
                help="The checks to run against the CDF project. Use 'all' to run all checks.",
                show_default=False,
            ),
        ],
        lookback_period: Annotated[
            int,
            typer.Option(
                "--lookback-period",
                "-l",
                min=1,
                help="The number of days back in time to look for failing jobs and run times.",
            ),
        ] = 3,
        min_age: Annotated[
            int,
            typer.Option(
                "--min-age",
                "-a",
                min=1,
                help="The minimum number of days since a resource was created for it to be reported as unused.",
            ),
        ] = 14,
    ) -> None:
        """Checks resources in CDF project against rules and best practices."""
        client = EnvironmentVariables.create_from_environment().get_client()
        cmd = CheckCommand(client=client)

        cmd.run(lambda: cmd.check(checks, client, lookback_period, min_age))
