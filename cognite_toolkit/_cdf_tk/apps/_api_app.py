import builtins
from enum import StrEnum
from typing import Any

import typer
from click.core import ParameterSource

from cognite_toolkit._cdf_tk.apps._helpers import print_help_if_no_subcommand
from cognite_toolkit._cdf_tk.commands import FunctionsAPICommand, InstancesAPICommand, RawCommand
from cognite_toolkit._cdf_tk.commands.auth import EnvironmentVariables

DEFAULT_LIST_LIMIT = 25


class InstanceTypeEnum(StrEnum):
    node = "node"
    edge = "edge"


class FunctionStatusEnum(StrEnum):
    queued = "Queued"
    deploying = "Deploying"
    ready = "Ready"
    failed = "Failed"
    retired = "Retired"


class APIApp(typer.Typer):
    def __init__(self, *args: Any, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)
        self.callback(invoke_without_command=True)(self.main)
        self.add_typer(FunctionsApp(*args, **kwargs), name="functions")
        self.add_typer(InstancesApp(*args, **kwargs), name="instances")
        self.add_typer(RawApp(*args, **kwargs), name="raw")

    @staticmethod
    def main(ctx: typer.Context) -> None:
        """Commands to call CDF APIs"""
        print_help_if_no_subcommand(ctx)


class FunctionsApp(typer.Typer):
    def __init__(self, *args: Any, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)
        self.callback(invoke_without_command=True)(self.main)
        self.command()(self.list)
        self.command()(self.retrieve)
        self.command()(self.status)

    @staticmethod
    def main(ctx: typer.Context) -> None:
        """Commands to work with Cognite Functions

        Calls the Cognite Functions API directly, without building or deploying any local modules. Authentication is read from the environment, the same way as for the other `cdf` commands.

        \b
        Examples:
          cdf api functions list
          cdf api functions retrieve --external-id my_function
          cdf api functions status
        """
        print_help_if_no_subcommand(ctx)

    @staticmethod
    def list(
        limit: int = typer.Option(
            DEFAULT_LIST_LIMIT,
            "--limit",
            "-l",
            help="Maximum number of functions to return.",
            min=1,
            max=100,
        ),
        status: FunctionStatusEnum | None = typer.Option(
            None,
            "--status",
            "-s",
            help="Only list functions with this deployment status.",
            case_sensitive=False,
        ),
        owner: str | None = typer.Option(
            None,
            "--owner",
            "-o",
            help="Only list functions with this owner (exact match).",
        ),
    ) -> None:
        """List functions, including their deployment status

        Prints the functions in the project as returned by CDF. Each function has a `status` field, which is one of Queued, Deploying, Ready, Failed or Retired. Use `retrieve` to look at a single function.

        The Functions API cannot filter, so --status and --owner are applied after the functions are fetched. --limit then applies to the matching functions.

        \b
        Examples:
          List the first 25 functions:
          cdf api functions list

        \b
          List up to 100 functions:
          cdf api functions list --limit 100

        \b
          List functions that failed to deploy:
          cdf api functions list --status failed

        \b
          List the functions of one owner:
          cdf api functions list --owner "Jane Doe"
        """
        client = EnvironmentVariables.create_from_environment().get_client()
        cmd = FunctionsAPICommand()
        cmd.run(lambda: cmd.list(client, limit=limit, status=status.value if status else None, owner=owner))

    @staticmethod
    def retrieve(
        external_id: str = typer.Option(
            ...,
            "--external-id",
            "-e",
            help="External ID of the function to retrieve.",
        ),
    ) -> None:
        """Retrieve a function, including its deployment status

        Prints the function as returned by CDF. The `status` field is one of Queued, Deploying, Ready, Failed or Retired. If the deployment failed, the `error` field contains the reason. The command fails if the function does not exist.

        \b
        Examples:
          Check whether a function is ready to be called:
          cdf api functions retrieve --external-id my_function

        \b
          Short form:
          cdf api functions retrieve -e my_function
        """
        client = EnvironmentVariables.create_from_environment().get_client()
        cmd = FunctionsAPICommand()
        cmd.run(lambda: cmd.retrieve(client, external_id=external_id))

    @staticmethod
    def status() -> None:
        """Get the Cognite Functions activation status for the project

        Shows whether Cognite Functions are inactive, requested or activated. Functions must be activated before any function can be deployed or called.

        \b
        Example:
          cdf api functions status
        """
        client = EnvironmentVariables.create_from_environment().get_client()
        cmd = FunctionsAPICommand()
        cmd.run(lambda: cmd.status(client))


class InstancesApp(typer.Typer):
    def __init__(self, *args: Any, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)
        self.callback(invoke_without_command=True)(self.main)
        self.command()(self.list)

    @staticmethod
    def main(ctx: typer.Context) -> None:
        """Commands to work with data modeling instances"""
        print_help_if_no_subcommand(ctx)

    @staticmethod
    def list(
        view: str = typer.Option(
            "cdf_cdm:CogniteDescribable/v1",
            "--view",
            "-v",
            help="The properties to get for each instance, given as 'space:externalId/version'. ",
        ),
        filter: str | None = typer.Option(
            None,
            "--filter",
            "-f",
            help="A YAML/JSON filter expression to filter the instances.",
        ),
        limit: int = typer.Option(
            DEFAULT_LIST_LIMIT,
            "--limit",
            "-l",
            help="Maximum number of instances to return.",
            max=1000,
        ),
        instance_type: InstanceTypeEnum = typer.Option(
            InstanceTypeEnum.node,
            "--instance-type",
            "-t",
            help="Type of instances to list. Can be 'node' or 'edge'.",
            case_sensitive=False,
        ),
    ) -> None:
        """List instances in CDF"""
        client = EnvironmentVariables.create_from_environment().get_client()
        cmd = InstancesAPICommand()
        cmd.run(lambda: cmd.list(client, view=view, filter=filter, limit=limit, instance_type=instance_type.value))


class RawApp(typer.Typer):
    def __init__(self, *args: Any, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)
        self.callback(invoke_without_command=True)(self.main)
        self.add_typer(RawDatabaseApp(*args, **kwargs), name="databases")
        self.add_typer(RawTablesApp(*args, **kwargs), name="tables")
        self.add_typer(RawRowsApp(*args, **kwargs), name="rows")

    @staticmethod
    def main(ctx: typer.Context) -> None:
        """Commands to work with CDF RAW

        \b
        Examples:
          cdf api raw databases list
          cdf api raw tables list my_database
          cdf api raw rows list my_database my_table
          cdf api raw rows retrieve my_database my_table my_row_key
        """
        print_help_if_no_subcommand(ctx)


RAW_DATABASE_LIMIT_OPTION = typer.Option(
    DEFAULT_LIST_LIMIT,
    "--limit",
    "-l",
    help="Maximum number of databases to return.",
    min=1,
    max=1000,
)


class RawDatabaseApp(typer.Typer):
    def __init__(self, *args: Any, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)
        self.callback(invoke_without_command=True)(self.main)
        self.command()(self.list)

    @staticmethod
    def main(ctx: typer.Context, limit: int = RAW_DATABASE_LIMIT_OPTION) -> None:
        """Commands to work with RAW databases

        Running `cdf api raw database` without a subcommand is the same as `cdf api raw database list`.

        \b
        Examples:
          cdf api raw databases
          cdf api raw databases list --limit 100
        """
        if ctx.invoked_subcommand is None:
            RawDatabaseApp.list(limit=limit)
        elif ctx.get_parameter_source("limit") is not ParameterSource.DEFAULT:
            raise typer.BadParameter(
                f"--limit must be given after the subcommand, e.g. `cdf api raw databases {ctx.invoked_subcommand} --limit {limit}`.",
                param_hint="--limit",
            )

    @staticmethod
    def list(limit: int = RAW_DATABASE_LIMIT_OPTION) -> None:
        """List RAW databases

        Prints the RAW databases in the project as returned by CDF.

        \b
        Examples:
          List the first 25 databases:
          cdf api raw databases list

        \b
          List up to 1000 databases:
          cdf api raw databases list --limit 1000
        """
        client = EnvironmentVariables.create_from_environment().get_client()
        cmd = RawCommand()
        cmd.run(lambda: cmd.list_databases(client, limit=limit))


class RawTablesApp(typer.Typer):
    def __init__(self, *args: Any, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)
        self.callback(invoke_without_command=True)(self.main)
        self.command()(self.list)

    @staticmethod
    def main(ctx: typer.Context) -> None:
        """Commands to work with RAW tables

        \b
        Examples:
          cdf api raw tables list my_database
        """
        print_help_if_no_subcommand(ctx)

    @staticmethod
    def list(
        db_name: str = typer.Argument(..., help="Name of the database to list tables from."),
        limit: int = typer.Option(
            DEFAULT_LIST_LIMIT,
            "--limit",
            "-l",
            help="Maximum number of tables to return.",
            min=1,
            max=1000,
        ),
    ) -> None:
        """List the tables in a RAW database

        Prints the tables in the database as returned by CDF.

        \b
        Examples:
          List the first 25 tables in a database:
          cdf api raw tables list my_database

        \b
          List up to 1000 tables:
          cdf api raw tables list my_database --limit 1000
        """
        client = EnvironmentVariables.create_from_environment().get_client()
        cmd = RawCommand()
        cmd.run(lambda: cmd.list_tables(client, db_name=db_name, limit=limit))


class RawRowsApp(typer.Typer):
    def __init__(self, *args: Any, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)
        self.callback(invoke_without_command=True)(self.main)
        self.command()(self.list)
        self.command()(self.retrieve)

    @staticmethod
    def main(ctx: typer.Context) -> None:
        """Commands to work with RAW rows

        \b
        Examples:
          cdf api raw rows list my_database my_table
          cdf api raw rows retrieve my_database my_table my_row_key
        """
        print_help_if_no_subcommand(ctx)

    @staticmethod
    def list(
        db_name: str = typer.Argument(..., help="Name of the database that contains the table."),
        table_name: str = typer.Argument(..., help="Name of the table to list rows from."),
        limit: int = typer.Option(
            DEFAULT_LIST_LIMIT,
            "--limit",
            "-l",
            help="Maximum number of rows to return.",
            min=1,
            max=10_000,
        ),
        columns: builtins.list[str] | None = typer.Option(
            None,
            "--columns",
            "-c",
            help="Column to return. Repeat the option to return several columns. Omit to return every column.",
        ),
        min_last_updated_time: int | None = typer.Option(
            None,
            "--min-last-updated-time",
            help="Only return rows updated after this time (exclusive), in epoch milliseconds.",
            min=0,
        ),
        max_last_updated_time: int | None = typer.Option(
            None,
            "--max-last-updated-time",
            help="Only return rows updated at or before this time (inclusive), in epoch milliseconds.",
            min=0,
        ),
    ) -> None:
        """List the rows in a RAW table

        Prints the rows in the table as returned by CDF. Use `retrieve` to look at a single row.

        \b
        Examples:
          List the first 25 rows in a table:
          cdf api raw rows list my_database my_table

        \b
          List up to 1000 rows with only two columns:
          cdf api raw rows list my_database my_table --limit 1000 -c name -c value

        \b
          List rows updated after a given time:
          cdf api raw rows list my_database my_table --min-last-updated-time 1735689600000
        """
        client = EnvironmentVariables.create_from_environment().get_client()
        cmd = RawCommand()
        cmd.run(
            lambda: cmd.list_rows(
                client,
                db_name=db_name,
                table_name=table_name,
                limit=limit,
                columns=columns,
                min_last_updated_time=min_last_updated_time,
                max_last_updated_time=max_last_updated_time,
            )
        )

    @staticmethod
    def retrieve(
        db_name: str = typer.Argument(..., help="Name of the database that contains the table."),
        table_name: str = typer.Argument(..., help="Name of the table that contains the row."),
        row_key: str = typer.Argument(..., help="Key of the row to retrieve."),
    ) -> None:
        """Retrieve a single row from a RAW table

        Prints the row as returned by CDF. The command fails if the row does not exist.

        \b
        Example:
          cdf api raw rows retrieve my_database my_table my_row_key
        """
        client = EnvironmentVariables.create_from_environment().get_client()
        cmd = RawCommand()
        cmd.run(lambda: cmd.retrieve_row(client, db_name=db_name, table_name=table_name, row_key=row_key))
