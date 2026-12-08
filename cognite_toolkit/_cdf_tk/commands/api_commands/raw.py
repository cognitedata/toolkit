from rich.json import JSON

from cognite_toolkit._cdf_tk.client import ToolkitClient
from cognite_toolkit._cdf_tk.client.resource_classes.raw import RAWDatabaseResponse, RAWTableResponse
from cognite_toolkit._cdf_tk.commands._base import ToolkitCommand


class RawCommand(ToolkitCommand):
    """Commands for working with the CDF RAW API directly."""

    def list_databases(self, client: ToolkitClient, limit: int = 25) -> list[RAWDatabaseResponse]:
        """List RAW databases.

        Makes a single call to the list databases endpoint.

        Args:
            client: Toolkit client used to call CDF.
            limit: Maximum number of databases to return.

        Returns:
            The databases as returned by CDF.
        """
        databases = client.raw.databases.paginate(limit=limit).items
        client.console.print(JSON.from_data([database.dump() for database in databases]))
        return databases

    def list_tables(self, client: ToolkitClient, db_name: str, limit: int = 25) -> list[RAWTableResponse]:
        """List the tables in a RAW database.

        Makes a single call to the list tables endpoint.

        Args:
            client: Toolkit client used to call CDF.
            db_name: Name of the database to list tables from.
            limit: Maximum number of tables to return.

        Returns:
            The tables as returned by CDF.
        """
        tables = client.raw.tables.paginate(db_name=db_name, limit=limit).items
        client.console.print(JSON.from_data([table.dump() for table in tables]))
        return tables
