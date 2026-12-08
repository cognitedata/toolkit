from collections.abc import Callable, Sequence
from typing import TypeVar

from pydantic import JsonValue
from rich.json import JSON

from cognite_toolkit._cdf_tk.client import ToolkitClient
from cognite_toolkit._cdf_tk.client.http_client import ToolkitAPIError
from cognite_toolkit._cdf_tk.client.identifiers import ExternalId, ExtractorReleaseId
from cognite_toolkit._cdf_tk.client.resource_classes.extractor import (
    ExtractorReleaseResponse,
    ExtractorResponse,
    ExtractorSolutionResponse,
    ExtractorSourceSystemResponse,
)
from cognite_toolkit._cdf_tk.commands._base import ToolkitCommand
from cognite_toolkit._cdf_tk.exceptions import ToolkitMissingResourceError

T_Response = TypeVar(
    "T_Response",
    ExtractorResponse,
    ExtractorReleaseResponse,
    ExtractorSolutionResponse,
    ExtractorSourceSystemResponse,
)
T_Id = TypeVar("T_Id", ExternalId, ExtractorReleaseId)


class ExtractorsCommand(ToolkitCommand):
    """Commands for working with the CDF extractor catalog directly."""

    def list_extractors(self, client: ToolkitClient) -> list[ExtractorResponse]:
        """List the extractors in the catalog.

        Args:
            client: Toolkit client used to call CDF.

        Returns:
            The extractors as returned by CDF.
        """
        return self._print_items(client, client.extractors.list())

    def retrieve_extractors(self, client: ToolkitClient, external_ids: Sequence[str]) -> list[ExtractorResponse]:
        """Retrieve extractors by external ID.

        Args:
            client: Toolkit client used to call CDF.
            external_ids: External IDs of the extractors to retrieve.

        Returns:
            The extractors as returned by CDF.
        """
        ids = ExternalId.from_external_ids(external_ids)
        return self._retrieve(client, ids, client.extractors.retrieve, "Extractor")

    def list_releases(self, client: ToolkitClient, external_id: str) -> list[ExtractorReleaseResponse]:
        """List the releases of an extractor.

        Args:
            client: Toolkit client used to call CDF.
            external_id: External ID of the extractor to list releases for.

        Returns:
            The releases as returned by CDF.
        """
        return self._print_items(client, client.extractors.releases.list(extractor_external_id=external_id))

    def retrieve_releases(
        self, client: ToolkitClient, release_ids: Sequence[ExtractorReleaseId]
    ) -> list[ExtractorReleaseResponse]:
        """Retrieve extractor releases by extractor external ID and version.

        Args:
            client: Toolkit client used to call CDF.
            release_ids: The releases to retrieve.

        Returns:
            The releases as returned by CDF.
        """
        return self._retrieve(client, release_ids, client.extractors.releases.retrieve, "Extractor release")

    def list_solutions(self, client: ToolkitClient) -> list[ExtractorSolutionResponse]:
        """List the extractor solutions in the catalog.

        Args:
            client: Toolkit client used to call CDF.

        Returns:
            The solutions as returned by CDF.
        """
        return self._print_items(client, client.extractors.solutions.list())

    def retrieve_solutions(self, client: ToolkitClient, external_ids: Sequence[str]) -> list[ExtractorSolutionResponse]:
        """Retrieve extractor solutions by external ID.

        Args:
            client: Toolkit client used to call CDF.
            external_ids: External IDs of the solutions to retrieve.

        Returns:
            The solutions as returned by CDF.
        """
        ids = ExternalId.from_external_ids(external_ids)
        return self._retrieve(client, ids, client.extractors.solutions.retrieve, "Solution")

    def list_source_systems(self, client: ToolkitClient) -> list[ExtractorSourceSystemResponse]:
        """List the source systems in the catalog.

        Args:
            client: Toolkit client used to call CDF.

        Returns:
            The source systems as returned by CDF.
        """
        return self._print_items(client, client.extractors.source_systems.list())

    def retrieve_source_systems(
        self, client: ToolkitClient, external_ids: Sequence[str]
    ) -> list[ExtractorSourceSystemResponse]:
        """Retrieve source systems by external ID.

        Args:
            client: Toolkit client used to call CDF.
            external_ids: External IDs of the source systems to retrieve.

        Returns:
            The source systems as returned by CDF.
        """
        ids = ExternalId.from_external_ids(external_ids)
        return self._retrieve(client, ids, client.extractors.source_systems.retrieve, "Source system")

    def retrieve_schema(self, client: ToolkitClient, extractor: str, version: str) -> dict[str, JsonValue]:
        """Retrieve the configuration schema of an extractor release.

        Args:
            client: Toolkit client used to call CDF.
            extractor: External ID of the extractor.
            version: Version of the extractor release.

        Returns:
            The configuration schema as a JSON Schema document.
        """
        try:
            schema = client.extractors.schema(extractor, version)
        except ToolkitAPIError as e:
            if e.response:
                client.console.print(JSON.from_data(e.response.model_dump()))
            raise e.as_user_error()

        client.console.print(JSON.from_data(schema))
        return schema

    @staticmethod
    def _print_items(client: ToolkitClient, items: list[T_Response]) -> list[T_Response]:
        client.console.print(JSON.from_data([item.dump() for item in items]))
        return items

    @classmethod
    def _retrieve(
        cls,
        client: ToolkitClient,
        ids: Sequence[T_Id],
        retrieve: Callable[..., list[T_Response]],
        display_name: str,
    ) -> list[T_Response]:
        try:
            items = retrieve(ids, ignore_unknown_ids=True)
        except ToolkitAPIError as e:
            if e.response:
                client.console.print(JSON.from_data(e.response.model_dump()))
            raise e.as_user_error()
        found = {item.as_id() for item in items}
        if missing := [id_ for id_ in ids if id_ not in found]:
            raise ToolkitMissingResourceError(
                f"{display_name}(s) do not exist: {', '.join(str(id_) for id_ in missing)}."
            )
        return cls._print_items(client, items)
