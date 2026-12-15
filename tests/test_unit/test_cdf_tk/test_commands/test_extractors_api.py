from unittest.mock import MagicMock

import pytest

from cognite_toolkit._cdf_tk.client.identifiers import ExternalId, ExtractorReleaseId
from cognite_toolkit._cdf_tk.client.resource_classes.extractor import ExtractorReleaseResponse, ExtractorResponse
from cognite_toolkit._cdf_tk.commands.api_commands.extractors import ExtractorsCommand
from cognite_toolkit._cdf_tk.exceptions import ToolkitMissingResourceError


class TestExtractorsCommand:
    def test_list_releases(self) -> None:
        client = MagicMock()
        release = ExtractorReleaseResponse(external_id="ext", version="1.0.0", artifacts=[])
        client.extractors.releases.list.return_value = [release]
        cmd = ExtractorsCommand(skip_tracking=True, silent=True)

        assert cmd.list_releases(client, "ext") == [release]
        client.extractors.releases.list.assert_called_once_with(extractor_external_id="ext")

    def test_retrieve_releases(self) -> None:
        client = MagicMock()
        release = ExtractorReleaseResponse(external_id="ext", version="1.0.0", artifacts=[])
        client.extractors.releases.retrieve.return_value = [release]
        release_id = ExtractorReleaseId(external_id="ext", version="1.0.0")
        cmd = ExtractorsCommand(skip_tracking=True, silent=True)

        assert cmd.retrieve_releases(client, [release_id]) == [release]
        client.extractors.releases.retrieve.assert_called_once_with([release_id], ignore_unknown_ids=True)

    def test_retrieve_missing_extractor(self) -> None:
        client = MagicMock()
        client.extractors.retrieve.return_value = [
            ExtractorResponse(external_id="a", name="A", description="", type="global")
        ]
        cmd = ExtractorsCommand(skip_tracking=True, silent=True)

        with pytest.raises(ToolkitMissingResourceError, match="missing"):
            cmd.retrieve_extractors(client, ["a", "missing"])
        client.extractors.retrieve.assert_called_once_with(
            [ExternalId(external_id="a"), ExternalId(external_id="missing")], ignore_unknown_ids=True
        )
