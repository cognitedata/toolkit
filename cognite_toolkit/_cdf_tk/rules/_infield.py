from collections.abc import Iterable
from pathlib import Path

from pydantic.alias_generators import to_camel

from cognite_toolkit._cdf_tk.client.http_client import ToolkitAPIError
from cognite_toolkit._cdf_tk.client.identifiers import ViewId
from cognite_toolkit._cdf_tk.client.resource_classes.data_modeling._view import ViewResponse
from cognite_toolkit._cdf_tk.client.resource_classes.infield import InFieldCDMLocationConfigRequest
from cognite_toolkit._cdf_tk.data_classes._insights import Insight, InternalValidatorException
from cognite_toolkit._cdf_tk.data_classes._types import AbsoluteFilePath
from cognite_toolkit._cdf_tk.resource_ios import InFieldCDMLocationConfigIO
from cognite_toolkit._cdf_tk.rule_registry import ErrorRule
from cognite_toolkit._cdf_tk.rules._base import RuleSetStatus, ToolkitRuleSet, ValidationInput, with_position
from cognite_toolkit._cdf_tk.utils import humanize_collection
from cognite_toolkit._cdf_tk.yaml_classes import InFieldCDMLocationConfigYAML
from cognite_toolkit._cdf_tk.yaml_classes.infield_cdm_location_config import INFIELD_CDM_CARD_VIEW_ATTRS
from cognite_toolkit._cdf_tk.yaml_classes.view_field_definitions import ViewReference

_LEGACY_APP_INSTANCE_SPACE = ErrorRule(
    code="INVALID-VALUE",
    resource_types=("InField location config",),
    context="Build with CDF",
    reported_when="`dataStorage.appInstanceSpace` is already used by legacy InField (`APM_Config`).",
)
_INVALID_CARD_VIEW = ErrorRule(
    code="INVALID-REFERENCED-RESOURCE",
    resource_types=("InField location config",),
    context="Build with CDF",
    reported_when="A view used by a card is missing required properties.",
)
_MISSING_VIEW_PROPERTY = ErrorRule(
    code="MISSING-REFERENCED-PROPERTY",
    resource_types=("InField location config",),
    context="Build with CDF",
    reported_when="A field configuration references properties that the view doesn't have.",
)

_REQUIRED_PROPERTIES: dict[str, frozenset[str]] = {
    "assetActivitiesCardView": frozenset(
        {"sourceId", "name", "status", "type", "mainAsset", "scheduledEndTime", "scheduledStartTime"}
    ),
    "assetNotificationsCardView": frozenset(
        {"name", "sourceId", "type", "status", "description", "asset", "sourceCreatedTime", "priority"}
    ),
    "assetDocumentsCardView": frozenset({"assets", "mimeType", "name"}),
}

# (source_path, card_key, view_id, required properties)
_CardViewRef = tuple[Path, str, ViewId, frozenset[str]]
# (source_path, config_key, view_id, configured field keys)
_FieldConfigRef = tuple[Path, str, ViewId, frozenset[str]]
_DEFAULT_ASSET_VIEW_ID = ViewId(space="cdf_cdm", external_id="CogniteAsset", version="v1")


class InFieldCDMRuleSet(ToolkitRuleSet):
    RESOURCE_TYPES = frozenset({InFieldCDMLocationConfigIO.as_resource_type()})
    CONTEXT = frozenset({"local"})
    DISPLAY_NAME = "Infield config"

    def get_status(self, data: ValidationInput) -> RuleSetStatus:
        if not self.client:
            return RuleSetStatus(
                code="reduced",
                message=(
                    "InField CDM view property validation requires a client. "
                    "Provide client credentials to validate card views and field configs against CDF."
                ),
            )
        return RuleSetStatus(
            code="ready",
            message="Will validate InField CDM location configurations.",
        )

    def validate(self, data: ValidationInput) -> Iterable[Insight | InternalValidatorException]:
        if self.client is None:
            return
        card_view_refs: list[_CardViewRef] = []
        field_config_refs: list[_FieldConfigRef] = []
        app_instance_space_refs: list[tuple[Path, str]] = []

        crud = InFieldCDMLocationConfigIO(self.client)
        for resource, validatable in data.get_refs_and_resource_of_type(crud):
            if not isinstance(resource.source, Path):
                continue
            card_refs, field_refs = self._collect_refs(resource.source, validatable.request)
            card_view_refs.extend(card_refs)
            field_config_refs.extend(field_refs)
            data_storage = validatable.request.data_storage
            if data_storage and data_storage.app_instance_space:
                app_instance_space_refs.append((resource.source, data_storage.app_instance_space))

        if app_instance_space_refs:
            try:
                legacy_instance_spaces = crud.legacy_instance_spaces
            except ToolkitAPIError as error:
                yield InternalValidatorException(
                    message=f"Failed to retrieve legacy InField (APM_Config) instance spaces: {error}",
                    source=self.DISPLAY_NAME,
                )
            else:
                yield from self._check_legacy_app_instance_spaces(app_instance_space_refs, legacy_instance_spaces)

        if not card_view_refs and not field_config_refs:
            return

        unique_view_ids = list({ref[2] for ref in card_view_refs} | {ref[2] for ref in field_config_refs})
        retrieved = self.client.views.retrieve(unique_view_ids, include_inherited_properties=True)
        views_by_id: dict[ViewId, ViewResponse] = {v.as_id(): v for v in retrieved}

        for source_path, card_key, view_id, required in card_view_refs:
            yield from self._check_required_properties(source_path, card_key, view_id, required, views_by_id)

        for source_path, config_key, view_id, field_keys in field_config_refs:
            yield from self._check_field_config_keys(source_path, config_key, view_id, field_keys, views_by_id)

    @staticmethod
    def _asset_view_id_for_card_config(config: InFieldCDMLocationConfigYAML) -> ViewId:
        if config.view_mappings and config.view_mappings.asset is not None:
            return config.view_mappings.asset.as_id()
        return _DEFAULT_ASSET_VIEW_ID

    @staticmethod
    def _collect_refs(
        source_path: Path,
        request: InFieldCDMLocationConfigRequest,
    ) -> tuple[list[_CardViewRef], list[_FieldConfigRef]]:
        config = InFieldCDMLocationConfigYAML.model_validate(
            request.dump(context="toolkit", exclude={"instance_type", "existing_version"})
        )

        card_refs: list[_CardViewRef] = []
        field_refs: list[_FieldConfigRef] = []

        if config.data_exploration_config:
            for attr in INFIELD_CDM_CARD_VIEW_ATTRS:
                card_key = to_camel(attr)
                mapping: ViewReference | None = getattr(config.data_exploration_config, attr, None)
                if mapping is None:
                    continue
                view_id = mapping.as_id()
                required = _REQUIRED_PROPERTIES[card_key]
                card_refs.append((source_path, card_key, view_id, required))

            if card_config := config.data_exploration_config.asset_properties_card_config:
                field_refs.append(
                    (
                        source_path,
                        "assetPropertiesCardConfig",
                        InFieldCDMRuleSet._asset_view_id_for_card_config(config),
                        frozenset(card_config.keys()),
                    )
                )

        if config.view_mappings and config.view_mappings.observation:
            for observation_config in config.view_mappings.observation:
                if not observation_config.fields_config:
                    continue
                field_refs.append(
                    (
                        source_path,
                        "observation.fieldsConfig",
                        observation_config.view.as_id(),
                        frozenset(observation_config.fields_config.keys()),
                    )
                )

        return card_refs, field_refs

    @staticmethod
    def _check_legacy_app_instance_spaces(
        app_instance_space_refs: list[tuple[Path, str]], legacy_instance_spaces: set[str]
    ) -> Iterable[Insight]:
        for source_path, app_instance_space in app_instance_space_refs:
            if app_instance_space not in legacy_instance_spaces:
                continue
            yield with_position(
                _LEGACY_APP_INSTANCE_SPACE.create(
                    message=(
                        f"The appInstanceSpace {app_instance_space!r} is already used by legacy InField (APM_Config). "
                        "Writing InField on CDM data to it will corrupt the data in legacy InField, "
                        "and the location config will not be deployed."
                    ),
                    fix="Use a new instance space for dataStorage.appInstanceSpace.",
                    source_file=source_path,
                ),
                keys=["appInstanceSpace"],
            )

    def _check_required_properties(
        self,
        source_path: AbsoluteFilePath,
        card_key: str,
        view_id: ViewId,
        required: frozenset[str],
        views_by_id: dict[ViewId, ViewResponse],
    ) -> Iterable[Insight]:
        view = views_by_id.get(view_id)
        if view is None:
            return

        missing = required - set(view.properties.keys())
        if missing:
            quoted_missing = humanize_collection([f"{property_name!r}" for property_name in missing])
            yield with_position(
                _INVALID_CARD_VIEW.create(
                    message=(
                        f"View {view_id!s} used as {card_key!r} is missing required properties: {quoted_missing}."
                    ),
                    fix=f"Ensure the view has these properties: {quoted_missing}.",
                    source_file=source_path,
                ),
                keys=[card_key],
            )

    def _check_field_config_keys(
        self,
        source_path: AbsoluteFilePath,
        config_key: str,
        view_id: ViewId,
        field_keys: frozenset[str],
        views_by_id: dict[ViewId, ViewResponse],
    ) -> Iterable[Insight]:
        view = views_by_id.get(view_id)
        if view is None:
            return

        unknown = field_keys - set(view.properties.keys())
        if unknown:
            quoted_unknown = humanize_collection([f"{property_name!r}" for property_name in unknown])
            yield with_position(
                _MISSING_VIEW_PROPERTY.create(
                    message=(f"View {view_id!s} used for {config_key!r} does not have properties: {quoted_unknown}."),
                    fix=f"Use property names that exist on the view: {quoted_unknown}.",
                    source_file=source_path,
                ),
                keys=[*(unknown if len(unknown) == 1 else ()), config_key.rsplit(".", maxsplit=1)[-1]],
            )
