import difflib
import subprocess
import types
import typing
from dataclasses import dataclass
from dataclasses import field as dataclass_field
from pathlib import Path
from typing import Annotated, Any, Literal

import questionary
import typer
from pydantic import BaseModel
from pydantic.fields import FieldInfo
from questionary import Choice
from rich import print

from cognite_toolkit._cdf_tk.commands import BuildV2Command
from cognite_toolkit._cdf_tk.commands._base import ToolkitCommand
from cognite_toolkit._cdf_tk.commands.functions import ScaffoldDef
from cognite_toolkit._cdf_tk.commands.functions import get_scaffolds as _fn_scaffolds
from cognite_toolkit._cdf_tk.exceptions import ToolkitValueError
from cognite_toolkit._cdf_tk.resource_ios import RESOURCE_IO_LIST, ResourceIO
from cognite_toolkit._cdf_tk.utils.collection import humanize_collection
from cognite_toolkit._cdf_tk.utils.file import validate_safe_path, yaml_safe_dump

# Scaffold variants keyed by CRUD kind (casefold). Each entry is a list of
# ScaffoldDef variants the user can choose from after the YAML is created.
# To add scaffolds for a new resource type, add a get_scaffolds() in its
# command module and merge it here.
_ALL_SCAFFOLDS: dict[str, list[ScaffoldDef]] = {**_fn_scaffolds()}

# Nesting levels expanded in templates; also stops recursive models such as filters.
_MAX_TEMPLATE_DEPTH = 4
# Attributes of Pydantic/annotated-types constraint metadata, rendered in template comments.
_CONSTRAINT_LABELS = (
    ("pattern", "Pattern"),
    ("min_length", "Min length"),
    ("max_length", "Max length"),
    ("ge", "Min"),
    ("gt", "Greater than"),
    ("le", "Max"),
    ("lt", "Less than"),
)


@dataclass
class TemplateOptions:
    """Options for rendering resource YAML templates. The variant sets are filled in while rendering."""

    variants: frozenset[str] = frozenset()
    used_variants: set[str] = dataclass_field(default_factory=set)
    available_variants: set[str] = dataclass_field(default_factory=set)


class ResourcesCommand(ToolkitCommand):
    @staticmethod
    def _qualified_name(crud: type[ResourceIO]) -> str:
        return f"{crud.folder_name}.{crud.kind}"

    @classmethod
    def _unique_cruds(cls) -> list[type[ResourceIO]]:
        """Deduplicate and sort RESOURCE_CRUD_LIST by folder_name.kind."""
        return sorted(
            {(c.folder_name, c.kind): c for c in RESOURCE_IO_LIST}.values(),
            key=cls._qualified_name,
        )

    def _resolve_kinds(self, kinds: list[str] | None) -> list[type[ResourceIO]]:
        """
        Resolve kinds from list of strings or do an interactive selection.
        Accepts both plain kind names (e.g. 'Space') and qualified names (e.g. 'data_modeling.Space').
        """
        unique_cruds = self._unique_cruds()

        if not kinds:
            choices = [Choice(title=self._qualified_name(crud), value=crud) for crud in unique_cruds]

            selected = questionary.select("Select resource type:", choices=choices).unsafe_ask()
            if not selected:
                print("[red]No resource type selected. Aborting...[/red]")
                raise typer.Exit()
            return [selected]

        by_qualified = {self._qualified_name(crud).casefold(): crud for crud in unique_cruds}
        by_kind: dict[str, list[type[ResourceIO]]] = {}
        for crud in unique_cruds:
            by_kind.setdefault(crud.kind.casefold(), []).append(crud)

        resolved_cruds = []
        for kind in kinds:
            kind_lower = kind.casefold()

            if kind_lower in by_qualified:
                resolved_cruds.append(by_qualified[kind_lower])
                continue

            if kind_lower in by_kind:
                matches = by_kind[kind_lower]
                if len(matches) == 1:
                    resolved_cruds.append(matches[0])
                    continue
                qualified_names = sorted(self._qualified_name(m) for m in matches)
                print(
                    f"[red]Ambiguous resource type '{kind}'. "
                    f"Did you mean: {humanize_collection(qualified_names)}?[/red]"
                )
                raise typer.Exit(code=1)

            all_names = list(by_qualified.keys()) + [k for k, v in by_kind.items() if len(v) == 1]
            close = difflib.get_close_matches(kind_lower, all_names)
            if close:
                match = close[0]
                if match in by_qualified:
                    suggestion = self._qualified_name(by_qualified[match])
                else:
                    suggestion = by_kind[match][0].kind
                print(f"[red]Unknown resource type '{kind}'. Did you mean '{suggestion}'?[/red]")
            else:
                available = sorted(self._qualified_name(c) for c in unique_cruds)
                print(f"[red]Unknown resource type '{kind}'. Available types: {humanize_collection(available)}[/red]")
            raise typer.Exit(code=1)

        return resolved_cruds

    @classmethod
    def _models_in_annotation(cls, annotation: Any) -> list[type[BaseModel]]:
        """Return the BaseModel types in an annotation, in order, looking through Optional, list, dict and unions."""
        if isinstance(annotation, type) and issubclass(annotation, BaseModel):
            return [annotation]
        models: list[type[BaseModel]] = []
        for argument in typing.get_args(annotation):
            models.extend(model for model in cls._models_in_annotation(argument) if model not in models)
        return models

    @classmethod
    def _resolve_model_fields(cls, yaml_cls: Any) -> dict[str, FieldInfo]:
        """Return model_fields for a BaseModel, or the first BaseModel member of an
        Annotated union (e.g. Annotated[Union[A, B], Field(discriminator=...)])."""
        if models := cls._models_in_annotation(yaml_cls):
            return models[0].model_fields
        raise TypeError(f"Cannot extract model fields from {yaml_cls!r}")

    @staticmethod
    def _container_kind(annotation: Any) -> Literal["list", "dict"] | None:
        """Whether the (possibly Optional) annotation is a list or dict of values."""
        candidates = [argument for argument in typing.get_args(annotation) if argument is not type(None)]
        if typing.get_origin(annotation) not in (typing.Union, types.UnionType) or not candidates:
            candidates = [annotation]
        origin = typing.get_origin(candidates[0])
        if origin in (list, tuple, set):
            return "list"
        if origin is dict:
            return "dict"
        return None

    @classmethod
    def _literal_values(cls, annotation: Any) -> list[Any]:
        if typing.get_origin(annotation) is Literal:
            return list(typing.get_args(annotation))
        return [value for argument in typing.get_args(annotation) for value in cls._literal_values(argument)]

    @classmethod
    def _discriminator(cls, annotation: Any) -> str | None:
        """Return the discriminator of a union, looking through Annotated, Optional, list and dict."""
        if typing.get_origin(annotation) is Annotated:
            for metadata in annotation.__metadata__:
                if isinstance(metadata, FieldInfo) and isinstance(metadata.discriminator, str):
                    return metadata.discriminator
        for argument in typing.get_args(annotation):
            if (discriminator := cls._discriminator(argument)) is not None:
                return discriminator
        return None

    @classmethod
    def _discriminator_values(cls, model: type[BaseModel], discriminator: str) -> tuple[str, list[str]] | None:
        """Return the YAML key and allowed values of the discriminator field in a union variant."""
        for name, model_field in model.model_fields.items():
            if discriminator in (name, model_field.alias):
                values = [str(value) for value in cls._literal_values(model_field.annotation)]
                return (model_field.alias or name, values) if values else None
        return None

    @classmethod
    def _union_variants(cls, field: FieldInfo, models: list[type[BaseModel]]) -> list[tuple[str, list[str]]] | None:
        """Return the discriminator key and values of each union variant, or None if the union is not discriminated."""
        discriminator = field.discriminator if isinstance(field.discriminator, str) else None
        discriminator = discriminator or cls._discriminator(field.annotation)
        if discriminator is None:
            return None
        candidates = [cls._discriminator_values(model, discriminator) for model in models]
        variants = [candidate for candidate in candidates if candidate is not None]
        return variants if len(variants) == len(models) else None

    @classmethod
    def _select_variant(
        cls, field: FieldInfo, models: list[type[BaseModel]], options: TemplateOptions
    ) -> tuple[list[type[BaseModel]], frozenset[str]]:
        """Moves the variant matching a requested discriminator value first, so it is the one rendered.
        Also returns the requested values that matched it."""
        variants = cls._union_variants(field, models)
        if variants is None:
            return models, frozenset()
        for _, values in variants:
            options.available_variants.update(values)
        matches = [
            (model, matched)
            for model, (_, values) in zip(models, variants)
            if (matched := options.variants.intersection(values))
        ]
        if len(matches) > 1:
            conflicting = sorted(value for _, matched in matches for value in matched)
            raise ToolkitValueError(
                f"Variants {humanize_collection(conflicting)} are alternatives for the same field "
                f"({variants[0][0]}). Select only one of them."
            )
        if matches:
            model, matched = matches[0]
            return [model, *(other for other in models if other is not model)], matched
        return models, frozenset()

    @classmethod
    def _field_comment(
        cls, field: FieldInfo, include_required: bool = True, allowed_values: list[str] | None = None
    ) -> str:
        parts: list[str] = []
        if include_required and field.is_required():
            parts.append("(Required)")
        if field.description:
            parts.append(" ".join(field.description.split()))
        if allowed := allowed_values or cls._literal_values(field.annotation):
            parts.append(f"Allowed values: {', '.join(str(value) for value in allowed)}.")
        is_list = cls._container_kind(field.annotation) == "list"
        for constraint in field.metadata:
            for attribute, label in _CONSTRAINT_LABELS:
                if (value := getattr(constraint, attribute, None)) is not None:
                    if is_list:
                        label = label.replace("length", "items")
                    parts.append(f"{label}: {value}.")
        return f"# {' '.join(parts)}" if parts else ""

    @staticmethod
    def _with_comment(line: str, comment: str) -> str:
        return f"{line}  {comment}" if comment else line

    @classmethod
    def _yaml_lines(cls, name: str, value: Any, comment: str) -> list[str]:
        block_lines = yaml_safe_dump({name: value}, sort_keys=False).rstrip("\n").split("\n")
        block_lines[0] = cls._with_comment(block_lines[0], comment)
        return block_lines

    @classmethod
    def _nested_block_lines(
        cls, name: str, field: FieldInfo, comment: str, path: tuple[type[BaseModel], ...], options: TemplateOptions
    ) -> list[str] | None:
        """Renders a field whose type is a model (or list/dict of models) as an indented example block."""
        models = cls._models_in_annotation(field.annotation)
        matched_variants: frozenset[str] = frozenset()
        if len(models) > 1:
            models, matched_variants = cls._select_variant(field, models, options)
        if not models or len(path) > _MAX_TEMPLATE_DEPTH or models[0] in path:
            return None
        options.used_variants.update(matched_variants)
        model = models[0]
        discriminator: tuple[str, list[str]] | None = None
        if len(models) > 1 and (variants := cls._union_variants(field, models)):
            discriminator = (variants[0][0], [value for _, values in variants for value in values])
        elif len(models) > 1:
            shown = f"Shown: {model.__name__}. One of: {', '.join(other.__name__ for other in models)}."
            comment = f"{comment or '#'} {shown}"
        body = cls._render_model_fields(model.model_fields, {}, (*path, model), options, discriminator)

        container = cls._container_kind(field.annotation)
        lines = [cls._with_comment(f"{name}:", comment)]
        if container == "list" and body and not body[0].startswith("#"):
            lines.append(f"  - {body[0]}")
            lines.extend(f"    {line}" for line in body[1:])
        elif container == "list":
            lines.append("  - {}")
            lines.extend(f"    {line}" for line in body)
        elif container == "dict":
            lines.append("  <key>:")
            lines.extend(f"    {line}" for line in body)
        else:
            lines.extend(f"  {line}" for line in body)
        return lines

    @classmethod
    def _render_model_fields(
        cls,
        fields: dict[str, FieldInfo],
        overrides: dict[str, Any],
        path: tuple[type[BaseModel], ...],
        options: TemplateOptions,
        discriminator: tuple[str, list[str]] | None = None,
    ) -> list[str]:
        """Renders required fields, then fields with defaults, then commented-out optional fields.
        The discriminator (YAML key and values of all union variants) lists every variant on its field."""
        required_lines: list[str] = []
        default_lines: list[str] = []
        optional_lines: list[str] = []
        for field_name, field in fields.items():
            name = field.alias or field_name
            if name in overrides:
                comment = cls._field_comment(field, include_required=False)
                required_lines.extend(cls._yaml_lines(name, overrides[name], comment))
                continue
            allowed_values = discriminator[1] if discriminator and name == discriminator[0] else None
            comment = cls._field_comment(field, allowed_values=allowed_values)
            nested_lines = cls._nested_block_lines(name, field, comment, path, options)
            if field.is_required():
                required_lines.extend(nested_lines or cls._yaml_lines(name, f"<{name}>", comment))
            elif nested_lines:
                optional_lines.extend(f"# {line}" for line in nested_lines)
            elif (default := field.get_default(call_default_factory=True)) is not None:
                default_lines.extend(cls._yaml_lines(name, default, comment))
            else:
                optional_lines.append(cls._with_comment(f"# {name}:", comment))
        return [*required_lines, *default_lines, *optional_lines]

    def _get_resource_yaml_content(
        self,
        resource_crud: type[ResourceIO],
        overrides: dict[str, Any] | None = None,
        options: TemplateOptions | None = None,
    ) -> str:
        """
        Creates a new resource in the specified module using the resource_crud.yaml_cls.
        Each field is rendered with its default value and a comment describing it. Fields whose type is a
        model are expanded into example blocks; optional ones are commented out.

        Args:
            resource_crud: The CRUD class whose yaml_cls defines the fields.
            overrides: Optional dict of field name → value to substitute into the
                generated YAML instead of the placeholder/default.
            options: Rendering options; defaults to the first variant of each union.
        """
        lines = [
            f"# API docs: {resource_crud.doc_url()}",
            "# YAML reference: https://docs.cognite.com/cdf/deploy/cdf_toolkit/references/resource_library",
            "",
        ]
        model = self._models_in_annotation(resource_crud.yaml_cls)[0]
        body = self._render_model_fields(model.model_fields, overrides or {}, (model,), options or TemplateOptions())
        first_optional = next((index for index, line in enumerate(body) if line.startswith("#")), len(body))
        lines.extend(body[:first_optional])
        if first_optional < len(body):
            lines.append("")
            lines.append("# Optional fields (uncomment to use):")
            lines.extend(body[first_optional:])
        return "\n".join(lines) + "\n"

    @staticmethod
    def _resource_dir(resource_crud: type[ResourceIO], module_path: Path) -> Path:
        resource_dir = module_path / resource_crud.folder_name
        if resource_crud.sub_folder_name:
            resource_dir = resource_dir / resource_crud.sub_folder_name
        return resource_dir

    def schema(self, kind: str | None = None, variants: list[str] | None = None) -> None:
        """Prints the full commented YAML template for a kind, or the available kinds if none is given.

        Args:
            kind: The kind to print the template for.
            variants: Discriminator values selecting which alternative to render for unions,
                e.g. 'transformation' for a WorkflowVersion task. Unions without a match show their first variant.
        """
        if not kind:
            typer.echo("\n".join(self._qualified_name(crud) for crud in self._unique_cruds()))
            return
        crud = self._resolve_kinds([kind])[0]
        options = TemplateOptions(variants=frozenset(variants or []))
        template = self._get_resource_yaml_content(crud, options=options)
        if unmatched := options.variants - options.used_variants:
            available = sorted(options.available_variants)
            raise ToolkitValueError(
                f"Variant(s) {humanize_collection(sorted(unmatched))} did not match anything in {kind}. "
                f"Available variants: {humanize_collection(available) or 'none'}"
            )
        file_path = (self._resource_dir(crud, Path()) / f"<name>.{crud.kind}.yaml").as_posix()
        typer.echo(f"# File (relative to the module): {file_path}\n{template}", nl=False)

    def _create_resource_yaml_file(
        self,
        resource_crud: type[ResourceIO],
        module_path: Path,
        prefix: str | None = None,
        verbose: bool = False,
        prompt_external_id: bool = False,
    ) -> str:
        """
        Creates a new resource YAML file in the specified module using the resource_crud.yaml_cls.
        Returns the prefix used (which doubles as the external_id for follow-up scaffold steps).
        """
        resource_dir = self._resource_dir(resource_crud, module_path)

        if not resource_dir.exists():
            resource_dir.mkdir(parents=True, exist_ok=True)

        if prefix is not None:
            final_prefix = prefix
        elif prompt_external_id:
            final_prefix = questionary.text(
                f"Enter an externalId for the {resource_crud.kind}:",
                default=f"my_{resource_crud.kind}",
            ).unsafe_ask()
        else:
            final_prefix = f"my_{resource_crud.kind}"
        validate_safe_path(final_prefix)
        file_name = f"{final_prefix}.{resource_crud.kind}.yaml"
        file_path: Path = resource_dir / file_name

        if (
            file_path.exists()
            and not questionary.confirm(f"{file_path.name} file already exists. Overwrite?").unsafe_ask()
        ):
            print("[red]Skipping...[/red]")
            return final_prefix

        overrides: dict[str, Any] = {"externalId": final_prefix}
        model_fields = self._resolve_model_fields(resource_crud.yaml_cls)
        if "name" in model_fields:
            overrides["name"] = final_prefix
        owner = self._get_git_user()
        if owner and "owner" in model_fields:
            overrides["owner"] = owner
        yaml_content = self._get_resource_yaml_content(resource_crud, overrides=overrides)
        file_path.write_text(yaml_content)
        if verbose:
            print(
                f"[green]{resource_crud.kind} Resource YAML file created successfully at {file_path.as_posix()}[/green]"
            )
        else:
            print(f"[green]Created {file_path.as_posix()}[/green]")

        return final_prefix

    @staticmethod
    def _get_git_user() -> str | None:
        """Return 'Name <email>' from git config, or None if unavailable."""
        try:
            name = subprocess.check_output(["git", "config", "user.name"], text=True).strip()
            email = subprocess.check_output(["git", "config", "user.email"], text=True).strip()
        except (subprocess.CalledProcessError, FileNotFoundError):
            return None
        if name and email:
            return f"{name} <{email}>"
        return name or None

    @staticmethod
    def _pick_scaffold(variants: list[ScaffoldDef]) -> ScaffoldDef | None:
        """Prompt the user to pick a scaffold variant, or return the only one."""
        if len(variants) == 1:
            return variants[0]
        choices = [Choice(title=f"{v.label}  — {v.description}", value=v) for v in variants]
        return questionary.select("Select a variant:", choices=choices, default=choices[0]).unsafe_ask()

    def create(
        self,
        organization_dir: Path,
        module_name: str | None = None,
        kind: list[str] | None = None,
        prefix: str | None = None,
        verbose: bool = False,
    ) -> None:
        """
        create resource YAMLs.

        Args:
            organization_dir: The directory of the organization.
            module_name: The name of the module.
            kind: The kind(s) of resource to create.
            prefix: The prefix for the resource file.
            verbose: Whether to print verbose output.
        """
        module_source = BuildV2Command.select_module(
            organization_dir, module_name, operation="create into", allow_creation=True
        )

        for crud in self._resolve_kinds(kind):
            variants = _ALL_SCAFFOLDS.get(crud.kind.casefold())
            scaffold = self._pick_scaffold(variants) if variants else None
            external_id = self._create_resource_yaml_file(
                crud,
                module_source.path,
                prefix,
                verbose,
                prompt_external_id=scaffold is not None,
            )
            if scaffold:
                scaffold.run(module_source.path, external_id, self)
