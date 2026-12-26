"""Checked dataclass fields for the Wave Link protocol's JSON objects."""

from __future__ import annotations

import math
from collections.abc import Mapping
from dataclasses import MISSING, dataclass, field, fields
from functools import cache
from inspect import get_annotations
from types import UnionType
from typing import Any, Literal, NamedTuple, Self, get_args, get_origin

from ..messaging import JsonValue

# Extensions have no model-defined depth. Leave room for copying cached models
# and dispatching independent handler values on all supported Python versions.
_MAX_JSON_DEPTH = 64


class WaveLinkSchemaError(ValueError):
    """A value at the reported JSON path violates its model's contract."""


class _Member(NamedTuple):
    attribute: str
    key: str
    hint: Any
    required: bool


def _json(value: object, path: str, depth: int = 0) -> JsonValue:
    """Detach extension fields before they enter the typed cache."""
    if value is None or isinstance(value, (str, bool, int)):
        return value
    if isinstance(value, float) and math.isfinite(value):
        return value
    if depth >= _MAX_JSON_DEPTH:
        raise WaveLinkSchemaError(
            f"{path} exceeds JSON nesting limit {_MAX_JSON_DEPTH}"
        )
    if isinstance(value, list):
        return [_json(item, f"{path}[{i}]", depth + 1) for i, item in enumerate(value)]
    if isinstance(value, dict):
        return _object(value, path, depth + 1)
    raise WaveLinkSchemaError(f"{path} requires a finite JSON value")


def _object(value: object, path: str, depth: int = 0) -> dict[str, JsonValue]:
    if not isinstance(value, Mapping):
        raise WaveLinkSchemaError(f"{path} requires an object")
    result: dict[str, JsonValue] = {}
    for key, raw in value.items():
        if not isinstance(key, str):
            raise WaveLinkSchemaError(f"{path} requires string keys")
        result[key] = _json(raw, f"{path}.{key}", depth)
    return result


def _convert(
    hint: Any,
    value: object,
    path: str,
    mode: Literal["read", "construct", "write"],
) -> Any:
    """Follow a field's declared type through lists, models and scalar values."""
    if hint == JsonValue or hint is Any or hint is object:
        return _json(value, path)
    if get_origin(hint) is UnionType:
        options = get_args(hint)
        if value is None and type(None) in options:
            return None
        if len(options) == 2 and type(None) in options:
            hint = next(option for option in options if option is not type(None))
        elif type(value) in options:
            hint = type(value)
        else:
            raise WaveLinkSchemaError(f"{path} requires {hint}")

    if get_origin(hint) is list:
        if not isinstance(value, list):
            raise WaveLinkSchemaError(f"{path} requires a list")
        element = get_args(hint)[0]
        return [
            _convert(element, item, f"{path}[{i}]", mode)
            for i, item in enumerate(value)
        ]
    if get_origin(hint) is dict:
        if not isinstance(value, Mapping):
            raise WaveLinkSchemaError(f"{path} requires an object")
        key_type, item_type = get_args(hint)
        converted = {}
        for key, item in value.items():
            if not isinstance(key, str):
                raise WaveLinkSchemaError(f"{path} requires string keys")
            _convert(key_type, key, f"{path}.<key>", mode)
            converted[key] = _convert(item_type, item, f"{path}.{key}", mode)
        return converted
    if get_origin(hint) is Literal:
        if not isinstance(value, str) or value not in get_args(hint):
            raise WaveLinkSchemaError(f"{path} requires one of {get_args(hint)}")
        return value
    if not isinstance(hint, type):
        raise WaveLinkSchemaError(f"{path} has unsupported field type {hint}")
    if issubclass(hint, JsonModel):
        if mode == "read":
            if not isinstance(value, Mapping):
                raise WaveLinkSchemaError(f"{path} requires an object")
            return hint.from_dict(value, path=path)
        if isinstance(value, hint):
            return value.to_dict(path=path) if mode == "write" else value
    elif hint is float:
        if isinstance(value, (float, int)) and not isinstance(value, bool):
            try:
                number = float(value)
            except OverflowError as exc:
                raise WaveLinkSchemaError(f"{path} exceeds numeric range") from exc
            if math.isfinite(number):
                return number
    elif type(value) is hint:
        return value
    raise WaveLinkSchemaError(f"{path} requires {hint.__name__}")


@dataclass(slots=True)
class JsonModel:
    """Typed Wave Link value with detached extras of up to 64 nested containers."""

    extra: dict[str, JsonValue] = field(default_factory=dict, kw_only=True, repr=False)

    @classmethod
    @cache
    def _members(cls) -> tuple[_Member, ...]:
        # Evaluate only model annotations. Keep the recursive JsonValue alias intact.
        hints: dict[str, Any] = {}
        for base in reversed(cls.__mro__):
            hints.update(get_annotations(base, eval_str=True))
        members = []
        for item in fields(cls):
            if item.name == "extra" or item.metadata.get("json_ignore"):
                continue
            first, *rest = item.name.split("_")
            key = first + "".join(word.capitalize() for word in rest)
            members.append(
                _Member(
                    item.name,
                    item.metadata.get("json_name", key),
                    hints[item.name],
                    item.default is MISSING and item.default_factory is MISSING,
                )
            )
        return tuple(members)

    def __post_init__(self) -> None:
        for member in self._members():
            value = getattr(self, member.attribute)
            checked = _convert(member.hint, value, member.key, "construct")
            setattr(self, member.attribute, checked)
        self.extra = _object(self.extra, "extra")
        self._validate_model()

    def _validate_model(self) -> None:
        """Check model-specific constraints across fields."""

    @classmethod
    def from_dict(cls, value: Mapping[str, Any], *, path: str = "") -> Self:
        """Read a decoded JSON object and attach field paths to validation errors."""
        location = path or cls.__name__
        if not isinstance(value, Mapping):
            raise WaveLinkSchemaError(f"{location} requires an object")
        unused = dict(value)
        kwargs: dict[str, Any] = {}
        for member in cls._members():
            target = f"{location}.{member.key}"
            if member.key in unused:
                kwargs[member.attribute] = _convert(
                    member.hint, unused.pop(member.key), target, "read"
                )
            elif member.required:
                raise WaveLinkSchemaError(f"missing required field {target}")
        return cls(**kwargs, extra=unused)

    def to_dict(self, *, path: str = "") -> dict[str, JsonValue]:
        """Validate mutable fields again and emit the non-null wire values."""
        location = path or type(self).__name__
        data = _object(self.extra, location)
        for member in self._members():
            target = f"{location}.{member.key}"
            if member.key in data:
                raise WaveLinkSchemaError(f"{target} cannot be supplied via extra")
            value = _convert(
                member.hint, getattr(self, member.attribute), target, "write"
            )
            if value is not None:
                data[member.key] = value
        self._validate_model()
        return data
