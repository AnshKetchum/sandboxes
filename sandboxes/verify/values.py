"""Strictly typed cross-language value union (`TypedValue`) for `/v1/invoke`.

Every value crossing between `verifier` and a language worker is serialized by exact
primitive/container type (rejecting custom subclasses like `AlwaysEqual` chameleons).
Non-finite floats (`NaN`, `Inf`, `-Inf`) serialize identically to workers as `StrValue`.
"""

from __future__ import annotations

import base64
import math
from typing import Annotated, Literal, Union

from pydantic import BaseModel, Field

from .spec import ProtocolError, STRICT_CONFIG


class NullValue(BaseModel):
    model_config = STRICT_CONFIG
    kind: Literal["null"] = "null"


class BoolValue(BaseModel):
    model_config = STRICT_CONFIG
    kind: Literal["bool"] = "bool"
    value: bool


class IntValue(BaseModel):
    model_config = STRICT_CONFIG
    kind: Literal["int"] = "int"
    value: int


class FloatValue(BaseModel):
    model_config = STRICT_CONFIG
    kind: Literal["float"] = "float"
    value: float


class StrValue(BaseModel):
    model_config = STRICT_CONFIG
    kind: Literal["str"] = "str"
    value: str


class BytesValue(BaseModel):
    model_config = STRICT_CONFIG
    kind: Literal["bytes"] = "bytes"
    b64: str


class ExceptionValue(BaseModel):
    model_config = STRICT_CONFIG
    kind: Literal["exception"] = "exception"
    exc_type: str
    message: str


class HandleRef(BaseModel):
    model_config = STRICT_CONFIG
    kind: Literal["handle"] = "handle"
    handle_id: str
    type_name: str = "object"


HandleValue = HandleRef


class ListValue(BaseModel):
    model_config = STRICT_CONFIG
    kind: Literal["list"] = "list"
    items: list["TypedValue"]


class MapEntry(BaseModel):
    model_config = STRICT_CONFIG
    key: str
    value: "TypedValue"


class MapValue(BaseModel):
    model_config = STRICT_CONFIG
    kind: Literal["map"] = "map"
    entries: list[MapEntry]


TypedValue = Annotated[
    Union[
        NullValue, BoolValue, IntValue, FloatValue, StrValue, BytesValue,
        ListValue, MapValue, ExceptionValue, HandleRef,
    ],
    Field(discriminator="kind"),
]

ListValue.model_rebuild()
MapEntry.model_rebuild()
MapValue.model_rebuild()

_TYPED_VALUE_CLASSES = (
    NullValue, BoolValue, IntValue, FloatValue, StrValue, BytesValue,
    ListValue, MapValue, ExceptionValue, HandleRef,
)


def to_typed_value(obj: object) -> TypedValue:
    """Convert an exact Python primitive/container into a strict `TypedValue`."""
    if isinstance(obj, _TYPED_VALUE_CLASSES):
        return obj
    exact = type(obj)
    if obj is None:
        return NullValue()
    if exact is bool:
        return BoolValue(value=obj)
    if exact is int:
        return IntValue(value=obj)
    if exact is float:
        if math.isnan(obj) or math.isinf(obj):
            return StrValue(value=repr(obj))
        return FloatValue(value=obj)
    if exact is str:
        return StrValue(value=obj)
    if exact in (bytes, bytearray):
        return BytesValue(b64=base64.b64encode(bytes(obj)).decode("ascii"))
    if exact in (list, tuple):
        return ListValue(items=[to_typed_value(item) for item in obj])
    if exact is dict:
        entries: list[MapEntry] = []
        for key, val in obj.items():
            if type(key) is not str:
                raise ProtocolError(f"MapValue keys must be exact str, got {type(key).__name__}")
            entries.append(MapEntry(key=key, value=to_typed_value(val)))
        return MapValue(entries=entries)
    raise ProtocolError(f"Unsupported value type for TypedValue: {exact.__name__}")


def from_typed_value(val: TypedValue) -> object:
    """Convert a strict `TypedValue` back into a plain Python value (Handles/Exceptions stay typed)."""
    if isinstance(val, NullValue):
        return None
    if isinstance(val, (BoolValue, IntValue, FloatValue, StrValue)):
        return val.value
    if isinstance(val, BytesValue):
        return base64.b64decode(val.b64.encode("ascii"))
    if isinstance(val, ListValue):
        return [from_typed_value(item) for item in val.items]
    if isinstance(val, MapValue):
        return {entry.key: from_typed_value(entry.value) for entry in val.entries}
    return val
