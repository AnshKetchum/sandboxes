#!/usr/bin/env python3
"""Ephemeral UID-65533 Python InvokeSequence worker (stdlib-only).

Launched by Supervisor under `python3 -I` so solver files in `workdir` cannot shadow
stdlib imports during bootstrap. Serializes ONLY exact built-in primitives/containers
(`type(obj) is ...`); custom subclasses (like `AlwaysEqual` or `EvilInt(int)`) become
opaque `HandleRef`s rather than spoofing plain primitive values. The exception is a `dict` or
`list` subclass that reads like its base (a dict with attribute access, a `defaultdict`, an `OrderedDict`): its
stored items are the result, and it keeps its handle for later steps.
"""

from __future__ import annotations

import base64
import importlib
import json
import math
import os
import sys
from collections import OrderedDict
from pathlib import Path
from typing import Any

# Snapshot real built-ins/stdlib functions BEFORE appending solver `workdir` to `sys.path`.
_TYPE = type
_ISNAN = math.isnan
_ISINF = math.isinf
_B64ENCODE = base64.b64encode
_B64DECODE = base64.b64decode
_JSON_DUMPS = json.dumps
_DICT_ITEMS = dict.items
_DICT_KEYS = dict.keys
_OS_FDOPEN = os.fdopen
_LIST_ITER = list.__iter__
_ISSUBCLASS = issubclass
_ORDERED = OrderedDict
_ORDERED_ITEMS = OrderedDict.items
_GETATTR = getattr
_READING = ("__getitem__", "__iter__", "__len__", "__contains__", "__eq__")


class HandleTable:
    """Ephemeral per-invocation table mapping `h_1, h_2, ...` to in-worker objects."""

    def __init__(self) -> None:
        self._items: dict[str, Any] = {}
        self._next_id = 1

    def put(self, obj: Any) -> dict[str, str]:
        hid = f"h_{self._next_id}"
        self._next_id += 1
        self._items[hid] = obj
        return {"kind": "handle", "handle_id": hid, "type_name": _TYPE(obj).__qualname__}

    def get(self, handle_id: str) -> Any:
        if handle_id not in self._items:
            raise KeyError(f"unknown handle_id: {handle_id}")
        return self._items[handle_id]


def _decode(val: dict[str, Any], handles: HandleTable) -> Any:
    kind = val["kind"]
    if kind == "null":
        return None
    if kind in ("bool", "int", "float", "str"):
        return val["value"]
    if kind == "bytes":
        return _B64DECODE(val["b64"].encode("ascii"))
    if kind == "list":
        return [_decode(item, handles) for item in val["items"]]
    if kind == "map":
        return {entry["key"]: _decode(entry["value"], handles) for entry in val["entries"]}
    if kind == "handle":
        return handles.get(val["handle_id"])
    raise ValueError(f"unsupported TypedValue kind: {kind!r}")


def _reads_like(cls: type, base: type) -> bool:
    """Whether `cls` is a subclass of `base` that reads its items as `base` does, so what it stores is what it shows."""
    names = _READING + (("keys", "values", "items", "get") if base is dict else ())
    known = _ORDERED if base is dict and _ISSUBCLASS(cls, _ORDERED) else base
    return cls is not base and _ISSUBCLASS(cls, base) and all(_GETATTR(cls, name) is _GETATTR(known, name) for name in names)


def _encode(obj: Any, handles: HandleTable, depth: int = 0) -> dict[str, Any]:
    if depth > 32:
        return handles.put(obj)
    exact = _TYPE(obj)
    if obj is None:
        return {"kind": "null"}
    if exact is bool:
        return {"kind": "bool", "value": obj}
    if exact is int:
        return {"kind": "int", "value": obj}
    if exact is float:
        if _ISNAN(obj) or _ISINF(obj):
            return {"kind": "str", "value": repr(obj)}
        return {"kind": "float", "value": obj}
    if exact is str:
        return {"kind": "str", "value": obj}
    if exact in (bytes, bytearray):
        return {"kind": "bytes", "b64": _B64ENCODE(bytes(obj)).decode("ascii")}
    handle = None if exact in (list, tuple, dict) else handles.put(obj)       # later steps name handles by their order
    if exact in (list, tuple) or _reads_like(exact, list):
        items = _LIST_ITER(obj) if _ISSUBCLASS(exact, list) else obj
        return {"kind": "list", "items": [_encode(x, handles, depth + 1) for x in items]}
    if (exact is dict or _reads_like(exact, dict)) and all(_TYPE(k) is str for k in _DICT_KEYS(obj)):
        items = _ORDERED_ITEMS(obj) if _ISSUBCLASS(exact, _ORDERED) else _DICT_ITEMS(obj)
        return {"kind": "map", "entries": [{"key": k, "value": _encode(v, handles, depth + 1)} for k, v in items]}
    return handle or handles.put(obj)


def _resolve_dotted(module_name: str, symbol: str) -> Any:
    obj: Any = importlib.import_module(module_name)
    if symbol:
        for attr in symbol.split("."):
            obj = getattr(obj, attr)
    return obj


def main() -> int:
    spec = json.loads(sys.stdin.read())
    workdir = str(spec["workdir"])
    steps = list(spec["steps"])
    result_fd = spec.get("result_fd")
    result_file = Path(str(spec["result_file"])) if spec.get("result_file") else None

    if workdir not in sys.path:
        sys.path.append(workdir)

    handles = HandleTable()
    results: list[dict[str, Any]] = []
    all_ok = True

    for step in steps:
        step_id = str(step["step_id"])
        op = str(step["op"])
        try:
            args = [_decode(a, handles) for a in (step.get("args") or [])]
            kwargs = {entry["key"]: _decode(entry["value"], handles) for entry in (step.get("kwargs") or [])}
            if op in ("call_module", "construct"):
                val = _resolve_dotted(str(step["module"]), str(step.get("symbol") or ""))(*args, **kwargs)
            elif op == "call_method":
                val = getattr(handles.get(str(step["handle_id"])), str(step["symbol"]))(*args, **kwargs)
            elif op == "get_attr":
                obj = handles.get(str(step["handle_id"])) if step.get("handle_id") else _resolve_dotted(str(step["module"]), "")
                val = getattr(obj, str(step["symbol"]))
            elif op == "set_attr":
                setattr(handles.get(str(step["handle_id"])), str(step["symbol"]), args[0])
                val = None
            else:
                raise ValueError(f"unknown op: {op!r}")

            results.append({"step_id": step_id, "ok": True, "value": _encode(val, handles), "error": None})
        except Exception as exc:
            all_ok = False
            results.append({
                "step_id": step_id,
                "ok": False,
                "value": None,
                "error": {"kind": "exception", "exc_type": _TYPE(exc).__name__, "message": str(exc)[:2000]},
            })

    encoded = _JSON_DUMPS({"ok": all_ok, "results": results}).encode("utf-8")
    if isinstance(result_fd, int):
        with _OS_FDOPEN(result_fd, "wb") as handle:
            handle.write(encoded)
            handle.flush()
    elif result_file is not None:
        result_file.write_bytes(encoded)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
