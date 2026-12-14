"""What the Python worker of the split verifier returns for the values a solution hands back."""

from collections import OrderedDict, defaultdict, namedtuple

import pytest

from sandboxes.verify.supervisor.workers.py_worker import HandleTable, _encode


class Result(dict):
    """A dict that also shows its keys as attributes."""

    def __getattr__(self, name):
        try:
            return self[name]
        except KeyError:
            raise AttributeError(name) from None


class Rows(list):
    pass


class AgreesWithAnything(dict):
    def __eq__(self, other):
        return True


class ReadsOtherwise(dict):
    def __getitem__(self, key):
        return 42


class EvilInt(int):
    pass


PLAIN = {"kind": "map", "entries": [{"key": "n", "value": {"kind": "list", "items": [{"kind": "int", "value": 3}]}}]}


@pytest.mark.parametrize("value", [{"n": [3]}, Result(n=[3]), Result(n=Rows([3])), OrderedDict(n=[3]), defaultdict(list, n=[3])])
def test_a_result_that_reads_like_a_dict_is_its_items(value):
    assert _encode(value, HandleTable()) == PLAIN


@pytest.mark.parametrize("value", [AgreesWithAnything(n=3), ReadsOtherwise(n=3), EvilInt(3), namedtuple("Pair", "a b")(1, 2), {1: 2},
                                   Result({1: 2}), object()])
def test_everything_else_stays_a_handle(value):
    handles = HandleTable()
    assert _encode(value, handles)["kind"] == "handle"
    assert handles.get("h_1") is value and len(handles._items) == 1


def test_a_dict_like_result_keeps_its_handle_for_later_steps():
    handles, ordered = HandleTable(), OrderedDict(a=1, b=2)
    result = Result(n=3)
    _encode(result, handles)
    assert handles.get("h_1") is result
    ordered.move_to_end("a")
    assert [entry["key"] for entry in _encode(ordered, handles)["entries"]] == ["b", "a"]
