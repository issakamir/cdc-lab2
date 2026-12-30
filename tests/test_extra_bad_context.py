"""Not part of the original tests: a write with a broken context must be refused before it is stored."""
import pytest
from test_part4_store import everywhere


@pytest.mark.parametrize("bad", [{"node-b": "oops"}, {"node-b": -1}, {"node-b": None}, ["node-b"]])
def test_bad_context_is_refused(nodes, bad):
    a, b, c = nodes
    key = f"bad-{type(bad).__name__}-{abs(hash(str(bad)))}"
    assert a.request("PUT", f"/kv/{key}", {"value": "broken", "context": bad})[0] == 400
    a.put(key, "good")                          # the key still works, on every node
    everywhere(nodes, key, ["good"])
