"""Verify publication fails closed on incomplete Flight action responses."""

import json
from types import SimpleNamespace

import pytest

from app.sql_frontend.engine.gateway import GatewaySession

SOURCE = "retail.public.orders"


def _session(*answers: object) -> GatewaySession:
    def ask(action, options):
        assert action.type == "BindSemanticSources"
        assert json.loads(action.body.to_pybytes()) == [SOURCE]
        assert options == "caller"
        return [SimpleNamespace(body=SimpleNamespace(
            to_pybytes=lambda item=item: json.dumps(item).encode()
        )) for item in answers]

    session = object.__new__(GatewaySession)
    session._client = SimpleNamespace(
        _flight=SimpleNamespace(do_action=ask), _call=lambda fn, first: fn()
    )
    session._options = lambda: "caller"
    return session


def test_accept_the_exact_source_set_only() -> None:
    expected = {SOURCE: "obj-1"}
    assert _session(expected).bind_semantic_sources([SOURCE]) == expected
    for args in [
        (), (expected, expected), ([],), ({},), ({SOURCE: " "},), ({SOURCE: 42},),
        ({"retail.public.other": "obj-1"},), ({**expected, "extra": "obj-2"},),
    ]:
        with pytest.raises(ValueError, match="semantic source bindings"):
            _session(*args).bind_semantic_sources([SOURCE])
