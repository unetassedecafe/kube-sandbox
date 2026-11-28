"""SandboxClient claim lifecycle against a stubbed API client (no cluster, no Hermes core)."""

import pytest

from kubesandbox.protocol import ApiError
from kubesandbox.sandbox import CLAIM_API, SandboxClient

PATH = f"{CLAIM_API}/namespaces/sandboxes/sandboxclaims"


def ready(name, pod, deleting=False):
    meta = {"name": name}
    if deleting:
        meta["deletionTimestamp"] = "2026-11-28T20:05:23Z"
    return {"metadata": meta, "status": {"sandbox": {"name": pod},
                                         "conditions": [{"type": "Ready", "status": "True"}]}}


class FakeApi:
    def __init__(self, script):
        self.script = list(script)   # (method, path) -> result or exception, consumed in order
        self.calls = []

    def call(self, method, path, body=None, timeout=None):
        self.calls.append((method, path))
        want_method, want_path, result = self.script.pop(0)
        assert (method, path) == (want_method, want_path)
        if isinstance(result, Exception):
            raise result
        return result


def client(script):
    return SandboxClient(FakeApi(script), start_timeout=5)


def test_create_reuses_a_live_claim():
    sc = client([("POST", PATH, ApiError(409, "exists")),
                 ("GET", f"{PATH}/t", ready("t", "dev-a"))])
    assert sc.create("t").sandbox == "dev-a"


def test_create_never_adopts_a_claim_that_is_being_deleted(monkeypatch):
    monkeypatch.setattr("kubesandbox.sandbox.time.sleep", lambda s: None)
    sc = client([("POST", PATH, ApiError(409, "exists")),
                 ("GET", f"{PATH}/t", ready("t", "dev-old", deleting=True)),
                 ("GET", f"{PATH}/t", ready("t", "dev-old", deleting=True)),
                 ("GET", f"{PATH}/t", ApiError(404, "gone")),
                 ("POST", PATH, ready("t", "dev-new"))])
    assert sc.create("t").sandbox == "dev-new"


def test_current_sandbox():
    sc = client([("GET", f"{PATH}/t", ready("t", "dev-a")),
                 ("GET", f"{PATH}/t", ready("t", "dev-a", deleting=True)),
                 ("GET", f"{PATH}/t", ApiError(404, "gone")),
                 ("GET", f"{PATH}/t", ApiError(500, "down"))])
    assert sc.current_sandbox("t") == "dev-a"
    assert sc.current_sandbox("t") is None
    assert sc.current_sandbox("t") is None
    with pytest.raises(ApiError):
        sc.current_sandbox("t")
