"""Managed gateways isolate session and Compile state without changing shared OV data."""

import json
from pathlib import Path

import pytest
from vikingbot.config import loader


def test_managed_bot_workspaces_are_isolated(monkeypatch, tmp_path):
    path = tmp_path / "ov.conf"
    shared = tmp_path / "shared"
    path.write_text(
        json.dumps(
            {
                "storage": {"workspace": str(shared)},
                "server": {"auth_mode": "api_key"},
                "bot": {"ov_server": {"api_key": "test-user-key", "api_key_type": "user"}},
            }
        )
    )
    monkeypatch.setattr(loader, "CONFIG_PATH", path)
    monkeypatch.setenv(loader.VIKINGBOT_WITH_OPENVIKING_SERVER_ENV, "1")
    monkeypatch.setenv(loader.VIKINGBOT_MANAGED_OV_SERVER_URL_ENV, "http://cluster-api:1933")
    workspaces = []
    for runtime_id in ("api-pod-1-18790", "worker-pod-1-18790", "worker-pod-2-18790"):
        monkeypatch.setenv("VIKINGBOT_RUNTIME_ID", runtime_id)
        config = loader.load_config()
        workspaces.append(Path(config.storage_workspace))
        assert config.ov_server.server_url == "http://cluster-api:1933"
        assert config.ov_server.api_key == "test-user-key"
        assert workspaces[-1] == shared / ".bot-runtime" / runtime_id
    assert len(set(workspaces)) == 3
    monkeypatch.delenv("VIKINGBOT_RUNTIME_ID")
    assert Path(loader.load_config().storage_workspace) == shared


@pytest.mark.parametrize("runtime_id", ["../other", "/absolute", ".", ".."])
def test_managed_bot_rejects_invalid_runtime_directory(monkeypatch, tmp_path, runtime_id):
    path = tmp_path / "ov.conf"
    path.write_text('{"storage":{"workspace":"/data"}}')
    monkeypatch.setattr(loader, "CONFIG_PATH", path)
    monkeypatch.setenv("VIKINGBOT_RUNTIME_ID", runtime_id)
    with pytest.raises(ValueError, match="single path component"):
        loader.load_config()
