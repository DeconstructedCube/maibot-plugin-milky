"""maibot-plugin-milky 基础单元测试骨架。"""

from __future__ import annotations

import asyncio
import importlib.util
import json
import logging
import sys
import types
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock

PLUGIN_DIR = Path(__file__).resolve().parent.parent


def _load_plugin_module():
    """以包形式加载 Milky 适配器模块。"""
    pkg_name = "maibot_plugin_milky_testpkg"
    if pkg_name not in sys.modules:
        pkg = types.ModuleType(pkg_name)
        pkg.__path__ = [str(PLUGIN_DIR)]
        sys.modules[pkg_name] = pkg

    spec = importlib.util.spec_from_file_location(
        f"{pkg_name}.plugin",
        PLUGIN_DIR / "plugin.py",
        submodule_search_locations=[str(PLUGIN_DIR)],
    )
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


def test_manifest_v2_fields() -> None:
    manifest = json.loads((PLUGIN_DIR / "_manifest.json").read_text(encoding="utf-8"))
    assert manifest["manifest_version"] == 2
    assert manifest["id"] == "github.deconstructedcube.maibot-plugin-milky"
    assert manifest["plugin_type"] == "adapter"
    assert manifest["sdk"]["max_version"] == "2.99.99"


def test_codec_message_id_roundtrip() -> None:
    plugin_mod = _load_plugin_module()
    msg_id = plugin_mod.build_message_id("group", 123456, 789)
    assert msg_id == "milky-group-123456-789"
    assert plugin_mod.parse_milky_message_id(msg_id) == ("group", 123456, 789)


def test_create_plugin_and_config_update() -> None:
    plugin_mod = _load_plugin_module()
    plugin = plugin_mod.create_plugin()
    assert isinstance(plugin, plugin_mod.MilkyAdapterPlugin)

    mock_ctx = MagicMock()
    mock_ctx.plugin_id = manifest_id = "github.deconstructedcube.maibot-plugin-milky"
    mock_ctx.logger = logging.getLogger(manifest_id)
    mock_ctx.component.enable_component = AsyncMock()
    mock_ctx.component.disable_component = AsyncMock()
    mock_ctx.gateway.update_state = AsyncMock(return_value=True)
    plugin._ctx = mock_ctx

    async def _run() -> None:
        plugin.set_plugin_config({"plugin": {"config_version": "1.0.0", "enabled": False}})
        await plugin.on_load()
        await plugin.on_config_update(
            plugin_mod.CONFIG_RELOAD_SCOPE_SELF,
            {"plugin": {"config_version": "1.0.0", "enabled": False}, "client": {"port": 4000}},
            "1.0.0",
        )
        assert plugin.config.client.base_url == "http://127.0.0.1:4000"
        await plugin.on_unload()

    asyncio.run(_run())
