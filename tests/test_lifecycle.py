"""Exercise the Home Assistant lifecycle functions with framework stand-ins."""
import ast
from pathlib import Path
from types import SimpleNamespace
from unittest import IsolatedAsyncioTestCase
from unittest.mock import AsyncMock, Mock

ROOT = Path(__file__).resolve().parents[1] / "custom_components" / "alsavopro"


class LifecycleTests(IsolatedAsyncioTestCase):
    def setUp(self):
        self.handler = SimpleNamespace(update=AsyncMock(), async_close=AsyncMock())
        self.coordinator = SimpleNamespace(data_handler=self.handler)
        self.entry = SimpleNamespace(
            entry_id="test",
            data={"name": "Pool", "serial_no": "123", "ip_address": "127.0.0.1",
                  "port": "1194", "password": "test"},
            async_on_unload=Mock(),
        )
        self.unsubscribe = Mock()
        self.hass = SimpleNamespace(
            data={},
            bus=SimpleNamespace(async_listen_once=Mock(return_value=self.unsubscribe)),
            config_entries=SimpleNamespace(
                async_forward_entry_setups=AsyncMock(),
                async_unload_platforms=AsyncMock(return_value=True),
            ),
        )
        env = {
            "DOMAIN": "alsavopro", "CONF_NAME": "name", "SERIAL_NO": "serial_no",
            "CONF_IP_ADDRESS": "ip_address", "CONF_PORT": "port",
            "CONF_PASSWORD": "password", "EVENT_HOMEASSISTANT_STOP": "stop",
            "AlsavoPro": Mock(return_value=self.handler),
            "AlsavoProDataCoordinator": Mock(return_value=self.coordinator),
        }
        path = ROOT / "__init__.py"
        tree = ast.parse(path.read_text())
        nodes = [node for node in tree.body if isinstance(node, ast.AsyncFunctionDef)
                 and node.name in ("async_setup_entry", "async_unload_entry")]
        exec(compile(ast.Module(body=nodes, type_ignores=[]), str(path), "exec"), env)
        self.setup_entry = env["async_setup_entry"]
        self.unload_entry = env["async_unload_entry"]

    async def test_unload_closes_session_and_removes_coordinator(self):
        self.assertTrue(await self.setup_entry(self.hass, self.entry))
        self.entry.async_on_unload.assert_called_once_with(self.unsubscribe)
        self.handler.async_close.assert_not_awaited()
        self.assertTrue(await self.unload_entry(self.hass, self.entry))
        self.handler.async_close.assert_awaited_once()
        self.assertNotIn("test", self.hass.data["alsavopro"])

    async def test_shutdown_callback_closes_session(self):
        await self.setup_entry(self.hass, self.entry)
        event, callback = self.hass.bus.async_listen_once.call_args.args
        self.assertEqual(event, "stop")
        await callback(None)
        self.handler.async_close.assert_awaited_once()

    async def test_failed_setup_closes_session(self):
        self.hass.config_entries.async_forward_entry_setups.side_effect = RuntimeError("failed")
        with self.assertRaises(RuntimeError):
            await self.setup_entry(self.hass, self.entry)
        self.handler.async_close.assert_awaited_once()
        self.assertNotIn("test", self.hass.data["alsavopro"])

    async def test_failed_platform_unload_preserves_session(self):
        await self.setup_entry(self.hass, self.entry)
        self.hass.config_entries.async_unload_platforms.return_value = False
        self.assertFalse(await self.unload_entry(self.hass, self.entry))
        self.handler.async_close.assert_not_awaited()
        self.assertIn("test", self.hass.data["alsavopro"])
