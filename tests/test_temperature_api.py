"""Regression checks for the legacy and native climate temperature APIs."""
import ast
import json
import unittest
from types import SimpleNamespace
from unittest.mock import AsyncMock

from test_update import ROOT


def climate_class(native_api):
    """Build the actual integration class with minimal Home Assistant stand-ins."""
    base = type("ClimateEntity", (), {"native_temperature_unit": None} if native_api else {})
    env = {
        "ClimateEntity": base,
        "AlsavoProEntity": type("AlsavoProEntity", (), {}),
        "CoordinatorEntity": type("CoordinatorEntity", (), {}),
        "AlsavoProDataCoordinator": object,
        "UnitOfTemperature": SimpleNamespace(CELSIUS="°C"),
        "PRECISION_WHOLE": 1,
        "ATTR_TEMPERATURE": "temperature",
    }
    tree = ast.parse((ROOT / "climate.py").read_text())
    cls = next(node for node in tree.body
               if isinstance(node, ast.ClassDef) and node.name == "AlsavoProClimate")
    exec(compile(ast.Module(body=[cls], type_ignores=[]), str(ROOT / "climate.py"), "exec"), env)
    return env["AlsavoProClimate"]


class TemperatureTests(unittest.IsolatedAsyncioTestCase):
    async def test_temperature_api_on_old_and_new_core(self):
        for native_api in (False, True):
            with self.subTest(native_api=native_api):
                cls = climate_class(native_api)
                entity = cls.__new__(cls)
                handler = SimpleNamespace(
                    water_in_temperature=24.5,
                    target_temperature=28.0,
                    get_temperature_from_status=lambda idx: {56: 15, 55: 40}[idx],
                    set_target_temperature=AsyncMock(),
                )
                entity._data_handler = handler
                entity.coordinator = SimpleNamespace(async_request_refresh=AsyncMock())

                self.assertEqual(entity.native_temperature_unit, "°C")
                self.assertEqual(entity.native_current_temperature, 24.5)
                self.assertEqual(entity.native_target_temperature, 28.0)
                for name in ("temperature_unit", "current_temperature", "target_temperature"):
                    self.assertEqual(name in cls.__dict__, not native_api)
                    if not native_api:
                        self.assertEqual(getattr(entity, name), getattr(entity, "native_" + name))
                self.assertEqual(entity.min_temp, 15)
                self.assertEqual(entity.max_temp, 40)
                self.assertEqual(entity.target_temperature_step, 1)
                await entity.async_set_temperature(temperature=29)
                handler.set_target_temperature.assert_awaited_once_with(29)
                entity.coordinator.async_request_refresh.assert_awaited_once()

    async def test_no_legacy_connection_class(self):
        tree = ast.parse((ROOT / "config_flow.py").read_text())
        self.assertFalse(any(isinstance(node, ast.Attribute) and node.attr.startswith("CONN_CLASS_")
                             for node in ast.walk(tree)))
        manifest = json.loads((ROOT / "manifest.json").read_text())
        self.assertEqual(manifest["iot_class"], "local_polling")
