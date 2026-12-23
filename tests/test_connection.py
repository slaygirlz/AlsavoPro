"""Regression tests for connection handling without a Home Assistant installation."""
import asyncio
import importlib
import sys
from pathlib import Path
from types import ModuleType, SimpleNamespace
from unittest import IsolatedAsyncioTestCase
from unittest.mock import AsyncMock, Mock, patch

from test_update import load_method

ROOT = Path(__file__).resolve().parents[1] / "custom_components" / "alsavopro"
# Load the actual transport and data handler without importing HA's __init__.
package = ModuleType("_alsavopro_test")
package.__path__ = [str(ROOT)]
sys.modules[package.__name__] = package
controller = importlib.import_module(".AlsavoPyCtrl", package.__name__)
transport = importlib.import_module(".udpclient", package.__name__)


def valid_data():
    response = Mock(parts=1)
    response.has_config_value.return_value = True
    return response


class ConnectionTests(IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.clock = patch.object(controller, "monotonic", return_value=100.0)
        self.now = self.clock.start()
        self.addCleanup(self.clock.stop)
        delay = patch.object(controller, "RETRY_DELAY", 0)
        delay.start()
        self.addCleanup(delay.stop)
        self.handler = controller.AlsavoPro("Pool", "123", "127.0.0.1", "1194", "test")
        self.handler._session = SimpleNamespace(
            connect=AsyncMock(), query_all=AsyncMock(return_value=valid_data()),
            set_config=AsyncMock(),
        )

    async def test_slow_handshake_and_query_within_attempt_budget(self):
        self.assertGreater(controller.UPDATE_ATTEMPT_TIMEOUT, 3 * transport.UDP_RESPONSE_TIMEOUT)
        async def slow(*args):
            await asyncio.sleep(0.015)
        async def slow_query():
            await slow()
            return valid_data()
        self.handler._session.connect.side_effect = slow
        self.handler._session.query_all.side_effect = slow_query
        with patch.object(controller, "UPDATE_ATTEMPT_TIMEOUT", 0.2):
            self.assertTrue(await self.handler.update())
        self.assertTrue(self.handler.is_online)

    async def test_retry_after_missed_response(self):
        good = valid_data()
        self.handler._session.query_all.side_effect = [TimeoutError(), good]
        self.assertTrue(await self.handler.update())
        self.assertEqual(self.handler._session.connect.await_count, 2)
        self.assertIs(self.handler._data, good)
        self.assertTrue(self.handler.is_online)
        self.assertFalse(self.handler.data_stale)

    async def test_cached_data_grace_then_offline_and_recovery(self):
        self.assertTrue(await self.handler.update())
        original = self.handler._data
        self.handler._session.query_all.side_effect = TimeoutError
        self.now.return_value = 130.0
        self.assertFalse(await self.handler.update())
        self.assertTrue(self.handler.is_online)
        self.assertTrue(self.handler.data_stale)
        self.assertIs(self.handler._data, original)

        self.now.return_value = 160.0
        self.assertFalse(await self.handler.update())
        self.assertFalse(self.handler.is_online)
        self.handler._session.query_all.side_effect = None
        self.handler._session.query_all.return_value = valid_data()
        self.assertTrue(await self.handler.update())
        self.assertTrue(self.handler.is_online)
        self.assertFalse(self.handler.data_stale)

    async def test_no_initial_reading_never_claims_online(self):
        self.handler._session.query_all.side_effect = TimeoutError
        self.assertFalse(await self.handler.update())
        self.assertFalse(self.handler.is_online)
        self.assertEqual(self.handler._session.query_all.await_count, 2)

    async def test_incomplete_response_is_retried(self):
        incomplete = Mock(parts=1)
        incomplete.has_config_value.return_value = False
        self.handler._session.query_all.side_effect = [incomplete, valid_data()]
        self.assertTrue(await self.handler.update())
        self.assertEqual(self.handler._session.connect.await_count, 2)

    async def test_attempt_timeout_is_bounded_and_retried(self):
        async def hang():
            await asyncio.Event().wait()
        self.handler._session.query_all.side_effect = hang
        with patch.object(controller, "UPDATE_ATTEMPT_TIMEOUT", 0.01):
            self.assertFalse(await asyncio.wait_for(self.handler.update(), 1))
        self.assertEqual(self.handler._session.query_all.await_count, 2)

    async def test_cancel_does_not_mark_online_device_offline(self):
        await self.handler.update()
        started = asyncio.Event()
        async def hang():
            started.set()
            await asyncio.Event().wait()
        self.handler._session.query_all.side_effect = hang
        poll = asyncio.create_task(self.handler.update())
        await started.wait()
        poll.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await poll
        self.assertTrue(self.handler.is_online)
        self.assertFalse(self.handler._operation_lock.locked())

    async def test_poll_and_write_cannot_overlap(self):
        started = asyncio.Event()
        release = asyncio.Event()
        async def query():
            started.set()
            await release.wait()
            return valid_data()
        self.handler._session.query_all.side_effect = query
        poll = asyncio.create_task(self.handler.update())
        await started.wait()
        write = asyncio.create_task(self.handler.set_config(16, 1))
        await asyncio.sleep(0)
        self.assertEqual(self.handler._session.connect.await_count, 1)
        self.handler._session.set_config.assert_not_awaited()
        release.set()
        await asyncio.gather(poll, write)
        self.assertEqual(self.handler._session.connect.await_count, 2)
        self.handler._session.set_config.assert_awaited_once_with(16, 1)

    async def test_write_failure_does_not_invalidate_reading(self):
        await self.handler.update()
        self.handler._session.connect.side_effect = TimeoutError
        with self.assertRaises(ConnectionError):
            await self.handler.set_config(16, 1)
        self.assertTrue(self.handler.is_online)

    async def test_coordinator_reports_only_expired_data_as_failed(self):
        class UpdateFailed(Exception):
            pass
        method = load_method("__init__.py", "AlsavoProDataCoordinator", "_async_update_data",
                             {"UpdateFailed": UpdateFailed})
        coordinator = SimpleNamespace(data_handler=self.handler)
        self.assertIs(await method(coordinator), self.handler)
        self.handler._session.query_all.side_effect = TimeoutError
        self.now.return_value = 130.0
        self.assertIs(await method(coordinator), self.handler)
        self.now.return_value = 161.0
        with self.assertRaises(UpdateFailed):
            await method(coordinator)

    async def test_udp_late_callbacks_do_not_complete_future_twice(self):
        future = asyncio.get_running_loop().create_future()
        protocol = transport.UDPClient.EchoClientProtocol(b"query", future)
        protocol.transport = Mock()
        future.cancel()
        protocol.datagram_received(b"late", ("127.0.0.1", 1194))
        protocol.error_received(ConnectionError())
        protocol.connection_lost(None)
        self.assertTrue(future.cancelled())
