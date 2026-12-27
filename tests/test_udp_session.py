"""Loopback UDP tests for the heat pump session lifecycle."""
import asyncio
import struct
from unittest import IsolatedAsyncioTestCase
from unittest.mock import patch

from test_connection import controller, transport, valid_data


class Pump(asyncio.DatagramProtocol):
    """Emulate a device with a finite number of outstanding protocol sessions."""

    def __init__(self):
        self.active = {}
        self.next_id = 0
        self.releases = 0
        self.queries = 0
        self.writes = []
        self.acks = 0
        self.errors = []
        self.drop = None
        self.push = False
        self.changed = asyncio.Event()

    def connection_made(self, sock):
        self.sock = sock

    def reply(self, addr, csid, cmd, payload, seq=0, hdr=0x30):
        header = controller.PacketHeader(hdr, seq, csid, 42, cmd, len(payload))
        self.sock.sendto(header.pack() + payload, addr)

    def datagram_received(self, data, addr):
        header = controller.PacketHeader.unpack(data[:16])
        payload = data[16:]
        action = payload[0]
        if action == 1 and header.cmd == 0xf2:
            if self.drop == "challenge" or len(self.active) >= 29:
                return
            self.next_id += 1
            self.active[self.next_id] = addr
            self.reply(addr, self.next_id, 0xf2, b'\x03\x00\x00\x00' + struct.pack("!I", 1234))
            return
        if self.active.get(header.csid) != addr or header.dsid != 42:
            self.errors.append("wrong session or UDP source port")
            return
        if action == 4 and header.cmd == 0xf2:
            if self.drop != "auth":
                self.reply(addr, header.csid, 0xf2, b'\x05\x00\x00\x00')
        elif action == 7 and header.cmd == 0xf3:
            if payload != b'\x07\x00\x00\x00':
                self.errors.append("invalid release payload")
            self.active.pop(header.csid)
            self.releases += 1
        elif action == 8 and header.cmd == 0xf4:
            self.queries += 1
            if self.push:
                self.reply(addr, header.csid, 0xf4,
                           b'\x0b\x01\x00\x00\x00\x02\x00\x2e\x00\x01\x00\x00',
                           seq=12, hdr=0x32)
            if self.drop != "query":
                self.reply(addr, header.csid, 0xf4, b'\x08\x01\x00\x00')
        elif action == 0x0b and header.is_reply and header.seq == 12:
            self.acks += 1
        elif action == 9 and header.cmd == 0xf4:
            self.writes.append(struct.unpack("!HH", payload[-4:]))
            if self.drop != "write":
                self.reply(addr, header.csid, 0xf4, b'\x09\x00\x00\x00')
        else:
            self.errors.append("unexpected packet")
        self.changed.set()

    async def wait_for(self, condition):
        async def wait():
            while not condition():
                self.changed.clear()
                if not condition():
                    await self.changed.wait()
        await asyncio.wait_for(wait(), 1)


class UDPSessionTests(IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.pump = Pump()
        self.sock, _ = await asyncio.get_running_loop().create_datagram_endpoint(
            lambda: self.pump, local_addr=("127.0.0.1", 0)
        )
        self.addCleanup(self.sock.close)
        port = self.sock.get_extra_info("sockname")[1]
        self.handler = controller.AlsavoPro("Pool", "123", "127.0.0.1", port, "test")
        for obj, name, value in [
            (transport, "UDP_RESPONSE_TIMEOUT", 0.1),
            (controller, "RETRY_DELAY", 0),
        ]:
            p = patch.object(obj, name, value)
            p.start()
            self.addCleanup(p.stop)
        # These tests exercise the wire lifecycle independently of register parsing.
        p = patch.object(controller.QueryResponse, "unpack", return_value=valid_data())
        p.start()
        self.addCleanup(p.stop)

    async def test_forty_polls_release_every_session_without_writes(self):
        self.pump.push = True
        for i in range(40):
            self.assertTrue(await self.handler.update())
            await self.pump.wait_for(lambda: self.pump.releases == i + 1)
            self.assertFalse(self.pump.active)
        self.assertEqual(self.pump.queries, 40)
        self.assertEqual(self.pump.acks, 40)
        self.assertEqual(self.pump.writes, [])
        self.assertEqual(self.pump.errors, [])

    async def test_failed_challenge_does_not_send_release_for_old_session(self):
        self.assertTrue(await self.handler.update())
        await self.pump.wait_for(lambda: self.pump.releases == 1)
        self.pump.drop = "challenge"
        self.assertFalse(await self.handler.update())
        self.assertEqual(self.pump.releases, 1)
        self.assertIsNone(self.handler._session.client)
        self.assertEqual(self.pump.errors, [])

    async def test_lost_auth_reply_releases_allocated_session(self):
        self.pump.drop = "auth"
        self.assertFalse(await self.handler.update())
        await self.pump.wait_for(lambda: self.pump.releases == 2)
        self.assertFalse(self.pump.active)
        self.assertEqual(self.pump.errors, [])

    async def test_missed_query_releases_both_attempts(self):
        self.pump.drop = "query"
        self.assertFalse(await self.handler.update())
        await self.pump.wait_for(lambda: self.pump.releases == 2)
        self.assertFalse(self.pump.active)
        self.assertEqual(self.pump.errors, [])

    async def test_cancellation_releases_active_session(self):
        self.pump.drop = "query"
        task = asyncio.create_task(self.handler.update())
        await self.pump.wait_for(lambda: self.pump.queries == 1)
        task.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await task
        await self.pump.wait_for(lambda: self.pump.releases == 1)
        self.assertFalse(self.pump.active)
        self.assertEqual(self.pump.errors, [])

    async def test_write_acknowledged_before_release(self):
        await self.handler.set_config(16, 1)
        await self.pump.wait_for(lambda: self.pump.releases == 1)
        self.assertEqual(self.pump.writes, [(16, 1)])
        self.assertFalse(self.pump.active)
        self.assertEqual(self.pump.errors, [])

    async def test_unanswered_write_retries_and_releases(self):
        self.pump.drop = "write"
        with self.assertRaises(ConnectionError):
            await self.handler.set_config(16, 1)
        await self.pump.wait_for(lambda: self.pump.releases == 2)
        self.assertEqual(self.pump.writes, [(16, 1), (16, 1)])
        self.assertFalse(self.pump.active)
        self.assertEqual(self.pump.errors, [])
