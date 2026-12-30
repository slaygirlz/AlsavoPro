"""A connected UDP socket for the lifetime of one heat pump session."""
import asyncio
import logging

from .const import UDP_RESPONSE_TIMEOUT

_LOGGER = logging.getLogger(__name__)


class UDPClient(asyncio.DatagramProtocol):
    """Use the same local UDP port for authentication, requests and logout."""

    def __init__(self, server_host, server_port, on_unsolicited=None):
        self.server_host = server_host
        self.server_port = server_port
        self._on_unsolicited = on_unsolicited
        self._transport = None
        self._pending = None
        self._accept = None
        self._closed = False
        self._failure = None
        self._received = 0
        self._unsolicited = 0

    @property
    def is_open(self):
        return not self._closed and self._failure is None and self._transport is not None

    def connection_made(self, transport):
        self._transport = transport

    def datagram_received(self, data, addr):
        if self._closed:
            return
        waiting = self._pending is not None and not self._pending.done()
        if waiting:
            self._received += 1
        try:
            if self._on_unsolicited is not None and self._on_unsolicited(data):
                if waiting:
                    self._unsolicited += 1
                return
            if waiting and (self._accept is None or self._accept(data)):
                self._pending.set_result(data)
        except (OSError, ValueError) as exc:
            self.error_received(exc)

    def error_received(self, exc):
        self._failure = exc
        if self._pending is not None and not self._pending.done():
            self._pending.set_exception(exc)

    def connection_lost(self, exc):
        self._closed = True
        self._transport = None
        self.error_received(exc or ConnectionError("UDP connection lost"))

    async def _ensure_transport(self):
        if self._closed:
            raise ConnectionError("UDP session is closed")
        if self._failure is not None:
            raise ConnectionError("UDP session failed") from self._failure
        if self._transport is None:
            loop = asyncio.get_running_loop()
            await loop.create_datagram_endpoint(
                lambda: self, remote_addr=(self.server_host, self.server_port)
            )

    def send_now(self, data):
        if self._closed or self._transport is None:
            raise ConnectionError("UDP session is not open")
        self._transport.sendto(data)

    async def send_rcv(self, bytes_to_send, accept=None):
        await self._ensure_transport()
        if self._pending is not None:
            raise ConnectionError("A UDP request is already pending")
        future = asyncio.get_running_loop().create_future()
        self._pending = future
        self._accept = accept
        self._received = self._unsolicited = 0
        try:
            self.send_now(bytes_to_send)
            data = await asyncio.wait_for(future, timeout=UDP_RESPONSE_TIMEOUT)
            return data, b'0'
        except TimeoutError as err:
            if not self._received:
                detail = "no UDP datagrams received"
            else:
                detail = (f"{self._received} UDP datagram(s) received, "
                          f"{self._unsolicited} unsolicited, no matching reply")
            _LOGGER.debug("UDP timeout after %s seconds: %s", UDP_RESPONSE_TIMEOUT, detail)
            raise TimeoutError(detail) from err
        finally:
            self._pending = None
            self._accept = None
            if not future.done():
                future.cancel()

    def close(self):
        """Close after the final datagram; do not abort queued sends."""
        self._closed = True
        if self._transport is not None:
            self._transport.close()
        if self._pending is not None and not self._pending.done():
            self._pending.cancel()
