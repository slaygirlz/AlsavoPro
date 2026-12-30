import asyncio
import hashlib
import logging
import random
import struct
from datetime import datetime, timezone
from enum import Enum
from time import monotonic
from .const import (
    MODE_TO_CONFIG, NO_WATER_FLUX, WATER_TEMP_TOO_LOW,
    MAX_UPDATE_RETRIES, MAX_SET_CONFIG_RETRIES, UPDATE_ATTEMPT_TIMEOUT,
    SET_ATTEMPT_TIMEOUT, RETRY_DELAY, STALE_DATA_GRACE_SECONDS,
    WATER_FLOW_GRACE_SECONDS, CLOUD_IP,
)
from .udpclient import UDPClient

_LOGGER = logging.getLogger(__name__)


class AlsavoPro:
    """Alsavo Pro data handler."""

    def __init__(self, name, serial_no, ip_address, port_no, password):
        """Init Alsavo Pro data handler."""
        self._name = name
        self._serial_no = serial_no
        self._ip_address = ip_address
        self._port_no = port_no
        self._password = password
        self._data = QueryResponse(0, 0)
        self._session = AlsavoSocketCom()
        # Existing cloud entries store the fixed vendor relay address, not a mode
        # flag. Keep the previous per-transaction behavior for that endpoint.
        self._persistent_session = ip_address != CLOUD_IP
        self._closed = False
        self._operation_lock = asyncio.Lock()
        self._last_success = None
        self._last_update_error = None
        self._online = False
        # A real off reading without a flow alarm establishes user/device intent.
        # During a flow alarm, the power bit can fall even though a mode is selected.
        self._enabled_before_flow_loss = None
        self._explicit_off_requested = False
        self._last_reported_power = None

    async def _connect(self):
        if not self._session.is_connected:
            await self._session.connect(
                self._ip_address, int(self._port_no), int(self._serial_no), self._password
            )

    async def async_close(self):
        """Stop this handler and release its session during unload/shutdown."""
        self._closed = True
        async with self._operation_lock:
            self._session.disconnect()
            self._online = False

    async def _query_once(self):
        completed = False
        try:
            try:
                await self._connect()
            except TimeoutError as err:
                raise TimeoutError(f"Heat pump authentication timed out: {err}") from err
            try:
                data = await self._session.query_all()
            except TimeoutError as err:
                raise TimeoutError(f"Heat pump status query timed out: {err}") from err
            if data is None or not data.parts or not data.has_config_value(4):
                raise ConnectionError("Heat pump response did not include its power and mode settings")
            if not all(data.has_status_value(idx) for idx in (16, 48)):
                raise ConnectionError("Heat pump response did not include water temperature and flow status")
            completed = True
            return data
        finally:
            # Also release the socket on cancellation. A timed-out or invalid
            # request cannot safely share a session with the next transaction.
            if not completed or not self._persistent_session:
                self._session.disconnect()

    async def update(self):
        """Retry transient failures without immediately discarding valid data."""
        async with self._operation_lock:
            for attempt in range(MAX_UPDATE_RETRIES + 1):
                if self._closed:
                    return False
                try:
                    data = await asyncio.wait_for(
                        self._query_once(), timeout=UPDATE_ATTEMPT_TIMEOUT
                    )
                except (OSError, TimeoutError, ValueError, struct.error, IndexError) as err:
                    self._last_update_error = f"{type(err).__name__}: {err}"
                    _LOGGER.debug("Heat pump poll attempt %s failed: %s",
                                  attempt + 1, self._last_update_error)
                    if attempt < MAX_UPDATE_RETRIES:
                        await asyncio.sleep(RETRY_DELAY)
                    continue

                self._data = data
                self._record_operating_state()
                self._last_success = monotonic()
                self._last_update_error = None
                self._online = True
                return True

            grace = (WATER_FLOW_GRACE_SECONDS if self.waiting_for_water_flow
                     else STALE_DATA_GRACE_SECONDS)
            self._online = (
                self._last_success is not None
                and monotonic() - self._last_success < grace
            )
            return False

    async def _set_config_once(self, idx, value):
        completed = False
        try:
            await self._connect()
            await self._session.set_config(idx, value)
            completed = True
        finally:
            if not completed or not self._persistent_session:
                self._session.disconnect()

    async def set_config(self, idx: int, value: int):
        """Serialize writes with polling so authentication cannot overlap."""
        async with self._operation_lock:
            for attempt in range(MAX_SET_CONFIG_RETRIES + 1):
                if self._closed:
                    raise ConnectionError("Heat pump integration is closed")
                try:
                    await asyncio.wait_for(
                        self._set_config_once(idx, value), timeout=SET_ATTEMPT_TIMEOUT
                    )
                    return
                except (OSError, TimeoutError, ValueError, struct.error, IndexError) as err:
                    if attempt == MAX_SET_CONFIG_RETRIES:
                        raise ConnectionError("Unable to send heat pump setting") from err
                    _LOGGER.debug("Heat pump write attempt %s failed: %s",
                                  attempt + 1, err)
                    await asyncio.sleep(RETRY_DELAY)

    @property
    def is_online(self) -> bool:
        return self._online and self._data.parts > 0

    @property
    def data_stale(self) -> bool:
        """The most recent poll failed; values are from the last successful poll."""
        return self._last_success is not None and self._last_update_error is not None

    @property
    def last_update_error(self):
        return self._last_update_error

    @property
    def unique_id(self):
        return getattr(self, "entity_identity", f"{self._name}_{self._serial_no}")

    @property
    def target_temperature(self):
        return self.get_temperature_from_config(MODE_TO_CONFIG.get(self.operating_mode, 0))

    async def set_target_temperature(self, value: float):
        config_key = MODE_TO_CONFIG.get(self.operating_mode)
        if config_key is not None:
            await self.set_config(config_key, int(value * 10))

    def get_status_value(self, idx: int):
        return self._data.get_status_value(idx)

    def get_config_value(self, idx: int):
        return self._data.get_config_value(idx)

    def get_temperature_from_status(self, idx):
        return self._data.get_status_temperature_value(idx)

    def get_temperature_from_config(self, idx):
        return self._data.get_config_temperature_value(idx)

    @property
    def water_in_temperature(self):
        return self.get_temperature_from_status(16)

    @property
    def water_out_temperature(self):
        return self.get_temperature_from_status(17)

    @property
    def ambient_temperature(self):
        return self.get_temperature_from_status(18)

    @property
    def operating_mode(self):
        return self._data.get_config_value(4) & 3

    @property
    def is_timer_on_enabled(self):
        return self._data.get_config_value(4) & 4 == 4

    @property
    def water_pump_running_mode(self):
        return self._data.get_config_value(4) & 8 == 8

    @property
    def electronic_valve_style(self):
        return self._data.get_config_value(4) & 16 == 16

    @property
    def is_power_on(self):
        return self._data.get_config_value(4) & 32 == 32

    @property
    def has_water_flow_fault(self):
        """The controller reported no water flow or a flow-switch fault."""
        return bool(self.get_status_value(48) & 0x4)

    def _record_operating_state(self):
        """Separate a flow interlock from a normal device power-off."""
        power = self.is_power_on
        if power:
            # A new powered-on report, or normal operation, supersedes off intent.
            if self._last_reported_power is False or not self.has_water_flow_fault:
                self._explicit_off_requested = False
            self._enabled_before_flow_loss = True
        elif not self.has_water_flow_fault:
            self._enabled_before_flow_loss = False
            self._explicit_off_requested = False
        self._last_reported_power = power

    @property
    def waiting_for_water_flow(self):
        """Report a selected mode paused by the device's flow protection."""
        return self.has_water_flow_fault and (
            self.is_power_on
            or (self._enabled_before_flow_loss is not False
                and not self._explicit_off_requested)
        )

    @property
    def power_mode(self):
        return self._data.get_config_value(16)

    @property
    def is_debug_mode(self):
        return self._data.get_config_value(4) & 64 == 64

    @property
    def is_timer_off_enabled(self):
        return self._data.get_config_value(4) & 128 == 128

    @property
    def manual_defrost(self):
        return self._data.get_config_value(5) & 1 == 1

    @property
    def is_frost_protection(self):
        return self.get_status_value(49) & 64 == 64

    @property
    def errors(self):
        error = ""
        if self.has_water_flow_fault:
            error += NO_WATER_FLUX
        if self.get_status_value(49) & 0x400 == 0x400:
            error += WATER_TEMP_TOO_LOW
        return error

    async def set_power_off(self):
        await self.set_config(4, self._data.get_config_value(4) & 0xFFDF)
        self._explicit_off_requested = True
        self._enabled_before_flow_loss = False

    async def set_cooling_mode(self):
        await self.set_config(4, (self._data.get_config_value(4) & 0xFFDC) + 32)
        self._explicit_off_requested = False
        self._enabled_before_flow_loss = True

    async def set_heating_mode(self):
        await self.set_config(4, (self._data.get_config_value(4) & 0xFFDC) + 33)
        self._explicit_off_requested = False
        self._enabled_before_flow_loss = True

    async def set_auto_mode(self):
        await self.set_config(4, (self._data.get_config_value(4) & 0xFFDC) + 34)
        self._explicit_off_requested = False
        self._enabled_before_flow_loss = True

    async def set_power_mode(self, value: int):
        await self.set_config(16, value)

    @property
    def name(self):
        return self._name

    @property
    def serial_no(self):
        return self._serial_no


class PacketHeader:
    """ This is the packet header """
    """ It consists of 16 bytes and have the following attributes: """
    """ - hdr - byte - 0x32 = request, 0x30 = response """
    """ - pad - byte - Padding. Always 0 """
    """ - seq - Int16 - Sequence number (monotonically increasing once session has been set up, otherwise 0) """
    """ - csid - Int32 - ??? """
    """ - dsid - Int32 - ??? """
    """ - cmd - Int16 - Command """
    """ - Payload length - Int16 - """

    def __init__(self, hdr, seq, csid, dsid, cmd, payload_length):
        self.hdr = hdr
        self.pad = 0
        self.seq = seq
        self.csid = csid
        self.dsid = dsid
        self.cmd = cmd
        self.payloadLength = payload_length

    @property
    def is_reply(self):
        return (self.hdr & 2) == 0

    def pack(self):
        # Match the reference AlsavoCtrl client: sequence bytes use little
        # endian, while session IDs, command and payload length use network order.
        return (struct.pack('!BB', self.hdr, self.pad)
                + struct.pack('<H', self.seq)
                + struct.pack('!IIHH', self.csid, self.dsid, self.cmd, self.payloadLength))

    @staticmethod
    def unpack(data):
        hdr, _, seq_bytes, csid, dsid, cmd, length = struct.unpack('!BB2sIIHH', data)
        return PacketHeader(hdr, int.from_bytes(seq_bytes, 'little'), csid, dsid, cmd, length)


class Timestamp:
    def __init__(self):
        current_time = datetime.now(timezone.utc)
        self.year = current_time.year
        self.month = current_time.month
        self.day = current_time.day
        self.hour = current_time.hour
        self.min = current_time.minute
        self.sec = current_time.second
        self.tz = 2  # Placeholder

    def pack(self):
        # Struct format: uint16, char, char, char, char, char, char
        return struct.pack('!HBBBBBB', self.year, self.month, self.day, self.hour, self.min, self.sec, self.tz)


class AuthIntro:
    def __init__(self, client_token, serial_inv):
        self.hdr = PacketHeader(0x32, 0, 0, 0, 0xf2, 0x28)
        self.act1, self.act2, self.act3, self.act4 = 1, 1, 2, 0
        self.clientToken = client_token
        self.pumpSerial = serial_inv
        self._uuid = [0x97e8ced0, 0xf83640bc, 0xb4dd57e3, 0x22adc3a0]
        self.timestamp = Timestamp()

    def pack(self):
        packed_hdr = self.hdr.pack()
        packed_uuid = struct.pack('!IIII', *self._uuid)
        packed_data = struct.pack('!BBBBIQ', self.act1, self.act2, self.act3, self.act4, self.clientToken,
                                  self.pumpSerial) + packed_uuid + self.timestamp.pack()
        return packed_hdr + packed_data


class AuthChallenge:
    def __init__(self, hdr, act1, act2, act3, act4, server_token):
        self.hdr = hdr
        self.act1 = act1
        self.act2 = act2
        self.act3 = act3
        self.act4 = act4
        self.serverToken = server_token

    @staticmethod
    def unpack(data):
        # 16 first bytes are header
        packet_hdr = PacketHeader.unpack(data[0:16])

        # Define the format string for unpacking
        format_string = '!BBBBI'  # Adjust to match your structure

        # Unpack the serialized data
        unpacked_data = struct.unpack(format_string, data[16:24])

        # Create a new instance of the class and initialize its attributes
        obj = AuthChallenge(packet_hdr, unpacked_data[0], unpacked_data[1], unpacked_data[2], unpacked_data[3],
                            unpacked_data[4])

        return obj

    @property
    def is_authorized(self):
        return self.act1 == 3 and self.act2 == 0 and self.act3 == 0 and self.act4 == 0


class AuthResponse:
    def __init__(self, csid, dsid, resp):
        # Header fields
        self.hdr = PacketHeader(0x32, 0, csid, dsid, 0xf2, 0x1c)
        self.act1, self.act2, self.act3, self.act4 = 4, 0, 0, 3
        self.timestamp = Timestamp()

        # Response field (as a bytes object)
        self.response = bytes(resp)

    def pack(self):
        packed_data = struct.pack('!BBBB', self.act1, self.act2, self.act3, self.act4)
        return self.hdr.pack() + packed_data + self.response + self.timestamp.pack()


class Payload:
    """ Config, Status or device info-payload packet """
    """ Is part of the QueryResponse packet """
    def __init__(self, data_type, sub_type, size, start_idx, indices):
        self.type = data_type
        self.subType = sub_type
        self.size = size
        self.startIdx = start_idx
        self.indices = indices
        self.data = []

    def get_value(self, idx):
        if not 0 <= idx - self.startIdx < len(self.data):
            return 0
        return self.data[idx - self.startIdx]

    @staticmethod
    def unpack(data):
        unpacked_data = struct.unpack('!IHHHH', data[0:12])
        obj = Payload(unpacked_data[0], unpacked_data[1], unpacked_data[2], unpacked_data[3], unpacked_data[4])
        if obj.subType == 1 or obj.subType == 2:
            obj.data = struct.unpack('>' + 'H' * (obj.size // 2), data[12:12 + obj.size])
        else:
            obj.startIdx = 0
            obj.indices = 0
            obj.data = struct.unpack('>' + 'H' * (obj.size // 2), data[8:8 + obj.size])
        return obj


class QueryResponse:
    """ Query response containing data payload from heatpump. """
    """ Contains both status and config. """

    def __init__(self, action, parts):
        self.action = action
        self.parts = parts
        self.__payloads = []
        self.__status = None
        self.__config = None
        self.__deviceInfo = None

    def get_status_value(self, idx: int):
        if self.__status is None:
            return 0
        else:
            return self.__status.get_value(idx)

    def has_status_value(self, idx: int) -> bool:
        return self.__status is not None and 0 <= idx - self.__status.startIdx < len(self.__status.data)

    def has_config_value(self, idx: int) -> bool:
        return self.__config is not None and 0 <= idx - self.__config.startIdx < len(self.__config.data)

    def get_config_value(self, idx: int):
        if self.__config is None:
            return 0
        else:
            return self.__config.get_value(idx)

    def get_signed_status_value(self, idx: int):
        unsigned_int = self.get_status_value(idx)
        if unsigned_int > 32767:
            return unsigned_int - 65536
        else:
            return unsigned_int

    def get_signed_config_value(self, idx: int):
        unsigned_int = self.get_config_value(idx)
        if unsigned_int > 32767:
            return unsigned_int - 65536
        else:
            return unsigned_int

    def get_status_temperature_value(self, idx: int):
        return self.get_signed_status_value(idx) / 10

    def get_config_temperature_value(self, idx: int):
        return self.get_signed_config_value(idx) / 10

    @staticmethod
    def unpack(data):
        unpacked_data = struct.unpack('!BBH', data[0:4])
        obj = QueryResponse(unpacked_data[0], unpacked_data[1])
        idx = 4

        while idx < data.__len__():
            payload = Payload.unpack(data[idx:])
            if payload.subType == 1:
                obj.__status = payload
            elif payload.subType == 2:
                obj.__config = payload
            if payload.subType == 3:
                obj.__deviceInfo = payload
            obj.__payloads.append(payload)
            idx += payload.size + 8

        return obj


def md5_hash(text):
    """ Simple hashing of password """
    md5 = hashlib.md5()
    md5.update(text.encode())
    return md5.digest()


class ConnectionStatus(Enum):
    Disconnected = 0
    Connected = 1


class AlsavoSocketCom:
    """Authenticated UDP session with serialized requests and status acknowledgements."""

    def __init__(self):
        self.serverToken = None
        self.DSIS = None
        self.CSID = None
        self.password = None
        self.serialQ = None
        self.clientToken = None
        self.lstConfigReqTime = None
        self.client = None
        self._authenticated = False
        self._next_seq = 0

    @property
    def is_connected(self):
        return self._authenticated and self.client is not None and self.client.is_open

    def disconnect(self):
        """Release an allocated protocol session, even after a failed request."""
        client = self.client
        self._authenticated = False
        self._next_seq = 0
        if client is None:
            return
        try:
            if self.CSID is not None and self.DSIS is not None:
                # AlsavoCtrl protocol: action 7 releases the session, not pump power.
                payload = b'\x07\x00\x00\x00'
                header = PacketHeader(0x32, 0, self.CSID, self.DSIS, 0xf3, len(payload))
                client.send_now(header.pack() + payload)
                _LOGGER.debug("Sent heat pump session release CSID=%x", self.CSID)
        except OSError as err:
            # A lost socket cannot be released; preserve the original result/error.
            _LOGGER.debug("Could not release heat pump session: %s", err)
        finally:
            client.close()
            self.client = None
            self.CSID = self.DSIS = self.serverToken = self.clientToken = None
            self.password = self.serialQ = None

    def _handle_unsolicited(self, data):
        """Handle server-initiated status pushes and session resets."""
        if len(data) < 17:
            return False
        header = PacketHeader.unpack(data[:16])
        if self.CSID is None or (header.csid, header.dsid) != (self.CSID, self.DSIS):
            return False
        if header.cmd == 0xf3 and data[16] == 7:
            self._authenticated = False
            raise ConnectionError("Heat pump reset the session")
        if header.cmd == 0xf4 and not header.is_reply and data[16] == 0x0b:
            if len(data) >= 26:
                payload = b'\x0b\x01\x00\x00\x00\x02\x00\x2e\x00' + data[25:26] + b'\x00\x00'
                reply = PacketHeader(0x30, header.seq, self.CSID, self.DSIS, 0xf4, len(payload))
                self.client.send_now(reply.pack() + payload)
            return True
        return False

    async def send_and_receive(self, bytes_to_send, *, auth_response=False):
        request = PacketHeader.unpack(bytes_to_send[:16])

        def accept(data):
            if len(data) < 16:
                return False
            header = PacketHeader.unpack(data[:16])
            if header.cmd != request.cmd or header.seq != request.seq:
                return False
            if self.CSID is not None and (header.csid, header.dsid) != (self.CSID, self.DSIS):
                return False
            if request.cmd == 0xf2:
                # Authentication packets are not regular command acknowledgements.
                # Ignore a duplicated challenge while waiting for the auth result.
                return not (auth_response and data[16:20] == b'\x03\x00\x00\x00')
            return header.is_reply

        _LOGGER.debug("Sending UDP request cmd=%04x seq=%d", request.cmd, request.seq)
        response = await self.client.send_rcv(bytes_to_send, accept=accept)
        _LOGGER.debug("Received UDP response cmd=%04x seq=%d", request.cmd, request.seq)
        return response

    async def get_auth_challenge(self):
        auth_intro = AuthIntro(self.clientToken, self.serialQ)
        response = await self.send_and_receive(auth_intro.pack())
        return AuthChallenge.unpack(response[0])

    async def send_auth_response(self, ctx):
        resp = AuthResponse(self.CSID, self.DSIS, ctx.digest())
        return await self.send_and_receive(resp.pack(), auth_response=True)

    async def send_and_rcv_packet(self, payload: bytes, cmd=0xf4):
        if not self.is_connected:
            raise ConnectionError("Heat pump session is not authenticated")
        seq = self._next_seq
        response = await self.send_and_receive(
            PacketHeader(0x32, seq, self.CSID, self.DSIS, cmd, len(payload)).pack() + payload
        )
        self._next_seq = (seq + 1) & 0xffff
        return response

    async def query_all(self):
        """ Query all information from the heat pump """
        _LOGGER.debug("socket.query_all")
        resp = await self.send_and_rcv_packet(b'\x08\x01\x00\x00\x00\x02\x00\x2e\xff\xff\x00\x00')
        self.lstConfigReqTime = datetime.now()
        if resp is None:
            raise ConnectionError("query_all: no response")
        return QueryResponse.unpack(resp[0][16:])

    async def set_config(self, idx: int, value: int):
        """ Set configuration values on the heat pump """
        _LOGGER.debug(f"socket.set_config({idx}, {value})")
        idx_h = ((idx >> 8) & 0xff).to_bytes(1, 'big')
        idx_l = (idx & 0xff).to_bytes(1, 'big')
        val_h = ((value >> 8) & 0xff).to_bytes(1, 'big')
        val_l = (value & 0xff).to_bytes(1, 'big')
        # Wait for the controller's reply before reusing the session.
        await self.send_and_rcv_packet(b'\x09\x01\x00\x00\x00\x02\x00\x2e\x00\x02\x00\x04' + idx_h + idx_l + val_h + val_l)

    async def connect(self, server_ip, server_port, serial, password):
        _LOGGER.debug("Connecting to Alsavo Pro")

        self.disconnect()
        self.clientToken = random.randint(0, 65535)
        self.serialQ = serial
        self.password = password
        self.client = UDPClient(server_ip, server_port, self._handle_unsolicited)

        _LOGGER.debug("Asking for auth challenge")
        try:
            auth_challenge = await self.get_auth_challenge()
        except TimeoutError as err:
            raise TimeoutError(f"initial challenge: {err}") from err

        if not auth_challenge.is_authorized:
            raise ConnectionError("Invalid auth challenge packet (pump offline?), disconnecting")

        self.CSID = auth_challenge.hdr.csid
        self.DSIS = auth_challenge.hdr.dsid
        self.serverToken = auth_challenge.serverToken

        _LOGGER.debug("Received handshake, CSID=%x, DSID=%x", self.CSID, self.DSIS)

        ctx = hashlib.md5()
        ctx.update(self.clientToken.to_bytes(4, "big"))
        ctx.update(self.serverToken.to_bytes(4, "big"))
        ctx.update(md5_hash(self.password))

        try:
            response = await self.send_auth_response(ctx)
        except TimeoutError as err:
            raise TimeoutError(f"authentication reply: {err}") from err

        if response is None or response[0].__len__() == 0:
            raise ConnectionError("Server not responding to auth response, disconnecting.")

        act = int.from_bytes(response[0][16:20], byteorder='little')
        if act != 0x00000005:
            raise ConnectionError("Server returned error in auth, disconnecting")

        self._authenticated = True
        _LOGGER.debug("Authenticated UDP session established CSID=%x", self.CSID)
