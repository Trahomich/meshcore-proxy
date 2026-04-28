import asyncio
import logging
import struct
import time
from typing import Any, Callable, Optional

from pymc_core.companion.constants import (
    CMD_ADD_UPDATE_CONTACT,
    CMD_APP_START,
    CMD_DEVICE_QUERY,
    CMD_EXPORT_CONTACT,
    CMD_EXPORT_PRIVATE_KEY,
    CMD_GET_ADVERT_PATH,
    CMD_GET_AUTOADD_CONFIG,
    CMD_GET_BATT_AND_STORAGE,
    CMD_GET_CHANNEL,
    CMD_GET_CONTACTS,
    CMD_GET_CUSTOM_VARS,
    CMD_GET_DEVICE_TIME,
    CMD_GET_STATS,
    CMD_IMPORT_CONTACT,
    CMD_LOGOUT,
    CMD_REMOVE_CONTACT,
    CMD_RESET_PATH,
    CMD_SEND_BINARY_REQ,
    CMD_SEND_CHANNEL_TXT_MSG,
    CMD_SEND_CONTROL_DATA,
    CMD_SEND_LOGIN,
    CMD_SEND_PATH_DISCOVERY_REQ,
    CMD_SEND_SELF_ADVERT,
    CMD_SEND_STATUS_REQ,
    CMD_SEND_TELEMETRY_REQ,
    CMD_SEND_TRACE_PATH,
    CMD_SEND_TXT_MSG,
    CMD_SET_ADVERT_LATLON,
    CMD_SET_ADVERT_NAME,
    CMD_SET_AUTOADD_CONFIG,
    CMD_SET_CHANNEL,
    CMD_SET_CUSTOM_VAR,
    CMD_SET_DEVICE_TIME,
    CMD_SET_FLOOD_SCOPE,
    CMD_SET_OTHER_PARAMS,
    CMD_SET_RADIO_PARAMS,
    CMD_SET_RADIO_TX_POWER,
    CMD_SET_TUNING_PARAMS,
    CMD_SET_PATH_HASH_MODE,
    CMD_SHARE_CONTACT,
    CMD_SYNC_NEXT_MESSAGE,
    PUSH_CODE_ADVERT,
    PUSH_CODE_BINARY_RESPONSE,
    PUSH_CODE_CONTROL_DATA,
    PUSH_CODE_CONTACT_DELETED,
    PUSH_CODE_CONTACTS_FULL,
    PUSH_CODE_LOGIN_FAIL,
    PUSH_CODE_LOGIN_SUCCESS,
    PUSH_CODE_LOG_RX_DATA,
    PUSH_CODE_MSG_WAITING,
    PUSH_CODE_NEW_ADVERT,
    PUSH_CODE_PATH_DISCOVERY_RESPONSE,
    PUSH_CODE_PATH_UPDATED,
    PUSH_CODE_RAW_DATA,
    PUSH_CODE_SEND_CONFIRMED,
    PUSH_CODE_STATUS_RESPONSE,
    PUSH_CODE_TELEMETRY_RESPONSE,
    PUSH_CODE_TRACE_DATA,
    RESP_CODE_ADVERT_PATH,
    RESP_CODE_AUTOADD_CONFIG,
    RESP_CODE_BATT_AND_STORAGE,
    RESP_CODE_CHANNEL_INFO,
    RESP_CODE_CONTACT,
    RESP_CODE_CONTACTS_START,
    RESP_CODE_CURR_TIME,
    RESP_CODE_CUSTOM_VARS,
    RESP_CODE_DEVICE_INFO,
    RESP_CODE_END_OF_CONTACTS,
    RESP_CODE_ERR,
    RESP_CODE_EXPORT_CONTACT,
    RESP_CODE_NO_MORE_MESSAGES,
    RESP_CODE_OK,
    RESP_CODE_SELF_INFO,
    RESP_CODE_SENT,
    RESP_CODE_STATS,
    RESP_CODE_TUNING_PARAMS,
    RESP_CODE_PRIVATE_KEY,
    STATS_TYPE_CORE,
    STATS_TYPE_PACKETS,
    STATS_TYPE_RADIO,
)

logger = logging.getLogger("frame_client")


class CompanionFrameClient:
    def __init__(self, host: str, port: int, hub: Any):
        self._host = host
        self._port = port
        self._hub = hub
        self._reader: Optional[asyncio.StreamReader] = None
        self._writer: Optional[asyncio.StreamWriter] = None
        self._read_task: Optional[asyncio.Task] = None
        self._running = False
        self._connected = False
        self._reconnect_delay = 1.0
        self._max_reconnect_delay = 30.0

        self._self_info: dict = {}
        self._contacts: list[dict] = []
        self._channels: dict[int, dict] = {}
        self._device_info: dict = {}
        self._public_key: bytes = b""
        self._app_target_ver = 10

        self._pending_commands: list[asyncio.Future] = []
        self._cmd_counter = 0
        self._contact_futures: list[asyncio.Future] = []

    @property
    def is_connected(self) -> bool:
        return self._connected

    def get_self_info(self) -> dict:
        return dict(self._self_info)

    def get_contacts(self) -> list[dict]:
        return list(self._contacts)

    def get_channels(self) -> dict[int, dict]:
        return dict(self._channels)

    async def start(self) -> None:
        self._running = True
        self._read_task = asyncio.create_task(self._connection_loop())
        logger.info(
            "CompanionFrameClient started, target: %s:%d", self._host, self._port
        )

    async def stop(self) -> None:
        self._running = False
        if self._read_task:
            self._read_task.cancel()
            try:
                await self._read_task
            except asyncio.CancelledError:
                pass
        await self._close_connection()
        logger.info("CompanionFrameClient stopped")

    async def _connection_loop(self) -> None:
        while self._running:
            reader_task = None
            try:
                await self._connect()
                reader_task = asyncio.create_task(self._read_loop())
                await self._send_app_start()
                await reader_task
            except asyncio.CancelledError:
                if reader_task and not reader_task.done():
                    reader_task.cancel()
                return
            except Exception as e:
                logger.warning("Connection error: %s", e)
            finally:
                if reader_task and not reader_task.done():
                    reader_task.cancel()
                await self._close_connection()

            if not self._running:
                break

            logger.info("Reconnecting in %.1fs...", self._reconnect_delay)
            await self._hub.broadcast(
                "connection_status", {"connected": False, "host": self._host}
            )
            try:
                await asyncio.sleep(self._reconnect_delay)
            except asyncio.CancelledError:
                return
            self._reconnect_delay = min(
                self._reconnect_delay * 2, self._max_reconnect_delay
            )

    async def _connect(self) -> None:
        logger.info("Connecting to %s:%d...", self._host, self._port)
        self._reader, self._writer = await asyncio.open_connection(
            self._host, self._port
        )
        self._connected = True
        self._reconnect_delay = 1.0
        logger.info("Connected to %s:%d", self._host, self._port)
        await self._hub.broadcast(
            "connection_status", {"connected": True, "host": self._host}
        )

    async def _close_connection(self) -> None:
        self._connected = False
        if self._writer:
            try:
                self._writer.close()
                await self._writer.wait_closed()
            except Exception:
                pass
        self._reader = None
        self._writer = None

    async def _send_frame(self, payload: bytes) -> None:
        if not self._writer:
            raise ConnectionError("Not connected")
        frame = bytes([0x3C]) + struct.pack("<H", len(payload)) + payload
        self._writer.write(frame)
        await self._writer.drain()

    async def _read_frame(self) -> Optional[bytes]:
        if not self._reader:
            return None
        try:
            prefix = await self._reader.read(1)
            if not prefix:
                return None
            if prefix[0] != 0x3E:
                return None
            len_bytes = await self._reader.readexactly(2)
            frame_len = struct.unpack("<H", len_bytes)[0]
            if frame_len > 172:
                return None
            payload = await self._reader.readexactly(frame_len)
            return payload
        except asyncio.IncompleteReadError:
            return None

    async def _read_loop(self) -> None:
        while self._running and self._connected:
            payload = await self._read_frame()
            if payload is None:
                logger.warning("Read loop: connection lost")
                break
            try:
                await self._handle_frame(payload)
            except Exception as e:
                logger.error("Error handling frame: %s", e, exc_info=True)

    async def _handle_frame(self, payload: bytes) -> None:
        if not payload:
            return
        code = payload[0]
        data = payload[1:]
        logger.debug("RX frame: code=0x%02x len=%d", code, len(data))

        if code == RESP_CODE_SELF_INFO:
            await self._handle_self_info(data)
        elif code == RESP_CODE_DEVICE_INFO:
            await self._handle_device_info(data)
        elif code == RESP_CODE_OK:
            logger.info("RX OK, pending=%d", len(self._pending_commands))
            self._resolve_pending_command("ok", {})
        elif code == RESP_CODE_ERR:
            err_code = data[0] if data else 0
            logger.info(
                "RX ERR code=%d, pending=%d", err_code, len(self._pending_commands)
            )
            self._resolve_pending_command("error", {"error_code": err_code})
        elif code == RESP_CODE_SENT:
            is_flood = data[0] if data else 0
            ack = struct.unpack("<I", data[1:5])[0] if len(data) >= 5 else 0
            timeout = struct.unpack("<I", data[5:9])[0] if len(data) >= 9 else 0
            self._resolve_pending_command(
                "sent", {"is_flood": is_flood, "ack": ack, "timeout": timeout}
            )
        elif code == RESP_CODE_CONTACTS_START:
            count = struct.unpack("<I", data[:4])[0] if len(data) >= 4 else 0
            self._contacts = []
            logger.info("Receiving %d contacts...", count)
        elif code == RESP_CODE_CONTACT:
            contact = self._parse_contact(data)
            if contact:
                self._contacts.append(contact)
        elif code == RESP_CODE_END_OF_CONTACTS:
            most_recent = struct.unpack("<I", data[:4])[0] if len(data) >= 4 else 0
            logger.info("Contacts sync complete: %d contacts", len(self._contacts))
            for fut in self._contact_futures:
                if not fut.done():
                    fut.set_result(list(self._contacts))
            self._contact_futures.clear()
            await self._hub.broadcast("contacts_synced", {"count": len(self._contacts)})
        elif code == RESP_CODE_NO_MORE_MESSAGES:
            self._resolve_pending_command("no_messages", {})
        elif code in (7, 16):
            await self._handle_contact_message(code, data)
        elif code in (8, 17):
            await self._handle_channel_message(code, data)
        elif code == RESP_CODE_CHANNEL_INFO:
            self._handle_channel_info(data)
        elif code == RESP_CODE_CURR_TIME:
            ts = struct.unpack("<I", data[:4])[0] if len(data) >= 4 else 0
            self._resolve_pending_command("time", {"timestamp": ts})
        elif code == RESP_CODE_EXPORT_CONTACT:
            self._handle_export_contact(data)
        elif code == RESP_CODE_BATT_AND_STORAGE:
            self._handle_batt_storage(data)
        elif code == RESP_CODE_PRIVATE_KEY:
            self._resolve_pending_command("private_key", {"key": data.hex()})
        elif code == RESP_CODE_CUSTOM_VARS:
            csv_text = data.decode("utf-8", errors="replace") if data else ""
            self._resolve_pending_command("custom_vars", {"vars": csv_text})
        elif code == RESP_CODE_ADVERT_PATH:
            self._resolve_pending_command("advert_path", {"data": data.hex()})
        elif code == RESP_CODE_TUNING_PARAMS:
            self._resolve_pending_command("tuning_params", {"data": data.hex()})
        elif code == RESP_CODE_STATS:
            self._resolve_pending_command(
                "stats", {"data": data.hex(), "type": data[0] if data else 0}
            )
        elif code == RESP_CODE_AUTOADD_CONFIG:
            cfg = data[0] if data else 0
            self._resolve_pending_command("autoadd_config", {"config": cfg})
        elif code in (PUSH_CODE_ADVERT, PUSH_CODE_NEW_ADVERT):
            await self._handle_advert_push(code, data)
        elif code == PUSH_CODE_MSG_WAITING:
            await self._sync_all_messages()
        elif code == PUSH_CODE_SEND_CONFIRMED:
            crc = struct.unpack("<I", data[:4])[0] if len(data) >= 4 else 0
            await self._hub.broadcast("send_confirmed", {"crc": crc})
        elif code == PUSH_CODE_PATH_UPDATED:
            pk = data[:32].hex() if len(data) >= 32 else ""
            await self._hub.broadcast("contact_path_updated", {"public_key": pk})
        elif code == PUSH_CODE_CONTACT_DELETED:
            pk = data[:32].hex() if len(data) >= 32 else ""
            await self._hub.broadcast("contact_deleted", {"public_key": pk})
        elif code == PUSH_CODE_CONTACTS_FULL:
            await self._hub.broadcast("contacts_full", {})
        elif code == PUSH_CODE_LOGIN_SUCCESS:
            is_admin = data[0] if data else 0
            pk_prefix = data[1:7].hex() if len(data) >= 7 else ""
            await self._hub.broadcast(
                "login_success", {"is_admin": is_admin, "public_key_prefix": pk_prefix}
            )
        elif code == PUSH_CODE_LOGIN_FAIL:
            pk_prefix = data[1:7].hex() if len(data) >= 7 else ""
            await self._hub.broadcast("login_fail", {"public_key_prefix": pk_prefix})
        elif code == PUSH_CODE_STATUS_RESPONSE:
            pk_prefix = data[1:7].hex() if len(data) >= 7 else ""
            raw = data[7:].hex() if len(data) > 7 else ""
            await self._hub.broadcast(
                "status_response", {"public_key_prefix": pk_prefix, "raw": raw}
            )
        elif code == PUSH_CODE_TELEMETRY_RESPONSE:
            pk_prefix = data[1:7].hex() if len(data) >= 7 else ""
            raw = data[7:].hex() if len(data) > 7 else ""
            await self._hub.broadcast(
                "telemetry_response", {"public_key_prefix": pk_prefix, "raw": raw}
            )
        elif code == PUSH_CODE_BINARY_RESPONSE:
            raw = data.hex()
            await self._hub.broadcast("binary_response", {"raw": raw})
        elif code == PUSH_CODE_CONTROL_DATA:
            await self._hub.broadcast("control_data", {"raw": data.hex()})
        elif code == PUSH_CODE_PATH_DISCOVERY_RESPONSE:
            await self._hub.broadcast("path_discovery_response", {"raw": data.hex()})
        elif code == PUSH_CODE_TRACE_DATA:
            await self._hub.broadcast("trace_data", {"raw": data.hex()})
        elif code == PUSH_CODE_RAW_DATA:
            await self._hub.broadcast("raw_data", {"raw": data.hex()})
        elif code == PUSH_CODE_LOG_RX_DATA:
            pass
        else:
            logger.debug("Unhandled frame code: 0x%02x len=%d", code, len(data))

    def _resolve_pending_command(self, result_type: str, data: dict) -> None:
        while self._pending_commands:
            fut = self._pending_commands.pop(0)
            if not fut.done():
                fut.set_result({"type": result_type, **data})
                return

    async def _wait_command_response(self, timeout: float = 10.0) -> Optional[dict]:
        fut = asyncio.get_event_loop().create_future()
        self._cmd_counter += 1
        self._pending_commands.append(fut)
        logger.info(
            "Waiting for command response (pending=%d)",
            len(self._pending_commands),
        )
        try:
            return await asyncio.wait_for(fut, timeout=timeout)
        except asyncio.TimeoutError:
            if fut in self._pending_commands:
                self._pending_commands.remove(fut)
            logger.warning(
                "Command response timeout (pending=%d)", len(self._pending_commands)
            )
            return {"type": "timeout"}

    async def _send_and_wait(
        self, payload: bytes, timeout: float = 10.0
    ) -> Optional[dict]:
        fut = asyncio.get_event_loop().create_future()
        self._pending_commands.append(fut)
        await self._send_frame(payload)
        try:
            return await asyncio.wait_for(fut, timeout=timeout)
        except asyncio.TimeoutError:
            if fut in self._pending_commands:
                self._pending_commands.remove(fut)
            return {"type": "timeout"}

    # ----- App start and init -----

    async def _send_app_start(self) -> None:
        payload = bytes([CMD_APP_START, self._app_target_ver])
        await self._send_frame(payload)
        logger.info("Sent APP_START (ver=%d)", self._app_target_ver)

        await asyncio.sleep(0.5)

        try:
            await self._send_frame(bytes([CMD_EXPORT_CONTACT]))
            await asyncio.sleep(0.3)
        except Exception as e:
            logger.warning("Failed to export self: %s", e)

        try:
            payload = bytes([CMD_DEVICE_QUERY, self._app_target_ver])
            await self._send_frame(payload)
            await asyncio.sleep(0.3)
        except Exception as e:
            logger.warning("Failed to send device query: %s", e)

        try:
            await self._request_contacts()
        except Exception as e:
            logger.warning("Failed initial contacts sync: %s", e)

        try:
            await self._request_all_channels()
        except Exception as e:
            logger.warning("Failed initial channels sync: %s", e)

        logger.info(
            "Init complete: %d contacts, %d channels",
            len(self._contacts),
            len(self._channels),
        )

    async def _request_contacts(self) -> list[dict]:
        payload = bytes([CMD_GET_CONTACTS]) + struct.pack("<I", 0)
        await self._send_frame(payload)
        fut = asyncio.get_event_loop().create_future()
        self._contact_futures.append(fut)
        try:
            return await asyncio.wait_for(fut, timeout=15.0)
        except asyncio.TimeoutError:
            return list(self._contacts)

    async def _request_all_channels(self) -> None:
        self._channels.clear()
        max_channels = self._device_info.get("max_channels", 40)
        logger.info("Requesting %d channels...", max_channels)
        for idx in range(max_channels):
            payload = bytes([CMD_GET_CHANNEL, idx])
            await self._send_frame(payload)
            await asyncio.sleep(0.05)
        await asyncio.sleep(1.0)
        logger.info("Channels received: %d", len(self._channels))

    # ----- Frame parsers -----

    async def _handle_self_info(self, data: bytes) -> None:
        if len(data) < 42:
            return
        adv_type = data[0]
        tx_power = data[1]
        self._public_key = data[4:36]
        lat = struct.unpack_from("<i", data, 36)[0] / 1e6
        lon = struct.unpack_from("<i", data, 40)[0] / 1e6
        freq_khz = struct.unpack_from("<I", data, 47)[0] if len(data) >= 51 else 0
        bw = struct.unpack_from("<I", data, 51)[0] if len(data) >= 55 else 0
        sf = data[55] if len(data) > 55 else 0
        cr = data[56] if len(data) > 56 else 0
        name_end = data.find(b"\x00", 57) if len(data) > 57 else 57
        if name_end < 0:
            name_end = len(data)
        name = data[57:name_end].decode("utf-8", errors="replace")
        self._self_info = {
            "public_key": self._public_key.hex(),
            "name": name,
            "adv_type": adv_type,
            "tx_power_dbm": tx_power,
            "latitude": lat,
            "longitude": lon,
            "frequency_hz": freq_khz * 1000 if freq_khz else 0,
            "bandwidth_hz": bw,
            "spreading_factor": sf,
            "coding_rate": cr,
        }
        logger.info("Self info: name=%s key=%s...", name, self._public_key.hex()[:16])
        await self._hub.broadcast("self_info", self._self_info)

    async def _handle_device_info(self, data: bytes) -> None:
        if len(data) < 4:
            return
        self._device_info = {
            "firmware_ver": data[0],
            "max_contacts": data[1] * 2,
            "max_channels": data[2],
        }
        logger.info("Device info: %s", self._device_info)

    def _parse_contact(self, data: bytes) -> Optional[dict]:
        try:
            if len(data) < 32:
                return None
            pubkey = data[0:32]
            adv_type = data[32]
            flags = data[33]
            out_path_len = data[34]
            out_path = data[35 : 35 + 64]
            name_raw = data[35 + 64 : 35 + 64 + 32]
            name = name_raw.split(b"\x00")[0].decode("utf-8", errors="replace")
            offset = 35 + 64 + 32
            last_advert = (
                struct.unpack_from("<I", data, offset)[0]
                if len(data) >= offset + 4
                else 0
            )
            gps_lat = (
                struct.unpack_from("<i", data, offset + 4)[0] / 1e6
                if len(data) >= offset + 8
                else 0.0
            )
            gps_lon = (
                struct.unpack_from("<i", data, offset + 8)[0] / 1e6
                if len(data) >= offset + 12
                else 0.0
            )
            lastmod = (
                struct.unpack_from("<I", data, offset + 12)[0]
                if len(data) >= offset + 16
                else 0
            )
            return {
                "public_key": pubkey.hex(),
                "name": name,
                "adv_type": adv_type,
                "flags": flags,
                "out_path_len": out_path_len,
                "out_path": out_path.hex(),
                "last_advert_timestamp": last_advert,
                "lastmod": lastmod,
                "gps_lat": gps_lat,
                "gps_lon": gps_lon,
            }
        except Exception as e:
            logger.error("Error parsing contact: %s", e)
            return None

    def _handle_channel_info(self, data: bytes) -> None:
        if len(data) < 2:
            return
        idx = data[0]
        name_raw = data[1:33]
        name = name_raw.split(b"\x00")[0].decode("utf-8", errors="replace")
        secret = data[33:49] if len(data) >= 49 else data[33:]
        logger.debug("Channel info: idx=%d name='%s' data_len=%d", idx, name, len(data))
        if name:
            self._channels[idx] = {
                "index": idx,
                "name": name,
                "secret_len": len(secret),
            }
        elif idx in self._channels:
            del self._channels[idx]

    def _handle_export_contact(self, data: bytes) -> None:
        if len(data) < 33:
            return
        pubkey = data[0:32]
        if not self._public_key and len(pubkey) == 32:
            self._public_key = pubkey
            self._self_info["public_key"] = pubkey.hex()
            logger.info("Self pubkey: %s...", pubkey.hex()[:16])

    async def _sync_all_messages(self) -> None:
        while self._connected:
            await self._send_frame(bytes([CMD_SYNC_NEXT_MESSAGE]))
            payload = await self._read_frame()
            if payload is None:
                break
            code = payload[0]
            if code == RESP_CODE_NO_MORE_MESSAGES:
                break
            await self._handle_frame(payload)

    def _find_contact_name_by_prefix(self, prefix: bytes) -> str:
        for c in self._contacts:
            pk = c.get("public_key", "")
            if len(pk) >= 12 and pk[:12] == prefix.hex():
                return c.get("name", "")
        return prefix.hex()

    async def _handle_contact_message(self, code: int, data: bytes) -> None:
        try:
            if code == 16:
                snr = data[0] if len(data) >= 1 else 0
                prefix = data[3:9]
                path_len = data[9] if len(data) > 9 else 0
                txt_type = data[10] if len(data) > 10 else 0
                ts = struct.unpack_from("<I", data, 11)[0] if len(data) >= 15 else 0
                text = data[15:].decode("utf-8", errors="replace").rstrip("\x00")
            else:
                prefix = data[0:6]
                path_len = data[6] if len(data) >= 7 else 0
                txt_type = data[7] if len(data) >= 8 else 0
                ts = struct.unpack_from("<I", data, 8)[0] if len(data) >= 12 else 0
                text = data[12:].decode("utf-8", errors="replace").rstrip("\x00")
            if ts == 0:
                ts = int(time.time())
            sender = self._find_contact_name_by_prefix(prefix)
            await self._hub.broadcast(
                "message_received",
                {
                    "sender_key_prefix": prefix.hex(),
                    "sender_name": sender,
                    "text": text,
                    "timestamp": ts,
                    "txt_type": txt_type,
                    "path_len": path_len,
                },
            )
            logger.info("DM from %s: %s", sender, text[:80])
        except Exception as e:
            logger.error("Error parsing contact message: %s", e)

    async def _handle_channel_message(self, code: int, data: bytes) -> None:
        try:
            if code == 17:
                snr = data[0] if len(data) >= 1 else 0
                channel_idx = data[3] if len(data) >= 4 else 0
                path_len = data[4] if len(data) >= 5 else 0
                txt_type = data[5] if len(data) >= 6 else 0
                ts = struct.unpack_from("<I", data, 6)[0] if len(data) >= 10 else 0
                text = data[10:].decode("utf-8", errors="replace").rstrip("\x00")
            else:
                channel_idx = data[0]
                path_len = data[1] if len(data) >= 2 else 0
                txt_type = data[2] if len(data) >= 3 else 0
                ts = struct.unpack_from("<I", data, 3)[0] if len(data) >= 7 else 0
                text = data[7:].decode("utf-8", errors="replace").rstrip("\x00")
            if ts == 0:
                ts = int(time.time())
            ch_name = ""
            ch = self._channels.get(channel_idx)
            if ch:
                ch_name = ch.get("name", "")
            await self._hub.broadcast(
                "channel_message_received",
                {
                    "channel_name": ch_name,
                    "channel_idx": channel_idx,
                    "text": text,
                    "timestamp": ts,
                    "path_len": path_len,
                },
            )
            logger.info(
                "Channel[%s] message: ts=%d text=%s",
                ch_name or str(channel_idx),
                ts,
                text[:80],
            )
        except Exception as e:
            logger.error("Error parsing channel message: %s", e)

    async def _handle_advert_push(self, code: int, data: bytes) -> None:
        try:
            if code == PUSH_CODE_NEW_ADVERT and len(data) >= 71:
                pubkey = data[0:32]
                adv_type = data[32]
                flags = data[33]
                out_path_len = data[34]
                out_path = data[35 : 35 + 64]
                name_raw = data[35 + 64 : 35 + 64 + 32]
                name = name_raw.split(b"\x00")[0].decode("utf-8", errors="replace")
                await self._hub.broadcast(
                    "advert_received",
                    {
                        "public_key": pubkey.hex(),
                        "name": name,
                        "adv_type": adv_type,
                        "flags": flags,
                        "out_path_len": out_path_len,
                    },
                )
                existing = next(
                    (c for c in self._contacts if c["public_key"] == pubkey.hex()), None
                )
                if existing:
                    existing["name"] = name
                    existing["adv_type"] = adv_type
                    existing["flags"] = flags
            elif code == PUSH_CODE_ADVERT and len(data) >= 32:
                pubkey = data[:32]
                logger.debug("Advert push: %s...", pubkey.hex()[:12])
        except Exception as e:
            logger.error("Error parsing advert push: %s", e)

    # ----- Public API commands -----

    async def send_text_message(
        self, pubkey_hex: str, text: str, txt_type: int = 0
    ) -> dict:
        if not self._connected:
            return {"success": False, "error": "Not connected"}
        try:
            pubkey = bytes.fromhex(pubkey_hex)
        except ValueError:
            return {"success": False, "error": "Invalid public key"}
        if len(pubkey) < 6:
            return {"success": False, "error": "Public key too short"}
        text_bytes = text.encode("utf-8")
        attempt = 0
        ts = struct.pack("<I", int(time.time()))
        payload = (
            bytes([CMD_SEND_TXT_MSG, txt_type, attempt]) + ts + pubkey[:6] + text_bytes
        )
        result = await self._send_and_wait(payload, timeout=15.0)
        if result and result.get("type") == "sent":
            return {
                "success": True,
                "is_flood": result.get("is_flood", 0) == 1,
                "ack": result.get("ack"),
                "timeout": result.get("timeout"),
            }
        elif result and result.get("type") == "error":
            return {
                "success": False,
                "error": f"Device error code: {result.get('error_code')}",
            }
        elif result and result.get("type") == "timeout":
            return {"success": False, "error": "Timeout waiting for response"}
        return {"success": False, "error": "Unexpected response"}

    async def send_channel_message(self, channel_idx: int, text: str) -> dict:
        if not self._connected:
            return {"success": False, "error": "Not connected"}
        text_bytes = text.encode("utf-8")
        ts = struct.pack("<I", int(time.time()))
        payload = bytes([CMD_SEND_CHANNEL_TXT_MSG, 0, channel_idx]) + ts + text_bytes
        result = await self._send_and_wait(payload, timeout=10.0)
        if result and result.get("type") == "ok":
            return {"success": True}
        elif result and result.get("type") == "error":
            return {
                "success": False,
                "error": f"Device error code: {result.get('error_code')}",
            }
        return {"success": False, "error": "Timeout or unexpected response"}

    async def sync_next_message(self) -> Optional[dict]:
        if not self._connected:
            return None
        payload = bytes([CMD_SYNC_NEXT_MESSAGE])
        await self._send_frame(payload)
        await asyncio.sleep(0.5)
        return None

    async def advertise(self) -> dict:
        if not self._connected:
            return {"success": False, "error": "Not connected"}
        payload = bytes([CMD_SEND_SELF_ADVERT, 1])
        result = await self._send_and_wait(payload, timeout=10.0)
        if result and result.get("type") == "ok":
            return {"success": True}
        return {"success": False, "error": "Failed"}

    async def get_time(self) -> dict:
        if not self._connected:
            return {"success": False, "error": "Not connected"}
        result = await self._send_and_wait(bytes([CMD_GET_DEVICE_TIME]), timeout=5.0)
        if result and result.get("type") == "time":
            return {"success": True, "timestamp": result.get("timestamp", 0)}
        return {"success": False, "error": "Failed"}

    async def set_time(self, timestamp: int | None = None) -> dict:
        if not self._connected:
            return {"success": False, "error": "Not connected"}
        if timestamp is None:
            timestamp = int(time.time())
        payload = bytes([CMD_SET_DEVICE_TIME]) + struct.pack("<I", timestamp)
        result = await self._send_and_wait(payload, timeout=5.0)
        if result and result.get("type") == "ok":
            return {"success": True, "timestamp": timestamp}
        elif result and result.get("type") == "time":
            return {"success": True, "timestamp": result.get("timestamp", timestamp)}
        return {
            "success": False,
            "error": f"Not supported by device (err={result.get('error_code')})",
        }

    async def set_name(self, name: str) -> dict:
        if not self._connected:
            return {"success": False, "error": "Not connected"}
        name_bytes = name.encode("utf-8")[:31]
        payload = bytes([CMD_SET_ADVERT_NAME]) + name_bytes
        result = await self._send_and_wait(payload, timeout=5.0)
        if result and result.get("type") == "ok":
            self._self_info["name"] = name
            return {"success": True}
        return {"success": False, "error": "Failed"}

    async def remove_contact(self, pubkey_hex: str) -> dict:
        if not self._connected:
            return {"success": False, "error": "Not connected"}
        try:
            pubkey = bytes.fromhex(pubkey_hex)
        except ValueError:
            return {"success": False, "error": "Invalid public key"}
        payload = bytes([CMD_REMOVE_CONTACT]) + pubkey[:32]
        result = await self._send_and_wait(payload, timeout=5.0)
        if result and result.get("type") == "ok":
            self._contacts = [
                c for c in self._contacts if c["public_key"] != pubkey_hex
            ]
            return {"success": True}
        return {"success": False, "error": "Failed"}

    async def set_channel(self, idx: int, name: str, secret: bytes) -> dict:
        if not self._connected:
            return {"success": False, "error": "Not connected"}
        name_bytes = name.encode("utf-8")[:32].ljust(32, b"\x00")
        secret_padded = secret[:32].ljust(32, b"\x00")
        payload = bytes([CMD_SET_CHANNEL, idx]) + name_bytes + secret_padded
        result = await self._send_and_wait(payload, timeout=5.0)
        if result and result.get("type") == "ok":
            return {"success": True}
        return {"success": False, "error": "Failed"}

    async def refresh_contacts(self) -> list[dict]:
        if not self._connected:
            return list(self._contacts)
        return await self._request_contacts()

    def get_node_info(self) -> dict:
        info = dict(self._self_info)
        info["connected"] = self._connected
        info["device"] = self._device_info
        return info

    def _handle_batt_storage(self, data: bytes) -> None:
        batt_mv = struct.unpack_from("<H", data, 0)[0] if len(data) >= 2 else 0
        used_kb = struct.unpack_from("<I", data, 2)[0] if len(data) >= 6 else 0
        total_kb = struct.unpack_from("<I", data, 6)[0] if len(data) >= 10 else 0
        self._resolve_pending_command(
            "batt_storage",
            {"battery_mv": batt_mv, "used_kb": used_kb, "total_kb": total_kb},
        )

    # ----- New API commands -----

    async def set_latlon(self, lat: float, lon: float) -> dict:
        if not self._connected:
            return {"success": False, "error": "Not connected"}
        lat_i = int(lat * 1e6)
        lon_i = int(lon * 1e6)
        payload = bytes([CMD_SET_ADVERT_LATLON]) + struct.pack("<ii", lat_i, lon_i)
        result = await self._send_and_wait(payload, timeout=5.0)
        if result and result.get("type") == "ok":
            return {"success": True}
        return {"success": False, "error": _err(result)}

    async def get_battery_storage(self) -> dict:
        if not self._connected:
            return {"success": False, "error": "Not connected"}
        result = await self._send_and_wait(
            bytes([CMD_GET_BATT_AND_STORAGE]), timeout=5.0
        )
        if result and result.get("type") == "batt_storage":
            return {"success": True, **result}
        return {"success": False, "error": _err(result)}

    async def get_stats(self, stats_type: int = STATS_TYPE_PACKETS) -> dict:
        if not self._connected:
            return {"success": False, "error": "Not connected"}
        result = await self._send_and_wait(
            bytes([CMD_GET_STATS, stats_type]), timeout=5.0
        )
        if result and result.get("type") == "stats":
            raw = bytes.fromhex(result["data"])
            parsed = self._parse_stats(stats_type, raw[1:])
            return {"success": True, "stats_type": stats_type, **parsed}
        return {"success": False, "error": _err(result)}

    def _parse_stats(self, stats_type: int, data: bytes) -> dict:
        try:
            if stats_type == STATS_TYPE_CORE and len(data) >= 11:
                return {
                    "battery_mv": struct.unpack_from("<H", data, 0)[0],
                    "uptime_secs": struct.unpack_from("<I", data, 2)[0],
                    "errors": struct.unpack_from("<H", data, 6)[0],
                    "queue_len": data[8],
                }
            elif stats_type == STATS_TYPE_RADIO and len(data) >= 12:
                return {
                    "noise_floor": struct.unpack_from("<h", data, 0)[0],
                    "last_rssi": struct.unpack_from("<b", data, 2)[0],
                    "last_snr_scaled": struct.unpack_from("<b", data, 3)[0],
                    "tx_air_secs": struct.unpack_from("<I", data, 4)[0],
                    "rx_air_secs": struct.unpack_from("<I", data, 8)[0],
                }
            elif stats_type == STATS_TYPE_PACKETS and len(data) >= 28:
                return {
                    "recv": struct.unpack_from("<I", data, 0)[0],
                    "sent": struct.unpack_from("<I", data, 4)[0],
                    "flood_tx": struct.unpack_from("<I", data, 8)[0],
                    "direct_tx": struct.unpack_from("<I", data, 12)[0],
                    "flood_rx": struct.unpack_from("<I", data, 16)[0],
                    "direct_rx": struct.unpack_from("<I", data, 20)[0],
                    "recv_errors": struct.unpack_from("<I", data, 24)[0],
                }
        except Exception:
            pass
        return {"raw": data.hex()}

    async def set_radio_params(self, freq_khz: int, bw: int, sf: int, cr: int) -> dict:
        if not self._connected:
            return {"success": False, "error": "Not connected"}
        payload = (
            bytes([CMD_SET_RADIO_PARAMS])
            + struct.pack("<II", freq_khz, bw)
            + bytes([sf, cr])
        )
        result = await self._send_and_wait(payload, timeout=5.0)
        if result and result.get("type") == "ok":
            return {"success": True}
        return {"success": False, "error": _err(result)}

    async def set_tx_power(self, power_dbm: int) -> dict:
        if not self._connected:
            return {"success": False, "error": "Not connected"}
        payload = bytes([CMD_SET_RADIO_TX_POWER]) + struct.pack("<b", power_dbm)
        result = await self._send_and_wait(payload, timeout=5.0)
        if result and result.get("type") == "ok":
            return {"success": True}
        return {"success": False, "error": _err(result)}

    async def reset_path(self, pubkey_hex: str) -> dict:
        if not self._connected:
            return {"success": False, "error": "Not connected"}
        try:
            pk = bytes.fromhex(pubkey_hex)
        except ValueError:
            return {"success": False, "error": "Invalid public key"}
        await self._send_frame(bytes([CMD_RESET_PATH]) + pk[:32])
        result = await self._wait_command_response(timeout=5.0)
        if result and result.get("type") == "ok":
            return {"success": True}
        return {"success": False, "error": _err(result)}

    async def get_advert_path(self, pubkey_hex: str) -> dict:
        if not self._connected:
            return {"success": False, "error": "Not connected"}
        try:
            pk = bytes.fromhex(pubkey_hex)
        except ValueError:
            return {"success": False, "error": "Invalid public key"}
        await self._send_frame(bytes([CMD_GET_ADVERT_PATH, 0]) + pk[:32])
        result = await self._wait_command_response(timeout=5.0)
        if result and result.get("type") == "advert_path":
            return {"success": True, "data": result["data"]}
        return {"success": False, "error": _err(result)}

    async def share_contact(self, pubkey_hex: str) -> dict:
        if not self._connected:
            return {"success": False, "error": "Not connected"}
        try:
            pk = bytes.fromhex(pubkey_hex)
        except ValueError:
            return {"success": False, "error": "Invalid public key"}
        await self._send_frame(bytes([CMD_SHARE_CONTACT]) + pk[:32])
        result = await self._wait_command_response(timeout=5.0)
        if result and result.get("type") == "ok":
            return {"success": True}
        return {"success": False, "error": _err(result)}

    async def import_contact(self, raw_hex: str) -> dict:
        if not self._connected:
            return {"success": False, "error": "Not connected"}
        try:
            raw = bytes.fromhex(raw_hex)
        except ValueError:
            return {"success": False, "error": "Invalid hex data"}
        await self._send_frame(bytes([CMD_IMPORT_CONTACT]) + raw)
        result = await self._wait_command_response(timeout=5.0)
        if result and result.get("type") == "ok":
            return {"success": True}
        return {"success": False, "error": _err(result)}

    async def send_login(self, pubkey_hex: str, password: str = "") -> dict:
        if not self._connected:
            return {"success": False, "error": "Not connected"}
        try:
            pk = bytes.fromhex(pubkey_hex)
        except ValueError:
            return {"success": False, "error": "Invalid public key"}
        payload = bytes([CMD_SEND_LOGIN]) + pk[:32] + password.encode("utf-8")
        result = await self._send_and_wait(payload, timeout=15.0)
        if result and result.get("type") == "sent":
            return {"success": True, "message": "Login sent, result via WS"}
        return {"success": False, "error": _err(result)}

    async def logout(self, pubkey_hex: str) -> dict:
        if not self._connected:
            return {"success": False, "error": "Not connected"}
        try:
            pk = bytes.fromhex(pubkey_hex)
        except ValueError:
            return {"success": False, "error": "Invalid public key"}
        await self._send_frame(bytes([CMD_LOGOUT]) + pk[:32])
        result = await self._wait_command_response(timeout=10.0)
        if result and result.get("type") == "ok":
            return {"success": True}
        return {"success": False, "error": _err(result)}

    async def send_status_req(self, pubkey_hex: str) -> dict:
        if not self._connected:
            return {"success": False, "error": "Not connected"}
        try:
            pk = bytes.fromhex(pubkey_hex)
        except ValueError:
            return {"success": False, "error": "Invalid public key"}
        await self._send_frame(bytes([CMD_SEND_STATUS_REQ]) + pk[:32])
        result = await self._wait_command_response(timeout=15.0)
        if result and result.get("type") == "sent":
            return {"success": True, "message": "Status request sent, response via WS"}
        return {"success": False, "error": _err(result)}

    async def send_telemetry_req(self, pubkey_hex: str) -> dict:
        if not self._connected:
            return {"success": False, "error": "Not connected"}
        try:
            pk = bytes.fromhex(pubkey_hex)
        except ValueError:
            return {"success": False, "error": "Invalid public key"}
        await self._send_frame(bytes([CMD_SEND_TELEMETRY_REQ, 0, 0, 0]) + pk[:32])
        result = await self._wait_command_response(timeout=15.0)
        if result and result.get("type") == "sent":
            return {
                "success": True,
                "message": "Telemetry request sent, response via WS",
            }
        return {"success": False, "error": _err(result)}

    async def send_path_discovery(self, pubkey_hex: str) -> dict:
        if not self._connected:
            return {"success": False, "error": "Not connected"}
        try:
            pk = bytes.fromhex(pubkey_hex)
        except ValueError:
            return {"success": False, "error": "Invalid public key"}
        await self._send_frame(bytes([CMD_SEND_PATH_DISCOVERY_REQ, 0]) + pk[:32])
        result = await self._wait_command_response(timeout=15.0)
        if result and result.get("type") == "sent":
            return {"success": True, "is_flood": result.get("is_flood", 0) == 1}
        return {"success": False, "error": _err(result)}

    async def export_private_key(self) -> dict:
        if not self._connected:
            return {"success": False, "error": "Not connected"}
        result = await self._send_and_wait(bytes([CMD_EXPORT_PRIVATE_KEY]), timeout=5.0)
        if result and result.get("type") == "private_key":
            return {"success": True, "key_hex": result["key"]}
        return {"success": False, "error": _err(result)}

    async def set_flood_scope(self, scope_key_hex: str | None = None) -> dict:
        if not self._connected:
            return {"success": False, "error": "Not connected"}
        if scope_key_hex:
            try:
                key = bytes.fromhex(scope_key_hex)
            except ValueError:
                return {"success": False, "error": "Invalid key hex"}
            payload = bytes([CMD_SET_FLOOD_SCOPE, 0]) + key[:16]
        else:
            payload = bytes([CMD_SET_FLOOD_SCOPE])
        result = await self._send_and_wait(payload, timeout=5.0)
        if result and result.get("type") == "ok":
            return {"success": True}
        return {"success": False, "error": _err(result)}

    async def set_tuning_params(
        self, rx_window_ms: int, advert_interval_ms: int
    ) -> dict:
        if not self._connected:
            return {"success": False, "error": "Not connected"}
        payload = bytes([CMD_SET_TUNING_PARAMS]) + struct.pack(
            "<II", rx_window_ms, advert_interval_ms
        )
        result = await self._send_and_wait(payload, timeout=5.0)
        if result and result.get("type") == "ok":
            return {"success": True}
        return {"success": False, "error": _err(result)}

    async def get_custom_vars(self) -> dict:
        if not self._connected:
            return {"success": False, "error": "Not connected"}
        result = await self._send_and_wait(bytes([CMD_GET_CUSTOM_VARS]), timeout=5.0)
        if result and result.get("type") == "custom_vars":
            return {"success": True, "vars": result["vars"]}
        return {"success": False, "error": _err(result)}

    async def set_custom_var(self, name: str, value: str) -> dict:
        if not self._connected:
            return {"success": False, "error": "Not connected"}
        payload = (
            bytes([CMD_SET_CUSTOM_VAR]) + f"{name}:{value}".encode("utf-8") + b"\x00"
        )
        result = await self._send_and_wait(payload, timeout=5.0)
        if result and result.get("type") == "ok":
            return {"success": True}
        return {"success": False, "error": _err(result)}

    async def get_autoadd_config(self) -> dict:
        if not self._connected:
            return {"success": False, "error": "Not connected"}
        result = await self._send_and_wait(bytes([CMD_GET_AUTOADD_CONFIG]), timeout=5.0)
        if result and result.get("type") == "autoadd_config":
            return {"success": True, "config": result["config"]}
        return {"success": False, "error": _err(result)}

    async def set_autoadd_config(self, config: int) -> dict:
        if not self._connected:
            return {"success": False, "error": "Not connected"}
        result = await self._send_and_wait(
            bytes([CMD_SET_AUTOADD_CONFIG, config & 0xFF]), timeout=5.0
        )
        if result and result.get("type") == "ok":
            return {"success": True}
        return {"success": False, "error": _err(result)}

    async def set_path_hash_mode(self, mode: int) -> dict:
        if not self._connected:
            return {"success": False, "error": "Not connected"}
        result = await self._send_and_wait(
            bytes([CMD_SET_PATH_HASH_MODE, 0, mode]), timeout=5.0
        )
        if result and result.get("type") == "ok":
            return {"success": True}
        return {"success": False, "error": _err(result)}

    async def set_other_params(
        self,
        manual_add: int,
        telemetry_modes: int = 0,
        advert_loc_policy: int = 0,
        multi_acks: int = 0,
    ) -> dict:
        if not self._connected:
            return {"success": False, "error": "Not connected"}
        payload = bytes(
            [
                CMD_SET_OTHER_PARAMS,
                manual_add,
                telemetry_modes,
                advert_loc_policy,
                multi_acks,
            ]
        )
        result = await self._send_and_wait(payload, timeout=5.0)
        if result and result.get("type") == "ok":
            return {"success": True}
        return {"success": False, "error": _err(result)}

    async def send_binary_req(self, pubkey_hex: str, req_data_hex: str) -> dict:
        if not self._connected:
            return {"success": False, "error": "Not connected"}
        try:
            pk = bytes.fromhex(pubkey_hex)
        except ValueError:
            return {"success": False, "error": "Invalid public key"}
        try:
            req_data = bytes.fromhex(req_data_hex)
        except ValueError:
            return {"success": False, "error": "Invalid request data hex"}
        await self._send_frame(bytes([CMD_SEND_BINARY_REQ]) + pk[:32] + req_data)
        result = await self._wait_command_response(timeout=15.0)
        if result and result.get("type") == "sent":
            return {"success": True, "is_flood": result.get("is_flood", 0) == 1}
        return {"success": False, "error": _err(result)}

    async def send_control_data(self, ctrl_data_hex: str) -> dict:
        if not self._connected:
            return {"success": False, "error": "Not connected"}
        try:
            ctrl = bytes.fromhex(ctrl_data_hex)
        except ValueError:
            return {"success": False, "error": "Invalid hex data"}
        await self._send_frame(bytes([CMD_SEND_CONTROL_DATA]) + ctrl)
        result = await self._wait_command_response(timeout=10.0)
        if result and result.get("type") == "ok":
            return {"success": True}
        return {"success": False, "error": _err(result)}


def _err(result: Optional[dict]) -> str:
    if not result:
        return "No response"
    if result.get("type") == "timeout":
        return "Timeout"
    if result.get("type") == "error":
        return f"Device error code: {result.get('error_code')}"
    return "Unexpected response"
