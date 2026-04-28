import logging
from typing import Optional

from app.frame_client import CompanionFrameClient
from app.ws_hub import WebSocketHub

logger = logging.getLogger("mesh_manager")


class MeshManager:
    def __init__(self, config: dict, hub: WebSocketHub):
        self._config = config
        self._hub = hub
        self._client: Optional[CompanionFrameClient] = None
        self._started = False

    @property
    def is_running(self) -> bool:
        return self._started and self._client is not None and self._client.is_connected

    @property
    def client(self) -> Optional[CompanionFrameClient]:
        return self._client

    async def start(self) -> None:
        if self._started:
            return

        device_cfg = self._config.get("device", {})
        host = device_cfg.get("host", "192.168.99.21")
        port = device_cfg.get("port", 5000)

        logger.info("Connecting to MeshCore device at %s:%d", host, port)

        self._client = CompanionFrameClient(host, port, self._hub)
        await self._client.start()
        self._started = True
        logger.info("MeshManager started")

    async def stop(self) -> None:
        if self._client:
            await self._client.stop()
        self._started = False
        logger.info("MeshManager stopped")

    def get_node_info(self) -> dict:
        if not self._client:
            return {"running": False, "connected": False}
        info = self._client.get_node_info()
        info["running"] = True
        return info

    def get_contacts(self, since: int = 0) -> list[dict]:
        if not self._client:
            return []
        contacts = self._client.get_contacts()
        if since:
            contacts = [c for c in contacts if c.get("lastmod", 0) >= since]
        return contacts

    def get_contact(self, pub_key_hex: str) -> Optional[dict]:
        contacts = self.get_contacts()
        for c in contacts:
            if c.get("public_key", "").lower() == pub_key_hex.lower():
                return c
        return None

    async def send_text_message(
        self, pub_key_hex: str, text: str, txt_type: int = 0
    ) -> dict:
        if not self._client:
            return {"success": False, "error": "Not initialized"}
        return await self._client.send_text_message(pub_key_hex, text, txt_type)

    async def send_channel_message(self, channel_idx: int, text: str) -> dict:
        if not self._client:
            return {"success": False, "error": "Not initialized"}
        return await self._client.send_channel_message(channel_idx, text)

    def get_channels(self) -> list[dict]:
        if not self._client:
            return []
        return list(self._client.get_channels().values())

    def get_channel(self, idx: int) -> Optional[dict]:
        if not self._client:
            return None
        return self._client.get_channels().get(idx)

    async def set_channel(self, idx: int, name: str, secret_hex: str) -> dict:
        if not self._client:
            return {"success": False, "error": "Not initialized"}
        try:
            secret = bytes.fromhex(secret_hex)
        except ValueError:
            return {"success": False, "error": "Invalid secret (expected hex)"}
        return await self._client.set_channel(idx, name, secret)

    async def remove_contact(self, pub_key_hex: str) -> dict:
        if not self._client:
            return {"success": False, "error": "Not initialized"}
        return await self._client.remove_contact(pub_key_hex)

    async def advertise(self) -> dict:
        if not self._client:
            return {"success": False, "error": "Not initialized"}
        return await self._client.advertise()

    async def set_name(self, name: str) -> dict:
        if not self._client:
            return {"success": False, "error": "Not initialized"}
        return await self._client.set_name(name)

    async def get_time(self) -> dict:
        if not self._client:
            return {"success": False, "error": "Not initialized"}
        return await self._client.get_time()

    async def set_time(self, timestamp: int | None = None) -> dict:
        if not self._client:
            return {"success": False, "error": "Not initialized"}
        return await self._client.set_time(timestamp)

    def get_stats(self, stats_type: int = 2) -> dict:
        if not self._client:
            return {}
        return {
            "connected": self._client.is_connected,
            "contacts_count": len(self._client.get_contacts()),
            "channels_count": len(self._client.get_channels()),
        }

    async def refresh_contacts(self) -> list[dict]:
        if not self._client:
            return []
        return await self._client.refresh_contacts()

    async def set_latlon(self, lat: float, lon: float) -> dict:
        if not self._client:
            return {"success": False, "error": "Not initialized"}
        return await self._client.set_latlon(lat, lon)

    async def get_battery_storage(self) -> dict:
        if not self._client:
            return {"success": False, "error": "Not initialized"}
        return await self._client.get_battery_storage()

    async def get_detailed_stats(self, stats_type: int = 2) -> dict:
        if not self._client:
            return {"success": False, "error": "Not initialized"}
        return await self._client.get_stats(stats_type)

    async def set_radio_params(self, freq_khz: int, bw: int, sf: int, cr: int) -> dict:
        if not self._client:
            return {"success": False, "error": "Not initialized"}
        return await self._client.set_radio_params(freq_khz, bw, sf, cr)

    async def set_tx_power(self, power_dbm: int) -> dict:
        if not self._client:
            return {"success": False, "error": "Not initialized"}
        return await self._client.set_tx_power(power_dbm)

    async def reset_path(self, pubkey_hex: str) -> dict:
        if not self._client:
            return {"success": False, "error": "Not initialized"}
        return await self._client.reset_path(pubkey_hex)

    async def get_advert_path(self, pubkey_hex: str) -> dict:
        if not self._client:
            return {"success": False, "error": "Not initialized"}
        return await self._client.get_advert_path(pubkey_hex)

    async def share_contact(self, pubkey_hex: str) -> dict:
        if not self._client:
            return {"success": False, "error": "Not initialized"}
        return await self._client.share_contact(pubkey_hex)

    async def import_contact(self, raw_hex: str) -> dict:
        if not self._client:
            return {"success": False, "error": "Not initialized"}
        return await self._client.import_contact(raw_hex)

    async def send_login(self, pubkey_hex: str, password: str = "") -> dict:
        if not self._client:
            return {"success": False, "error": "Not initialized"}
        return await self._client.send_login(pubkey_hex, password)

    async def logout(self, pubkey_hex: str) -> dict:
        if not self._client:
            return {"success": False, "error": "Not initialized"}
        return await self._client.logout(pubkey_hex)

    async def send_status_req(self, pubkey_hex: str) -> dict:
        if not self._client:
            return {"success": False, "error": "Not initialized"}
        return await self._client.send_status_req(pubkey_hex)

    async def send_telemetry_req(self, pubkey_hex: str) -> dict:
        if not self._client:
            return {"success": False, "error": "Not initialized"}
        return await self._client.send_telemetry_req(pubkey_hex)

    async def send_path_discovery(self, pubkey_hex: str) -> dict:
        if not self._client:
            return {"success": False, "error": "Not initialized"}
        return await self._client.send_path_discovery(pubkey_hex)

    async def export_private_key(self) -> dict:
        if not self._client:
            return {"success": False, "error": "Not initialized"}
        return await self._client.export_private_key()

    async def set_flood_scope(self, scope_key_hex: str | None = None) -> dict:
        if not self._client:
            return {"success": False, "error": "Not initialized"}
        return await self._client.set_flood_scope(scope_key_hex)

    async def set_tuning_params(
        self, rx_window_ms: int, advert_interval_ms: int
    ) -> dict:
        if not self._client:
            return {"success": False, "error": "Not initialized"}
        return await self._client.set_tuning_params(rx_window_ms, advert_interval_ms)

    async def get_custom_vars(self) -> dict:
        if not self._client:
            return {"success": False, "error": "Not initialized"}
        return await self._client.get_custom_vars()

    async def set_custom_var(self, name: str, value: str) -> dict:
        if not self._client:
            return {"success": False, "error": "Not initialized"}
        return await self._client.set_custom_var(name, value)

    async def get_autoadd_config(self) -> dict:
        if not self._client:
            return {"success": False, "error": "Not initialized"}
        return await self._client.get_autoadd_config()

    async def set_autoadd_config(self, config: int) -> dict:
        if not self._client:
            return {"success": False, "error": "Not initialized"}
        return await self._client.set_autoadd_config(config)

    async def set_path_hash_mode(self, mode: int) -> dict:
        if not self._client:
            return {"success": False, "error": "Not initialized"}
        return await self._client.set_path_hash_mode(mode)

    async def set_other_params(
        self,
        manual_add: int,
        telemetry_modes: int = 0,
        advert_loc_policy: int = 0,
        multi_acks: int = 0,
    ) -> dict:
        if not self._client:
            return {"success": False, "error": "Not initialized"}
        return await self._client.set_other_params(
            manual_add, telemetry_modes, advert_loc_policy, multi_acks
        )

    async def send_binary_req(self, pubkey_hex: str, req_data_hex: str) -> dict:
        if not self._client:
            return {"success": False, "error": "Not initialized"}
        return await self._client.send_binary_req(pubkey_hex, req_data_hex)

    async def send_control_data(self, ctrl_data_hex: str) -> dict:
        if not self._client:
            return {"success": False, "error": "Not initialized"}
        return await self._client.send_control_data(ctrl_data_hex)
