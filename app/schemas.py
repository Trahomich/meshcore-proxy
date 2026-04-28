from typing import Optional

from pydantic import BaseModel, Field


class SendMessageRequest(BaseModel):
    public_key: str = Field(
        ..., description="Hex-encoded 32-byte public key of the recipient"
    )
    text: str = Field(..., min_length=1, max_length=500)
    txt_type: int = Field(0, description="0=plain, 1=CLI data, 2=signed plain")


class SendChannelMessageRequest(BaseModel):
    channel_idx: int = Field(..., ge=0, le=39)
    text: str = Field(..., min_length=1, max_length=500)


class SetChannelRequest(BaseModel):
    name: str = Field(..., max_length=32)
    secret: str = Field(..., description="Hex-encoded channel secret (up to 32 bytes)")


class SetNameRequest(BaseModel):
    name: str = Field(..., max_length=31)


class ContactResponse(BaseModel):
    public_key: str
    name: str
    adv_type: int
    flags: int
    out_path_len: int
    out_path: str
    last_advert_timestamp: int
    lastmod: int
    gps_lat: float
    gps_lon: float


class ChannelResponse(BaseModel):
    index: int
    name: str


class SendResultResponse(BaseModel):
    success: bool
    is_flood: Optional[bool] = None
    expected_ack: Optional[int] = None
    timeout_ms: Optional[int] = None
    error: Optional[str] = None


class NodeInfoResponse(BaseModel):
    running: bool
    public_key: Optional[str] = None
    name: Optional[str] = None
    adv_type: Optional[int] = None
    tx_power_dbm: Optional[int] = None
    frequency_hz: Optional[int] = None
    bandwidth_hz: Optional[int] = None
    spreading_factor: Optional[int] = None
    coding_rate: Optional[int] = None
    latitude: Optional[float] = None
    longitude: Optional[float] = None


class QueuedMessageResponse(BaseModel):
    sender_key: str
    text: str
    timestamp: int
    txt_type: int
    is_channel: bool
    channel_idx: int = 0
    path_len: int = 0
    snr: float = 0.0
    rssi: int = 0
