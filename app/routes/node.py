from pydantic import BaseModel, Field
from fastapi import APIRouter, HTTPException

from app.mesh_manager import MeshManager
from app.schemas import NodeInfoResponse, SetNameRequest

router = APIRouter(prefix="/api/node", tags=["node"])

mesh: MeshManager | None = None


def set_mesh(m: MeshManager) -> None:
    global mesh
    mesh = m


@router.get("/info", response_model=NodeInfoResponse)
async def get_node_info():
    if not mesh:
        raise HTTPException(500, "MeshManager not initialized")
    return mesh.get_node_info()


@router.post("/advertise")
async def advertise():
    if not mesh:
        raise HTTPException(500, "MeshManager not initialized")
    result = await mesh.advertise()
    if not result["success"]:
        raise HTTPException(400, result.get("error", "Failed"))
    return result


@router.post("/name")
async def set_name(req: SetNameRequest):
    if not mesh:
        raise HTTPException(500, "MeshManager not initialized")
    return await mesh.set_name(req.name)


@router.get("/time")
async def get_time():
    if not mesh:
        raise HTTPException(500, "MeshManager not initialized")
    result = await mesh.get_time()
    if not result["success"]:
        raise HTTPException(400, result.get("error"))
    return result


@router.put("/time")
async def set_time():
    if not mesh:
        raise HTTPException(500, "MeshManager not initialized")
    result = await mesh.set_time()
    if not result["success"]:
        raise HTTPException(501, result.get("error"))
    return result


@router.get("/stats")
async def get_stats(stats_type: int = 2):
    if not mesh:
        raise HTTPException(500, "MeshManager not initialized")
    return await mesh.get_detailed_stats(stats_type)


@router.get("/battery")
async def get_battery():
    if not mesh:
        raise HTTPException(500, "MeshManager not initialized")
    result = await mesh.get_battery_storage()
    if not result["success"]:
        raise HTTPException(400, result.get("error"))
    return result


class LatLonRequest(BaseModel):
    latitude: float = Field(..., ge=-90, le=90)
    longitude: float = Field(..., ge=-180, le=180)


@router.put("/latlon")
async def set_latlon(req: LatLonRequest):
    if not mesh:
        raise HTTPException(500, "MeshManager not initialized")
    result = await mesh.set_latlon(req.latitude, req.longitude)
    if not result["success"]:
        raise HTTPException(400, result.get("error"))
    return result


class RadioParamsRequest(BaseModel):
    frequency_khz: int = Field(..., ge=100000, le=2500000)
    bandwidth: int = Field(..., ge=7000, le=500000)
    spreading_factor: int = Field(..., ge=5, le=12)
    coding_rate: int = Field(..., ge=5, le=8)


@router.put("/radio-params")
async def set_radio_params(req: RadioParamsRequest):
    if not mesh:
        raise HTTPException(500, "MeshManager not initialized")
    result = await mesh.set_radio_params(
        req.frequency_khz, req.bandwidth, req.spreading_factor, req.coding_rate
    )
    if not result["success"]:
        raise HTTPException(400, result.get("error"))
    return result


class TxPowerRequest(BaseModel):
    power_dbm: int = Field(..., ge=-9, le=22)


@router.put("/tx-power")
async def set_tx_power(req: TxPowerRequest):
    if not mesh:
        raise HTTPException(500, "MeshManager not initialized")
    result = await mesh.set_tx_power(req.power_dbm)
    if not result["success"]:
        raise HTTPException(400, result.get("error"))
    return result


class TuningParamsRequest(BaseModel):
    rx_window_ms: int = Field(..., ge=0)
    advert_interval_ms: int = Field(..., ge=0)


@router.put("/tuning-params")
async def set_tuning_params(req: TuningParamsRequest):
    if not mesh:
        raise HTTPException(500, "MeshManager not initialized")
    result = await mesh.set_tuning_params(req.rx_window_ms, req.advert_interval_ms)
    if not result["success"]:
        raise HTTPException(400, result.get("error"))
    return result


@router.get("/custom-vars")
async def get_custom_vars():
    if not mesh:
        raise HTTPException(500, "MeshManager not initialized")
    result = await mesh.get_custom_vars()
    if not result["success"]:
        raise HTTPException(400, result.get("error"))
    return result


class CustomVarRequest(BaseModel):
    name: str = Field(..., min_length=1)
    value: str = Field(..., min_length=1)


@router.put("/custom-vars")
async def set_custom_var(req: CustomVarRequest):
    if not mesh:
        raise HTTPException(500, "MeshManager not initialized")
    result = await mesh.set_custom_var(req.name, req.value)
    if not result["success"]:
        raise HTTPException(400, result.get("error"))
    return result


@router.get("/autoadd-config")
async def get_autoadd_config():
    if not mesh:
        raise HTTPException(500, "MeshManager not initialized")
    result = await mesh.get_autoadd_config()
    if not result["success"]:
        raise HTTPException(400, result.get("error"))
    return result


class AutoaddConfigRequest(BaseModel):
    config: int = Field(..., ge=0, le=255)


@router.put("/autoadd-config")
async def set_autoadd_config(req: AutoaddConfigRequest):
    if not mesh:
        raise HTTPException(500, "MeshManager not initialized")
    result = await mesh.set_autoadd_config(req.config)
    if not result["success"]:
        raise HTTPException(400, result.get("error"))
    return result


class PathHashModeRequest(BaseModel):
    mode: int = Field(..., ge=0, le=2)


@router.put("/path-hash-mode")
async def set_path_hash_mode(req: PathHashModeRequest):
    if not mesh:
        raise HTTPException(500, "MeshManager not initialized")
    result = await mesh.set_path_hash_mode(req.mode)
    if not result["success"]:
        raise HTTPException(400, result.get("error"))
    return result


class OtherParamsRequest(BaseModel):
    manual_add: int = Field(0, ge=0, le=255)
    telemetry_modes: int = Field(0, ge=0, le=255)
    advert_loc_policy: int = Field(0, ge=0, le=255)
    multi_acks: int = Field(0, ge=0, le=255)


@router.put("/other-params")
async def set_other_params(req: OtherParamsRequest):
    if not mesh:
        raise HTTPException(500, "MeshManager not initialized")
    result = await mesh.set_other_params(
        req.manual_add, req.telemetry_modes, req.advert_loc_policy, req.multi_acks
    )
    if not result["success"]:
        raise HTTPException(400, result.get("error"))
    return result


@router.get("/export-key")
async def export_private_key():
    if not mesh:
        raise HTTPException(500, "MeshManager not initialized")
    result = await mesh.export_private_key()
    if not result["success"]:
        raise HTTPException(400, result.get("error"))
    return result


class FloodScopeRequest(BaseModel):
    scope_key_hex: str | None = None


@router.put("/flood-scope")
async def set_flood_scope(req: FloodScopeRequest):
    if not mesh:
        raise HTTPException(500, "MeshManager not initialized")
    result = await mesh.set_flood_scope(req.scope_key_hex)
    if not result["success"]:
        raise HTTPException(400, result.get("error"))
    return result
