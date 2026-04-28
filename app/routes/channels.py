from fastapi import APIRouter, HTTPException

from app.mesh_manager import MeshManager
from app.schemas import ChannelResponse, SetChannelRequest

router = APIRouter(prefix="/api/channels", tags=["channels"])

mesh: MeshManager | None = None


def set_mesh(m: MeshManager) -> None:
    global mesh
    mesh = m


@router.get("", response_model=list[ChannelResponse])
async def list_channels():
    if not mesh:
        raise HTTPException(500, "MeshManager not initialized")
    return mesh.get_channels()


@router.get("/{idx}", response_model=ChannelResponse)
async def get_channel(idx: int):
    if not mesh:
        raise HTTPException(500, "MeshManager not initialized")
    ch = mesh.get_channel(idx)
    if not ch:
        raise HTTPException(404, "Channel not found")
    return ch


@router.put("/{idx}")
async def set_channel(idx: int, req: SetChannelRequest):
    if not mesh:
        raise HTTPException(500, "MeshManager not initialized")
    result = await mesh.set_channel(idx, req.name, req.secret)
    if not result["success"]:
        raise HTTPException(400, result.get("error", "Failed to set channel"))
    return result
