from pydantic import BaseModel, Field
from fastapi import APIRouter, HTTPException

from app.mesh_manager import MeshManager
from app.schemas import ContactResponse

router = APIRouter(prefix="/api/contacts", tags=["contacts"])

mesh: MeshManager | None = None


def set_mesh(m: MeshManager) -> None:
    global mesh
    mesh = m


@router.get("", response_model=list[ContactResponse])
async def list_contacts(since: int = 0):
    if not mesh:
        raise HTTPException(500, "MeshManager not initialized")
    return mesh.get_contacts(since=since)


@router.get("/{pub_key_hex}", response_model=ContactResponse)
async def get_contact(pub_key_hex: str):
    if not mesh:
        raise HTTPException(500, "MeshManager not initialized")
    contact = mesh.get_contact(pub_key_hex)
    if not contact:
        raise HTTPException(404, "Contact not found")
    return contact


@router.delete("/{pub_key_hex}")
async def remove_contact(pub_key_hex: str):
    if not mesh:
        raise HTTPException(500, "MeshManager not initialized")
    result = await mesh.remove_contact(pub_key_hex)
    if not result["success"]:
        raise HTTPException(400, result.get("error", "Failed"))
    return result


@router.post("/refresh", response_model=list[ContactResponse])
async def refresh_contacts():
    if not mesh:
        raise HTTPException(500, "MeshManager not initialized")
    return await mesh.refresh_contacts()


@router.post("/{pub_key_hex}/reset-path")
async def reset_path(pub_key_hex: str):
    if not mesh:
        raise HTTPException(500, "MeshManager not initialized")
    result = await mesh.reset_path(pub_key_hex)
    if not result["success"]:
        raise HTTPException(400, result.get("error"))
    return result


@router.get("/{pub_key_hex}/advert-path")
async def get_advert_path(pub_key_hex: str):
    if not mesh:
        raise HTTPException(500, "MeshManager not initialized")
    result = await mesh.get_advert_path(pub_key_hex)
    if not result["success"]:
        raise HTTPException(400, result.get("error"))
    return result


@router.post("/{pub_key_hex}/share")
async def share_contact(pub_key_hex: str):
    if not mesh:
        raise HTTPException(500, "MeshManager not initialized")
    result = await mesh.share_contact(pub_key_hex)
    if not result["success"]:
        raise HTTPException(400, result.get("error"))
    return result


class ImportContactRequest(BaseModel):
    raw_hex: str = Field(..., min_length=1)


@router.post("/import")
async def import_contact(req: ImportContactRequest):
    if not mesh:
        raise HTTPException(500, "MeshManager not initialized")
    result = await mesh.import_contact(req.raw_hex)
    if not result["success"]:
        raise HTTPException(400, result.get("error"))
    return result


class LoginRequest(BaseModel):
    public_key: str = Field(..., min_length=64)
    password: str = Field("", max_length=64)


@router.post("/{pub_key_hex}/login")
async def send_login(pub_key_hex: str, password: str = ""):
    if not mesh:
        raise HTTPException(500, "MeshManager not initialized")
    result = await mesh.send_login(pub_key_hex, password)
    if not result["success"]:
        raise HTTPException(400, result.get("error"))
    return result


@router.post("/{pub_key_hex}/logout")
async def logout(pub_key_hex: str):
    if not mesh:
        raise HTTPException(500, "MeshManager not initialized")
    result = await mesh.logout(pub_key_hex)
    if not result["success"]:
        raise HTTPException(400, result.get("error"))
    return result


@router.post("/{pub_key_hex}/status")
async def send_status_req(pub_key_hex: str):
    if not mesh:
        raise HTTPException(500, "MeshManager not initialized")
    result = await mesh.send_status_req(pub_key_hex)
    if not result["success"]:
        raise HTTPException(400, result.get("error"))
    return result


@router.post("/{pub_key_hex}/telemetry")
async def send_telemetry_req(pub_key_hex: str):
    if not mesh:
        raise HTTPException(500, "MeshManager not initialized")
    result = await mesh.send_telemetry_req(pub_key_hex)
    if not result["success"]:
        raise HTTPException(400, result.get("error"))
    return result


@router.post("/{pub_key_hex}/path-discovery")
async def send_path_discovery(pub_key_hex: str):
    if not mesh:
        raise HTTPException(500, "MeshManager not initialized")
    result = await mesh.send_path_discovery(pub_key_hex)
    if not result["success"]:
        raise HTTPException(400, result.get("error"))
    return result


class BinaryReqRequest(BaseModel):
    public_key: str = Field(..., min_length=64)
    data_hex: str = Field(..., min_length=2)


@router.post("/{pub_key_hex}/binary-req")
async def send_binary_req(pub_key_hex: str, data_hex: str):
    if not mesh:
        raise HTTPException(500, "MeshManager not initialized")
    result = await mesh.send_binary_req(pub_key_hex, data_hex)
    if not result["success"]:
        raise HTTPException(400, result.get("error"))
    return result
