from fastapi import APIRouter, HTTPException

from app.mesh_manager import MeshManager
from app.schemas import (
    SendMessageRequest,
    SendChannelMessageRequest,
    SendResultResponse,
)

router = APIRouter(prefix="/api/messages", tags=["messages"])

mesh: MeshManager | None = None


def set_mesh(m: MeshManager) -> None:
    global mesh
    mesh = m


@router.post("/send", response_model=SendResultResponse)
async def send_message(req: SendMessageRequest):
    if not mesh:
        raise HTTPException(500, "MeshManager not initialized")
    result = await mesh.send_text_message(req.public_key, req.text, req.txt_type)
    return SendResultResponse(**result)


@router.post("/send-channel", response_model=SendResultResponse)
async def send_channel_message(req: SendChannelMessageRequest):
    if not mesh:
        raise HTTPException(500, "MeshManager not initialized")
    result = await mesh.send_channel_message(req.channel_idx, req.text)
    return SendResultResponse(**result)
