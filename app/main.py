import logging
from contextlib import asynccontextmanager

import yaml
from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware

from app.mesh_manager import MeshManager
from app.routes import channels, contacts, events, messages, node
from app.ws_hub import WebSocketHub

logger = logging.getLogger("main")

hub = WebSocketHub()
mesh_manager: MeshManager | None = None


def load_config() -> dict:
    try:
        with open("config.yaml") as f:
            return yaml.safe_load(f)
    except FileNotFoundError:
        logger.warning("config.yaml not found, using defaults")
        return {}


@asynccontextmanager
async def lifespan(app: FastAPI):
    global mesh_manager
    config = load_config()

    log_cfg = config.get("logging", {})
    log_level = getattr(logging, log_cfg.get("level", "INFO").upper(), logging.INFO)
    logging.basicConfig(
        level=log_level,
        format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
        force=True,
    )

    mesh_manager = MeshManager(config, hub)

    for module in (messages, contacts, channels, node):
        module.set_mesh(mesh_manager)
    events.set_deps(hub, mesh_manager)

    try:
        await mesh_manager.start()
        logger.info("MeshManager started")
    except Exception as e:
        logger.error("Failed to start MeshManager: %s", e)
        logger.info("Running in offline mode (API available, mesh not connected)")

    yield

    if mesh_manager:
        await mesh_manager.stop()


app = FastAPI(
    title="MeshCore Proxy",
    description="Multi-client HTTP/WebSocket proxy for MeshCore mesh networking",
    version="1.0.0",
    lifespan=lifespan,
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

app.include_router(messages.router)
app.include_router(contacts.router)
app.include_router(channels.router)
app.include_router(node.router)
app.include_router(events.router)


@app.get("/")
async def root():
    return {
        "service": "meshcore-proxy",
        "version": "1.0.0",
        "ws_clients": hub.client_count,
        "mesh_running": mesh_manager.is_running if mesh_manager else False,
    }


@app.get("/health")
async def health():
    return {
        "status": "ok",
        "ws_clients": hub.client_count,
        "mesh_running": mesh_manager.is_running if mesh_manager else False,
    }
