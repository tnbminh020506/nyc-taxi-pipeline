import os
from contextlib import asynccontextmanager
from pathlib import Path

import httpx
from fastapi import FastAPI, HTTPException
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles

from .routes import OverviewCache, router

DIST = Path(__file__).resolve().parents[1] / "dist"


@asynccontextmanager
async def lifespan(app: FastAPI):
    upstream = os.environ.get("TAXIFLOW_UPSTREAM_URL", "http://127.0.0.1:8080")
    app.state.overview_cache = OverviewCache()
    async with httpx.AsyncClient(base_url=upstream, timeout=30, trust_env=False) as client:
        app.state.pipeline = client
        yield


app = FastAPI(title="TaxiFlow Dashboard", lifespan=lifespan)
app.include_router(router)


@app.get("/", include_in_schema=False)
def index():
    if not (DIST / "index.html").is_file():
        raise HTTPException(503, "Build the dashboard with npm run build, or use npm run dev.")
    return FileResponse(DIST / "index.html")


# Vite generates hashed files under this directory.
if (DIST / "assets").is_dir():
    app.mount("/assets", StaticFiles(directory=DIST / "assets"), name="assets")

