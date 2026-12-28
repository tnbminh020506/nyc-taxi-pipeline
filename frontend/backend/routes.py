from typing import Literal

import httpx
from fastapi import APIRouter, Request
from fastapi.responses import JSONResponse, Response

router = APIRouter(prefix="/api")


async def forward(request: Request, path: str) -> Response:
    headers = {"Accept": "application/json"}
    if "content-type" in request.headers:
        headers["Content-Type"] = request.headers["content-type"]
    try:
        upstream = await request.app.state.pipeline.request(
            request.method, path, params=list(request.query_params.multi_items()),
            content=await request.body(), headers=headers,
        )
    except httpx.RequestError as exc:
        timeout = isinstance(exc, httpx.TimeoutException)
        return JSONResponse(
            {"error": {
                "code": "pipeline_timeout" if timeout else "pipeline_unreachable",
                "message": "Pipeline API timed out." if timeout else "Could not reach the pipeline API.",
            }},
            status_code=504 if timeout else 502,
        )
    return Response(
        upstream.content, status_code=upstream.status_code,
        headers={"Content-Type": upstream.headers.get("Content-Type", "application/json"),
                 "Cache-Control": "no-store"},
    )


@router.get("/dashboard/overview")
async def overview(request: Request):
    return await forward(request, "/api/dashboard/overview")


@router.post("/simulation/{action}")
async def simulation_command(request: Request, action: Literal["start", "pause", "resume", "stop", "speed"]):
    if request.headers.get("content-type", "").split(";", 1)[0].strip().lower() != "application/json":
        return JSONResponse({"error": {"code": "invalid_request", "message": "Expected application/json."}}, status_code=415)
    return await forward(request, f"/simulation/{action}")

