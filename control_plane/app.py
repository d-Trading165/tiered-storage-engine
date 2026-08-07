"""
FastAPI control plane for the tiered storage engine.

This is a thin HTTP layer over ``storage_core.StorageEngine``. It does not
re-implement storage logic: every endpoint delegates to the engine, which in
turn dispatches to the compiled Rust extension when it is importable and to the
pure-Python implementation otherwise.

Run it with::

    uvicorn control_plane.app:app --host 127.0.0.1 --port 8000

Configuration comes from environment variables (see ``.env.example``):

``STORAGE_CONFIG_PATH``
    Optional path to a JSON config file passed to the storage engine.
``STORAGE_MAX_UPLOAD_BYTES``
    Rejects uploads larger than this. Defaults to 100 MiB.
``STORAGE_CORS_ORIGINS``
    Comma-separated list of allowed origins. Empty (the default) disables CORS.

The endpoints are unauthenticated. Put this behind a reverse proxy that
terminates TLS and handles authentication before exposing it to a network.
"""

from __future__ import annotations

import json
import logging
import os
from typing import Any, Dict, List, Optional

from fastapi import Depends, FastAPI, File, Form, HTTPException, Query, Response, UploadFile
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel, Field

import storage_core

logger = logging.getLogger(__name__)

DEFAULT_MAX_UPLOAD_BYTES = 100 * 1024 * 1024


def _max_upload_bytes() -> int:
    raw = os.environ.get("STORAGE_MAX_UPLOAD_BYTES")
    if not raw:
        return DEFAULT_MAX_UPLOAD_BYTES
    try:
        return int(raw)
    except ValueError:
        logger.warning("STORAGE_MAX_UPLOAD_BYTES is not an integer; using default")
        return DEFAULT_MAX_UPLOAD_BYTES


def _cors_origins() -> List[str]:
    raw = os.environ.get("STORAGE_CORS_ORIGINS", "")
    return [origin.strip() for origin in raw.split(",") if origin.strip()]


class JsonObjectRequest(BaseModel):
    """Store an arbitrary JSON document as a stored object."""

    path: str = Field(..., description="Logical path used to name the object")
    data: Any = Field(..., description="JSON-serialisable payload")
    metadata: Optional[Dict[str, Any]] = None
    tier: Optional[str] = Field(
        None,
        description="Force a tier: hot, warm or cold. Omit to let the engine decide.",
    )


class TierOptimizationResult(BaseModel):
    files_moved: int = 0
    optimization_complete: bool = False


def get_engine():
    """Return the process-wide storage engine.

    Declared as a FastAPI dependency so tests can substitute an engine rooted in
    a temporary directory via ``app.dependency_overrides``.
    """
    return storage_core.get_storage_engine(os.environ.get("STORAGE_CONFIG_PATH"))


app = FastAPI(
    title="Tiered Storage Engine",
    version="0.1.0",
    description="HTTP control plane over the hybrid Rust + Python storage engine.",
)

_origins = _cors_origins()
if _origins:
    app.add_middleware(
        CORSMiddleware,
        allow_origins=_origins,
        allow_credentials=True,
        allow_methods=["*"],
        allow_headers=["*"],
    )


@app.get("/health")
def health(engine=Depends(get_engine)) -> Dict[str, Any]:
    """Liveness probe. Reports which backend the engine resolved to."""
    info = engine.get_performance_info()
    return {
        "status": "ok",
        "backend": info["backend"],
        "rust_enabled": info["rust_enabled"],
    }


@app.get("/api/statistics")
def statistics(engine=Depends(get_engine)) -> Dict[str, Any]:
    """Object counts and per-tier byte totals."""
    return engine.get_statistics()


@app.get("/api/performance")
def performance(engine=Depends(get_engine)) -> Dict[str, Any]:
    """Which backend is active and which features it supports."""
    return engine.get_performance_info()


@app.post("/api/objects/json", status_code=201)
def store_json(request: JsonObjectRequest, engine=Depends(get_engine)) -> Dict[str, Any]:
    """Store a JSON document."""
    payload = json.dumps(request.data).encode("utf-8")
    metadata = dict(request.metadata or {})
    metadata.setdefault("content_type", "application/json")
    if request.tier:
        metadata["tier"] = request.tier
    try:
        return engine.store_file(request.path, payload, metadata)
    except Exception as exc:  # pragma: no cover - engine-level failure
        logger.exception("store_json failed")
        raise HTTPException(status_code=500, detail=str(exc)) from exc


@app.post("/api/objects", status_code=201)
async def store_upload(
    file: UploadFile = File(...),
    tier: Optional[str] = Form(None),
    engine=Depends(get_engine),
) -> Dict[str, Any]:
    """Store an uploaded file."""
    content = await file.read()
    limit = _max_upload_bytes()
    if len(content) > limit:
        raise HTTPException(
            status_code=413, detail=f"Upload exceeds limit of {limit} bytes"
        )

    metadata: Dict[str, Any] = {
        "content_type": file.content_type or "application/octet-stream"
    }
    if tier:
        metadata["tier"] = tier
    try:
        return engine.store_file(file.filename or "upload.bin", content, metadata)
    except Exception as exc:  # pragma: no cover - engine-level failure
        logger.exception("store_upload failed")
        raise HTTPException(status_code=500, detail=str(exc)) from exc


@app.get("/api/objects")
def list_objects(
    tier: Optional[str] = Query(None, description="Filter by hot, warm or cold"),
    limit: int = Query(100, ge=1, le=10_000),
    engine=Depends(get_engine),
) -> List[Dict[str, Any]]:
    """List stored object records, newest first."""
    return engine.list_files(tier, limit)


@app.get("/api/objects/{object_id}")
def get_object(object_id: str, engine=Depends(get_engine)) -> Dict[str, Any]:
    """Return the metadata record for one object."""
    info = engine.get_file_info(object_id)
    if info is None:
        raise HTTPException(status_code=404, detail="Object not found")
    return info


@app.get("/api/objects/{object_id}/content")
def get_object_content(object_id: str, engine=Depends(get_engine)) -> Response:
    """Return the decompressed bytes of one object."""
    info = engine.get_file_info(object_id)
    if info is None:
        raise HTTPException(status_code=404, detail="Object not found")

    data = engine.retrieve_file(object_id)
    if data is None:
        raise HTTPException(
            status_code=500,
            detail="Object metadata exists but content could not be read",
        )

    media_type = (info.get("metadata") or {}).get(
        "content_type"
    ) or "application/octet-stream"
    return Response(content=data, media_type=media_type)


@app.delete("/api/objects/{object_id}", status_code=204)
def delete_object(object_id: str, engine=Depends(get_engine)) -> Response:
    """Delete one object and its metadata record."""
    if not engine.delete_file(object_id):
        raise HTTPException(status_code=404, detail="Object not found")
    return Response(status_code=204)


@app.post("/api/tiers/optimize", response_model=TierOptimizationResult)
def optimize_tiers(engine=Depends(get_engine)) -> Dict[str, Any]:
    """Re-evaluate every object's tier against its access history and move it."""
    return engine.optimize_tiers()
