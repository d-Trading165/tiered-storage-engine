"""Tests for the FastAPI control plane, driven through the real ASGI app."""

import json

import pytest
from fastapi.testclient import TestClient

from control_plane.app import app, get_engine


@pytest.fixture
def client(storage_config):
    """A TestClient whose engine is rooted in a temp directory."""
    import storage_core

    engine = storage_core.StorageEngine(str(storage_config))
    app.dependency_overrides[get_engine] = lambda: engine
    try:
        yield TestClient(app)
    finally:
        app.dependency_overrides.clear()


def test_health_reports_the_active_backend(client):
    response = client.get("/health")

    assert response.status_code == 200
    body = response.json()
    assert body["status"] == "ok"
    assert body["backend"] in {"rust", "python"}
    assert isinstance(body["rust_enabled"], bool)


def test_storing_json_returns_a_created_record(client):
    response = client.post(
        "/api/objects/json",
        json={"path": "trades/day1.json", "data": {"rows": [1, 2, 3]}},
    )

    assert response.status_code == 201
    record = response.json()
    assert record["original_path"] == "trades/day1.json"
    assert record["id"]


def test_stored_json_can_be_read_back_unchanged(client):
    payload = {"rows": [{"i": i} for i in range(200)]}
    created = client.post(
        "/api/objects/json", json={"path": "trades/day1.json", "data": payload}
    ).json()

    response = client.get(f"/api/objects/{created['id']}/content")

    assert response.status_code == 200
    assert json.loads(response.content) == payload


def test_uploaded_files_round_trip(client):
    payload = b"col_a,col_b\n1,2\n3,4\n" * 500

    created = client.post(
        "/api/objects", files={"file": ("prices.csv", payload, "text/csv")}
    ).json()
    fetched = client.get(f"/api/objects/{created['id']}/content")

    assert fetched.status_code == 200
    assert fetched.content == payload


def test_an_explicit_tier_is_honoured(client):
    record = client.post(
        "/api/objects/json",
        json={"path": "notes.json", "data": {"a": 1}, "tier": "cold"},
    ).json()

    assert record["tier"] == "cold"


def test_oversized_uploads_are_rejected(client, monkeypatch):
    monkeypatch.setenv("STORAGE_MAX_UPLOAD_BYTES", "128")

    response = client.post(
        "/api/objects", files={"file": ("big.bin", b"x" * 4096, "application/octet-stream")}
    )

    assert response.status_code == 413


def test_listing_returns_stored_objects(client):
    client.post("/api/objects/json", json={"path": "a.json", "data": {"a": 1}})
    client.post("/api/objects/json", json={"path": "b.json", "data": {"b": 2}})

    response = client.get("/api/objects")

    assert response.status_code == 200
    assert {r["original_path"] for r in response.json()} == {"a.json", "b.json"}


def test_listing_can_filter_by_tier(client):
    client.post("/api/objects/json", json={"path": "a.json", "data": {"a": 1}})
    client.post(
        "/api/objects/json", json={"path": "b.json", "data": {"b": 2}, "tier": "cold"}
    )

    response = client.get("/api/objects", params={"tier": "cold"})

    assert [r["original_path"] for r in response.json()] == ["b.json"]


def test_listing_rejects_a_nonsense_limit(client):
    assert client.get("/api/objects", params={"limit": 0}).status_code == 422


def test_metadata_lookup_returns_the_record(client):
    created = client.post(
        "/api/objects/json", json={"path": "a.json", "data": {"a": 1}}
    ).json()

    response = client.get(f"/api/objects/{created['id']}")

    assert response.status_code == 200
    assert response.json()["id"] == created["id"]


def test_unknown_objects_are_404(client):
    assert client.get("/api/objects/nope").status_code == 404
    assert client.get("/api/objects/nope/content").status_code == 404
    assert client.delete("/api/objects/nope").status_code == 404


def test_delete_removes_the_object(client):
    created = client.post(
        "/api/objects/json", json={"path": "a.json", "data": {"a": 1}}
    ).json()

    assert client.delete(f"/api/objects/{created['id']}").status_code == 204
    assert client.get(f"/api/objects/{created['id']}").status_code == 404


def test_statistics_count_what_was_stored(client):
    client.post("/api/objects/json", json={"path": "a.json", "data": {"a": 1}})

    stats = client.get("/api/statistics").json()

    assert stats["total_files"] == 1
    assert "tiers" in stats


def test_performance_endpoint_describes_the_backend(client):
    body = client.get("/api/performance").json()

    assert "backend" in body
    assert "features" in body


def test_tier_optimization_endpoint_returns_a_summary(client):
    client.post("/api/objects/json", json={"path": "a.json", "data": {"a": 1}})

    response = client.post("/api/tiers/optimize")

    assert response.status_code == 200
    assert response.json()["optimization_complete"] is True


def test_a_malformed_body_is_rejected(client):
    assert client.post("/api/objects/json", json={"data": {"a": 1}}).status_code == 422
