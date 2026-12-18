# tests/unit_tests/api/test_router.py
"""Integration tests for the FastAPI router using TestClient and fake operations.

These tests exercise the API entrypoint layer without a running MySQL server by
overriding the FastAPI dependencies that build NodeOperations/EdgeOperations.
"""
from __future__ import annotations

from typing import Any

import pytest
from fastapi.testclient import TestClient


class TestStatusEndpoint:
    def test_status(self, api_client: TestClient) -> None:
        response = api_client.get("/api")
        assert response.status_code == 200
        assert response.json()["success"] is True


class TestNodeEndpoints:
    def test_nodes_save(self, api_client: TestClient) -> None:
        payload: dict[str, Any] = {
            "node": {
                "type": "Course",
                "id": "CS-433",
                "title": "Machine Learning",
            }
        }
        response = api_client.post("/api/nodes/save", json=payload)
        assert response.status_code == 200
        data = response.json()
        assert data["success"] is True
        assert data["saved_key"] == {"type": "Course", "id": "CS-433"}

    def test_nodes_exists(self, api_client: TestClient) -> None:
        # Pre-populate through the API
        api_client.post("/api/nodes/save", json={"node": {"type": "Course", "id": "CS-433"}})

        response = api_client.post("/api/nodes/exists", json={"key": {"type": "Course", "id": "CS-433"}})
        assert response.status_code == 200
        assert response.json()["exists"] is True

    def test_nodes_get_not_found(self, api_client: TestClient) -> None:
        response = api_client.post("/api/nodes/get", json={"key": {"type": "Course", "id": "MISSING"}})
        assert response.status_code == 200
        assert response.json()["found"] is False

    def test_nodes_get_found(self, api_client: TestClient) -> None:
        api_client.post(
            "/api/nodes/save",
            json={"node": {"type": "Course", "id": "CS-433", "title": "Machine Learning"}},
        )
        response = api_client.post("/api/nodes/get", json={"key": {"type": "Course", "id": "CS-433"}})
        assert response.status_code == 200
        data = response.json()
        assert data["found"] is True
        assert data["node"]["id"] == "CS-433"

    def test_nodes_save_many(self, api_client: TestClient) -> None:
        payload: dict[str, Any] = {
            "node_list": [
                {"type": "Course", "id": "CS-433"},
                {"type": "Course", "id": "MATH-203"},
            ]
        }
        response = api_client.post("/api/nodes/save_many", json=payload)
        assert response.status_code == 200
        data = response.json()
        assert data["success"] is True
        assert data["count"] == 2

    def test_nodes_delete(self, api_client: TestClient) -> None:
        api_client.post("/api/nodes/save", json={"node": {"type": "Course", "id": "CS-433"}})
        response = api_client.post("/api/nodes/delete", json={"key": {"type": "Course", "id": "CS-433"}})
        assert response.status_code == 200
        assert response.json()["success"] is True

        exists = api_client.post("/api/nodes/exists", json={"key": {"type": "Course", "id": "CS-433"}})
        assert exists.json()["exists"] is False

    # Public Method: Verify ordered node pages and their public continuation metadata.
    def test_nodes_list(self, api_client: TestClient) -> None:
        # Insert two nodes in reverse ID order so the response verifies deterministic sorting.
        api_client.post("/api/nodes/save", json={"node": {"type": "Course", "id": "CS-433"}})
        api_client.post("/api/nodes/save", json={"node": {"type": "Course", "id": "CS-250"}})

        # Request one-row pages, omitting the initial offset to verify its default value.
        first_response = api_client.post("/api/nodes/list", json={"type": "Course", "limit": 1})
        second_response = api_client.post("/api/nodes/list", json={
            "type"   : "Course",
            "limit"  : 1,
            "offset" : 1,
        })

        # The page coordinates and continuation flag describe two non-overlapping responses.
        assert first_response.status_code == 200
        assert second_response.status_code == 200
        first_page = first_response.json()
        second_page = second_response.json()
        assert [node["id"] for node in first_page["nodes"]] == ["CS-250"]
        assert first_page["count"] == 1
        assert first_page["limit"] == 1
        assert first_page["offset"] == 0
        assert first_page["has_more"] is True
        assert [node["id"] for node in second_page["nodes"]] == ["CS-433"]
        assert second_page["count"] == 1
        assert second_page["offset"] == 1
        assert second_page["has_more"] is False

    # Public Method: Ensure legacy unlimited node requests fail instead of returning one silent page.
    def test_nodes_list_requires_limit(self, api_client: TestClient) -> None:
        # Omit the required limit from an otherwise valid node-list request.
        response = api_client.post("/api/nodes/list", json={"type": "Course"})

        # Validation prevents an unbounded query and makes the client migration explicit.
        assert response.status_code == 422

    # Public Method: Reject node page coordinates outside the supported memory bounds.
    @pytest.mark.parametrize("pagination", [
        {"limit": 0},
        {"limit": 5001},
        {"limit": 1000, "offset": -1},
    ])
    def test_nodes_list_rejects_invalid_pagination(
        self,
        api_client: TestClient,
        pagination: dict[str, int],
    ) -> None:
        # Merge each invalid pagination payload into an otherwise correct request.
        response = api_client.post("/api/nodes/list", json={
            "type" : "Course",
            **pagination,
        })

        # Validation rejects each payload before any repository work can begin.
        assert response.status_code == 422

    def test_nodes_save_rejects_non_string_custom_field_value(self, api_client: TestClient) -> None:
        payload: dict[str, Any] = {
            "node": {
                "type": "Course",
                "id": "CS-433",
                "custom_fields": [
                    {"field_name": "credits", "field_value": 2},
                ],
            }
        }
        response = api_client.post("/api/nodes/save", json=payload)
        assert response.status_code == 422
        assert any(
            error["loc"] == ["body", "node", "custom_fields", 0, "field_value"]
            for error in response.json()["detail"]
        )


class TestEdgeEndpoints:
    # Public Method: Verify ordered edge pages and their public continuation metadata.
    def test_edges_list_uses_limit_and_offset(self, api_client: TestClient) -> None:
        # Populate three edges in non-sorted insertion order to verify response ordering.
        for from_id, to_id in (("CS-433", "p-1"), ("MATH-203", "p-3"), ("CS-250", "p-2")):
            response = api_client.post("/api/edges/save", json={
                "edge": {
                    "from_type" : "Course",
                    "from_id"   : from_id,
                    "to_type"   : "Person",
                    "to_id"     : to_id,
                    "context"   : "teacher",
                }
            })
            assert response.status_code == 200

        # Request a short first page without an offset to confirm that offset defaults to zero.
        first_response = api_client.post("/api/edges/list", json={
            "from_type" : "Course",
            "to_type"   : "Person",
            "limit"     : 2,
        })
        second_response = api_client.post("/api/edges/list", json={
            "from_type" : "Course",
            "to_type"   : "Person",
            "limit"     : 2,
            "offset"    : 2,
        })

        # Both calls succeed and expose coordinates plus non-overlapping deterministic pages.
        assert first_response.status_code == 200
        assert second_response.status_code == 200
        first_page = first_response.json()
        second_page = second_response.json()
        assert [edge["from_id"] for edge in first_page["edges"]] == ["CS-250", "CS-433"]
        assert first_page["count"] == 2
        assert first_page["limit"] == 2
        assert first_page["offset"] == 0
        assert first_page["has_more"] is True
        assert [edge["from_id"] for edge in second_page["edges"]] == ["MATH-203"]
        assert second_page["count"] == 1
        assert second_page["offset"] == 2
        assert second_page["has_more"] is False

    # Public Method: Ensure legacy unlimited requests fail explicitly instead of truncating data.
    def test_edges_list_requires_limit(self, api_client: TestClient) -> None:
        # Omit the required limit while preserving every previously required filter field.
        response = api_client.post("/api/edges/list", json={
            "from_type" : "Course",
            "to_type"   : "Person",
        })

        # Validation prevents both an unbounded database read and a silent partial export.
        assert response.status_code == 422

    # Public Method: Reject page coordinates that are outside the supported memory bounds.
    @pytest.mark.parametrize("pagination", [
        {"limit": 0},
        {"limit": 5001},
        {"limit": 1000, "offset": -1},
    ])
    def test_edges_list_rejects_invalid_pagination(
        self,
        api_client: TestClient,
        pagination: dict[str, int],
    ) -> None:
        # Combine each invalid pagination payload with an otherwise valid edge-list request.
        response = api_client.post("/api/edges/list", json={
            "from_type" : "Course",
            "to_type"   : "Person",
            **pagination,
        })

        # Pydantic rejects invalid values before the repository can issue a database read.
        assert response.status_code == 422

    def test_edges_save(self, api_client: TestClient) -> None:
        payload: dict[str, Any] = {
            "edge": {
                "from_type": "Course",
                "from_id": "CS-433",
                "to_type": "Person",
                "to_id": "p-1",
                "context": "teacher",
            }
        }
        response = api_client.post("/api/edges/save", json=payload)
        assert response.status_code == 200
        assert response.json()["success"] is True

    def test_edges_save_defaults_context_to_part_of(self, api_client: TestClient) -> None:
        # "Lecture" -> "Course" with context "part of" is an allowed edge type.
        payload: dict[str, Any] = {
            "edge": {
                "from_type": "Lecture",
                "from_id": "lec-1",
                "to_type": "Course",
                "to_id": "CS-433",
            }
        }
        response = api_client.post("/api/edges/save", json=payload)
        assert response.status_code == 200
        data = response.json()
        assert data["success"] is True
        assert data["saved_key"]["context"] == "part of"

    def test_edges_exists(self, api_client: TestClient) -> None:
        api_client.post("/api/edges/save", json={
            "edge": {
                "from_type": "Course", "from_id": "CS-433",
                "to_type": "Person", "to_id": "p-1",
                "context": "teacher",
            }
        })
        response = api_client.post("/api/edges/exists", json={
            "key": {
                "from_type": "Course", "from_id": "CS-433",
                "to_type": "Person", "to_id": "p-1",
                "context": "teacher",
            }
        })
        assert response.status_code == 200
        assert response.json()["exists"] is True

    def test_edges_delete_many(self, api_client: TestClient) -> None:
        api_client.post("/api/edges/save", json={
            "edge": {
                "from_type": "Course", "from_id": "CS-433",
                "to_type": "Person", "to_id": "p-1",
                "context": "teacher",
            }
        })
        response = api_client.post("/api/edges/delete_many", json={
            "key_list": [{
                "from_type": "Course", "from_id": "CS-433",
                "to_type": "Person", "to_id": "p-1",
                "context": "teacher",
            }]
        })
        assert response.status_code == 200
        data = response.json()
        assert data["success"] is True
        assert data["n_deleted"] == 1

    def test_edges_save_rejects_non_string_custom_field_value(self, api_client: TestClient) -> None:
        payload: dict[str, Any] = {
            "edge": {
                "from_type": "Course",
                "from_id": "CS-433",
                "to_type": "Person",
                "to_id": "p-1",
                "context": "teacher",
                "custom_fields": [
                    {"field_name": "credits", "field_value": 2},
                ],
            }
        }
        response = api_client.post("/api/edges/save", json=payload)
        assert response.status_code == 422
        assert any(
            error["loc"] == ["body", "edge", "custom_fields", 0, "field_value"]
            for error in response.json()["detail"]
        )
