# tests/unit_tests/application/test_ops_edge.py
"""Unit tests for EdgeOperations using a fake repository adapter."""
from __future__ import annotations

from graphregistry.application.operations.ops_edge import EdgeOperations
from graphregistry.domain.models.entities.mdl_base import EdgeKeyList
from graphregistry.domain.models.entities.mdl_edge import EdgeList
from tests.conftest import FakeEdgeRepository, make_edge


class TestEdgeOperationsCrud:
    def test_save_and_get(self, edge_ops: EdgeOperations) -> None:
        edge = make_edge(from_object_id="CS-433", to_object_id="p-1")
        saved = edge_ops.save(edge)
        assert saved.key == edge.key

        loaded = edge_ops.get(edge.key)
        assert loaded is not None
        assert loaded.key.to_tuple() == edge.key.to_tuple()

    def test_exists_many(self, edge_ops: EdgeOperations) -> None:
        edge1 = make_edge(from_object_id="CS-433", to_object_id="p-1")
        edge2 = make_edge(from_object_id="MATH-203", to_object_id="p-2")
        edge_ops.save_many(EdgeList(item_list=[edge1, edge2]))

        assert edge_ops.exists_many(EdgeKeyList(item_list=[edge1.key, edge2.key])) == [True, True]

    def test_list_with_pattern(self, edge_ops: EdgeOperations) -> None:
        edge_ops.save(make_edge(from_object_id="CS-433", to_object_id="p-1"))
        edge_ops.save(make_edge(from_object_id="CS-250", to_object_id="p-2"))
        edge_ops.save(make_edge(from_object_id="MATH-203", to_object_id="p-3"))

        rows, has_more = edge_ops.list(object_type=("Course", "Person"), id_pattern="CS*")
        assert len(rows) == 2
        assert has_more is False

    # Public Method: Verify that consecutive operation pages preserve order and continuation.
    def test_list_pages_without_duplicates(self, edge_ops: EdgeOperations) -> None:
        # Save three edges whose source IDs establish an unambiguous page order.
        edge_ops.save(make_edge(from_object_id="CS-433", to_object_id="p-1"))
        edge_ops.save(make_edge(from_object_id="CS-250", to_object_id="p-2"))
        edge_ops.save(make_edge(from_object_id="MATH-203", to_object_id="p-3"))

        # Read two-row pages so the second call exercises a non-zero offset.
        first_rows, first_has_more = edge_ops.list(
            object_type = ("Course", "Person"),
            limit       = 2,
            offset      = 0,
        )
        second_rows, second_has_more = edge_ops.list(
            object_type = ("Course", "Person"),
            limit       = 2,
            offset      = 2,
        )

        # The first page advertises continuation and the exhaustive second page does not.
        assert [row[1] for row in first_rows] == ["CS-250", "CS-433"]
        assert first_has_more is True
        assert [row[1] for row in second_rows] == ["MATH-203"]
        assert second_has_more is False

    # Public Method: Verify that an exactly full result does not advertise another page.
    def test_list_exact_page_boundary(self, edge_ops: EdgeOperations) -> None:
        # Store precisely as many edges as the requested one-page limit.
        edge_ops.save(make_edge(from_object_id="CS-433", to_object_id="p-1"))
        edge_ops.save(make_edge(from_object_id="CS-250", to_object_id="p-2"))

        # Request both rows without enough remaining data to fill the lookahead row.
        rows, has_more = edge_ops.list(
            object_type = ("Course", "Person"),
            limit       = 2,
            offset      = 0,
        )

        # The page is full, but termination is known because no additional row exists.
        assert len(rows) == 2
        assert has_more is False

    # Public Method: Verify that a filter with no matches produces an exhausted empty page.
    def test_list_empty_page(self, edge_ops: EdgeOperations) -> None:
        # Query an empty repository through the same public paginated operation.
        rows, has_more = edge_ops.list(
            object_type = ("Course", "Person"),
            limit       = 1000,
            offset      = 0,
        )

        # No rows and no continuation marker tell consumers to stop immediately.
        assert rows == []
        assert has_more is False

    def test_delete(self, edge_ops: EdgeOperations) -> None:
        edge = make_edge(from_object_id="CS-433", to_object_id="p-1")
        edge_ops.save(edge)
        assert edge_ops.exists(edge.key) is True

        deleted = edge_ops.delete(edge.key)
        assert deleted is True
        assert edge_ops.exists(edge.key) is False


class TestEdgeOperationsUpsertSemantics:
    def test_upsert_creates_when_missing(self, edge_ops: EdgeOperations) -> None:
        edge = make_edge(from_object_id="CS-433", to_object_id="p-1")
        result = edge_ops.upsert(edge)
        assert result.success is True
        assert result.created is True

    def test_upsert_updates_when_existing(self, edge_ops: EdgeOperations) -> None:
        edge = make_edge(from_object_id="CS-433", to_object_id="p-1")
        edge_ops.save(edge)
        result = edge_ops.upsert(edge)
        assert result.success is True
        assert result.created is False

    def test_insert_and_update_are_aliases(self, edge_ops: EdgeOperations) -> None:
        edge = make_edge(from_object_id="CS-433", to_object_id="p-1")
        assert edge_ops.insert(edge) is True
        assert edge_ops.update(edge) is True
