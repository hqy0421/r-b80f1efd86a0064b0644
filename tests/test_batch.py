from __future__ import annotations

from pathlib import Path
import tempfile
import unittest

from typebridge.errors import Conflict, Invalid
from typebridge.model import ResourceKey
from typebridge.registry import default_registry_mapping
from typebridge.service import TypeBridgeService


class BatchApplyTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temp = tempfile.TemporaryDirectory()
        self.path = Path(self.temp.name) / "db.sqlite"
        self.service = TypeBridgeService.open(self.path)

    def tearDown(self) -> None:
        self.temp.cleanup()

    def v1(self, name: str, size: int = 2) -> dict:
        return {
            "apiVersion": "typebridge.io/v1",
            "kind": "Widget",
            "metadata": {"name": name, "labels": {"team": "platform"}},
            "spec": {"size": size, "image": f"{name}:v1", "public": True},
        }

    def v2(self, name: str, replicas: int = 3) -> dict:
        return {
            "apiVersion": "typebridge.io/v2",
            "kind": "Widget",
            "metadata": {"name": name},
            "spec": {"replicas": replicas, "container": {"image": f"{name}:v2"}},
        }

    def _count_events(self) -> int:
        with self.service.database.read() as tx:
            return len(tx.list_events(after_resource_version=0, limit=1000))

    def _count_resources(self) -> int:
        with self.service.database.read() as tx:
            return len(tx.list_resources(limit=1000))

    def test_mixed_versions_commit_and_share_batch_id(self) -> None:
        result = self.service.apply_batch(
            [self.v1("alpha"), self.v2("beta")],
            field_manager="controller",
            batch_id="batch-1",
        )
        self.assertEqual(result.registry_revision, self.service.registry.current().revision)
        self.assertEqual(len(result.items), 2)
        versions = sorted(item["apiVersion"] for item in result.items)
        self.assertEqual(versions, ["typebridge.io/v1", "typebridge.io/v2"])
        # Both objects are readable through the other version too.
        self.assertEqual(self.service.get("v2", "default", "alpha")["spec"]["replicas"], 2)

        page = self.service.watch.page(
            api_version="v1", after_resource_version=0, namespace="default", limit=100
        )
        self.assertEqual(len(page.events), 2)
        self.assertEqual({event["batchId"] for event in page.events}, {"batch-1"})

    def test_single_registry_revision_interpreted_the_whole_batch(self) -> None:
        self.service.apply_batch(
            [self.v1("alpha")], field_manager="controller", batch_id="rev-1"
        )
        # Publish a newer registry revision; a fresh batch pins the newer one,
        # while the earlier batch result keeps the revision it was built on.
        self.service.publish_registry(
            default_registry_mapping(storage_version="v2", revision=2), source="test"
        )
        fresh = self.service.apply_batch(
            [self.v2("beta")], field_manager="controller", batch_id="rev-2"
        )
        self.assertEqual(fresh.registry_revision, 2)
        with self.service.database.read() as tx:
            alpha = tx.require_resource(ResourceKey("default", "alpha"))
        self.assertEqual(alpha.registry_revision, 1)

    def test_ownership_conflict_aborts_entire_batch(self) -> None:
        # Seed an object and let another manager own spec.replicas.
        self.service.apply(
            "v1", "default", "alpha", self.v1("alpha", size=2), field_manager="other"
        )
        before_events = self._count_events()
        before_resources = self._count_resources()

        with self.assertRaises(Conflict):
            self.service.apply_batch(
                [self.v1("gamma"), self.v2("alpha", replicas=9)],
                field_manager="controller",
                batch_id="conflict-1",
            )

        # No object, owner set, or event changed, and no batch was recorded.
        self.assertEqual(self._count_events(), before_events)
        self.assertEqual(self._count_resources(), before_resources)
        listing = self.service.list("v1", namespace="default")
        self.assertNotIn("gamma", [item["metadata"]["name"] for item in listing["items"]])
        with self.service.database.read() as tx:
            self.assertIsNone(tx.get_batch("conflict-1"))
            alpha = tx.require_resource(ResourceKey("default", "alpha"))
            owners = tx.list_owners(ResourceKey("default", "alpha"))
        self.assertEqual(alpha.generation, 1)
        self.assertEqual([entry.manager for entry in owners], ["other"])

    def test_replay_returns_original_result_without_new_events(self) -> None:
        items = [self.v1("alpha"), self.v2("beta")]
        first = self.service.apply_batch(
            items, field_manager="controller", batch_id="replay-1"
        )
        events_after_first = self._count_events()
        with self.service.database.read() as tx:
            resources_after_first = len(tx.list_resources(limit=1000))

        replay = self.service.apply_batch(
            [self.v1("alpha"), self.v2("beta")],
            field_manager="controller",
            batch_id="replay-1",
        )
        self.assertTrue(replay.replayed)
        self.assertEqual(replay.as_dict(), first.as_dict())
        self.assertEqual(self._count_events(), events_after_first)
        with self.service.database.read() as tx:
            self.assertEqual(len(tx.list_resources(limit=1000)), resources_after_first)

    def test_replay_with_different_content_is_rejected(self) -> None:
        self.service.apply_batch(
            [self.v1("alpha")], field_manager="controller", batch_id="replay-2"
        )
        with self.assertRaises(Conflict):
            self.service.apply_batch(
                [self.v1("alpha", size=99)],
                field_manager="controller",
                batch_id="replay-2",
            )
        # The original object is untouched by the rejected replay.
        self.assertEqual(self.service.get("v1", "default", "alpha")["spec"]["size"], 2)

    def test_duplicate_object_in_one_batch_is_invalid(self) -> None:
        with self.assertRaises(Invalid):
            self.service.apply_batch(
                [self.v1("alpha"), self.v2("alpha")],
                field_manager="controller",
                batch_id="dup-1",
            )

    def test_empty_batch_is_invalid(self) -> None:
        with self.assertRaises(Invalid):
            self.service.apply_batch([], field_manager="controller", batch_id="empty-1")

    def test_replay_survives_restart(self) -> None:
        first = self.service.apply_batch(
            [self.v1("alpha")], field_manager="controller", batch_id="restart-1"
        )
        restarted = TypeBridgeService.open(self.path)
        replay = restarted.apply_batch(
            [self.v1("alpha")], field_manager="controller", batch_id="restart-1"
        )
        self.assertTrue(replay.replayed)
        self.assertEqual(replay.as_dict(), first.as_dict())

    def test_replay_wins_over_a_later_registry_publication(self) -> None:
        items = [self.v1("alpha"), self.v2("beta")]
        first = self.service.apply_batch(
            items, field_manager="controller", batch_id="rev-replay"
        )
        self.service.publish_registry(
            default_registry_mapping(storage_version="v2", revision=2), source="test"
        )
        replay = self.service.apply_batch(
            [self.v1("alpha"), self.v2("beta")],
            field_manager="controller",
            batch_id="rev-replay",
        )
        self.assertTrue(replay.replayed)
        self.assertEqual(replay.registry_revision, 1)
        self.assertEqual(replay.as_dict(), first.as_dict())

    def test_fault_after_first_object_rolls_back_whole_batch(self) -> None:
        self.service.configure_fault("after_resource_before_event", 1, {"message": "stop"})
        with self.assertRaises(RuntimeError):
            self.service.apply_batch(
                [self.v1("alpha"), self.v2("beta")],
                field_manager="controller",
                batch_id="fault-1",
            )
        self.assertEqual(self.service.list("v1", namespace="default")["items"], [])
        self.assertEqual(self._count_events(), 0)
        with self.service.database.read() as tx:
            self.assertIsNone(tx.get_batch("fault-1"))


if __name__ == "__main__":
    unittest.main()
