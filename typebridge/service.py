"""Product service coordinating registry, conversion, transactions and watch."""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from typing import Any, Mapping, Sequence
import uuid

from .conversion import ConversionEngine
from .errors import Conflict, Invalid, NotFound
from .model import (
    OwnerEntry,
    ResourceKey,
    ResourceRecord,
    deep_copy,
    digest_json,
    resource_envelope,
    spec_hash,
    strip_server_fields,
    validate_batch_id,
    validate_manager,
)
from .ownership import OwnershipManager
from .registry import Registry, RegistrySnapshot, default_registry_mapping
from .storage import Database, Transaction
from .watch import WatchProjector


@dataclass(slots=True, frozen=True)
class MutationResult:
    object: dict[str, Any]
    event_type: str
    conversion: dict[str, Any]
    forced_from: tuple[str, ...] = ()

    def as_dict(self) -> dict[str, Any]:
        body = deep_copy(self.object)
        body.setdefault("_typebridge", {})["conversion"] = deep_copy(self.conversion)
        if self.forced_from:
            body["_typebridge"]["forcedOwnershipFrom"] = list(self.forced_from)
        return body


@dataclass(slots=True, frozen=True)
class BatchApplyResult:
    batch_id: str
    registry_revision: int
    items: tuple[dict[str, Any], ...]
    replayed: bool = False

    def as_dict(self) -> dict[str, Any]:
        return {
            "apiVersion": "typebridge.io/v1",
            "kind": "WidgetApplyList",
            "metadata": {
                "batchId": self.batch_id,
                "registryRevision": self.registry_revision,
                "count": len(self.items),
            },
            "items": [deep_copy(item) for item in self.items],
        }


class TypeBridgeService:
    def __init__(self, database: Database, registry: Registry) -> None:
        self.database = database
        self.registry = registry
        self.converter = ConversionEngine()
        self.ownership = OwnershipManager(self.converter)
        self.watch = WatchProjector(database, registry, self.converter, self.ownership)
        self._persist_loaded_registry()

    @classmethod
    def open(
        cls,
        database_path: str | Path,
        *,
        registry_path: str | Path | None = None,
        storage_version: str = "v1",
    ) -> "TypeBridgeService":
        database = Database(database_path)
        if registry_path is None:
            registry = Registry.from_mapping(default_registry_mapping(storage_version=storage_version))
        else:
            registry = Registry.from_file(registry_path)
        service = cls(database, registry)
        service._load_persisted_registry()
        return service

    def get(self, api_version: str, namespace: str, name: str) -> dict[str, Any]:
        snapshot = self.registry.current()
        snapshot.version(api_version, require_served=True)
        key = ResourceKey(namespace, name)
        with self.database.read() as tx:
            record = tx.require_resource(key)
            owners = tx.list_owners(key)
        return self._render(record, owners, api_version, snapshot)

    def list(
        self,
        api_version: str,
        *,
        namespace: str | None = None,
        limit: int = 100,
        continue_resource_version: int = 0,
    ) -> dict[str, Any]:
        snapshot = self.registry.current()
        snapshot.version(api_version, require_served=True)
        with self.database.read() as tx:
            records = tx.list_resources(
                namespace=namespace,
                after_resource_version=continue_resource_version,
                limit=limit,
            )
            rendered = [self._render(record, tx.list_owners(record.key), api_version, snapshot) for record in records]
            current = tx.current_resource_version()
        cursor = records[-1].resource_version if records else current
        return {
            "apiVersion": f"typebridge.io/{api_version}",
            "kind": "WidgetList",
            "metadata": {
                "resourceVersion": str(current),
                "continueResourceVersion": str(cursor),
            },
            "items": rendered,
        }

    def create(
        self,
        api_version: str,
        namespace: str,
        body: Mapping[str, Any],
        *,
        field_manager: str | None = None,
    ) -> MutationResult:
        snapshot = self.registry.current()
        snapshot.version(api_version, require_served=True)
        name = self._body_name(body)
        key = ResourceKey(namespace, name)
        storage = snapshot.storage_version
        projected = self.converter.convert(body, api_version, storage, snapshot)
        canonical, _ = self.converter.canonicalize(body, api_version, snapshot)
        with self.database.transaction() as tx:
            if tx.get_resource(key) is not None:
                raise Conflict("resource already exists", namespace=namespace, name=name)
            record = tx.insert_resource(
                key=key,
                storage_version=storage,
                registry_revision=snapshot.revision,
                object=projected.object,
            )
            owners = self.ownership.update(
                canonical=canonical,
                owners=(),
                manager=field_manager,
                api_version=api_version,
            )
            tx.replace_owners(key, owners)
            self._maybe_fault(tx, "after_resource_before_event")
            tx.append_event(
                resource_version=record.resource_version,
                event_type="ADDED",
                key=key,
                uid=record.uid,
                storage_version=record.storage_version,
                registry_revision=snapshot.revision,
                object=record.object,
                owners=owners,
                source="api-create",
                semantic_change=True,
            )
        return MutationResult(
            object=self._render(record, owners, api_version, snapshot),
            event_type="ADDED",
            conversion=projected.receipt.as_dict(),
        )

    def replace(
        self,
        api_version: str,
        namespace: str,
        name: str,
        body: Mapping[str, Any],
        *,
        expected_resource_version: int,
        field_manager: str | None = None,
    ) -> MutationResult:
        snapshot = self.registry.current()
        snapshot.version(api_version, require_served=True)
        key = ResourceKey(namespace, name)
        body_name = self._body_name(body)
        if body_name != name:
            raise Invalid("body metadata.name does not match request path", bodyName=body_name, pathName=name)
        storage = snapshot.storage_version
        projected = self.converter.convert(body, api_version, storage, snapshot)
        canonical, _ = self.converter.canonicalize(body, api_version, snapshot)
        with self.database.transaction() as tx:
            current = tx.require_resource(key)
            if current.resource_version != expected_resource_version:
                raise Conflict(
                    "resourceVersion precondition failed",
                    expectedResourceVersion=str(expected_resource_version),
                    currentResourceVersion=str(current.resource_version),
                )
            current_canonical, _ = self.converter.canonicalize(
                current.object, current.storage_version, self._snapshot_for_record(current)
            )
            generation = current.generation + (1 if spec_hash(canonical) != spec_hash(current_canonical) else 0)
            owners = self.ownership.update(
                canonical=canonical,
                owners=tx.list_owners(key),
                manager=field_manager,
                api_version=api_version,
            )
            record = tx.update_resource(
                key=key,
                expected_resource_version=current.resource_version,
                storage_version=storage,
                registry_revision=snapshot.revision,
                object=projected.object,
                generation=generation,
            )
            tx.replace_owners(key, owners)
            self._maybe_fault(tx, "after_resource_before_event")
            tx.append_event(
                resource_version=record.resource_version,
                event_type="MODIFIED",
                key=key,
                uid=record.uid,
                storage_version=record.storage_version,
                registry_revision=snapshot.revision,
                object=record.object,
                owners=owners,
                source="api-replace",
                semantic_change=True,
            )
        return MutationResult(
            object=self._render(record, owners, api_version, snapshot),
            event_type="MODIFIED",
            conversion=projected.receipt.as_dict(),
        )

    def apply(
        self,
        api_version: str,
        namespace: str,
        name: str,
        body: Mapping[str, Any],
        *,
        field_manager: str,
        force: bool = False,
    ) -> MutationResult:
        snapshot = self.registry.current()
        snapshot.version(api_version, require_served=True)
        key = ResourceKey(namespace, name)
        body_name = self._body_name(body)
        if body_name != name:
            raise Invalid("body metadata.name does not match request path", bodyName=body_name, pathName=name)
        with self.database.transaction() as tx:
            return self._apply_in_tx(
                tx,
                snapshot,
                api_version,
                key,
                body,
                field_manager=field_manager,
                force=force,
            )

    def apply_batch(
        self,
        items: Sequence[Mapping[str, Any]],
        *,
        field_manager: str,
        batch_id: str | None = None,
        namespace: str = "default",
        force: bool = False,
    ) -> BatchApplyResult:
        """Declare a set of related objects as one all-or-nothing change.

        Every object may name its own served API version, but the whole batch is
        interpreted against the registry revision pinned here.  Ownership
        conflicts abort the entire batch: no object, owner set, or event is
        written.  All watch events carry the batch id so a watcher can correlate
        the changes, and replaying the same batch id with identical content
        returns the committed result without writing anything.
        """
        validate_manager(field_manager)
        identifier = str(uuid.uuid4()) if batch_id is None else batch_id
        validate_batch_id(identifier)
        if not items:
            raise Invalid("batch must contain at least one object")

        prepared: list[tuple[str, ResourceKey, Mapping[str, Any]]] = []
        seen_keys: set[ResourceKey] = set()
        for item in items:
            if not isinstance(item, Mapping):
                raise Invalid("batch item must be an object")
            api_version = self._item_version(item)
            key = ResourceKey(self._item_namespace(item, namespace), self._body_name(item))
            if key in seen_keys:
                raise Invalid(
                    "batch declares the same object more than once",
                    namespace=key.namespace,
                    name=key.name,
                )
            seen_keys.add(key)
            prepared.append((api_version, key, item))

        # The canonical content hash decides idempotent identity.  It never
        # depends on the active registry, so a replay is recognized even after
        # a later registry publication.
        content_hash = digest_json(
            {
                "items": [deep_copy(item) for item in items],
                "fieldManager": field_manager,
                "force": bool(force),
                "namespace": namespace,
            }
        )

        with self.database.transaction() as tx:
            existing = tx.get_batch(identifier)
            if existing is not None:
                if existing["contentHash"] != content_hash:
                    raise Conflict(
                        "batch id was already used with different content",
                        batchId=identifier,
                    )
                return BatchApplyResult(
                    batch_id=identifier,
                    registry_revision=int(existing["registryRevision"]),
                    items=tuple(existing["response"]["items"]),
                    replayed=True,
                )

            # Pin exactly one registry revision for the entire batch.
            snapshot = self.registry.current()
            for api_version, _key, _item in prepared:
                snapshot.version(api_version, require_served=True)

            rendered: list[dict[str, Any]] = []
            for api_version, key, item in prepared:
                result = self._apply_in_tx(
                    tx,
                    snapshot,
                    api_version,
                    key,
                    item,
                    field_manager=field_manager,
                    force=force,
                    batch_id=identifier,
                )
                rendered.append(result.as_dict())
            outcome = BatchApplyResult(
                batch_id=identifier,
                registry_revision=snapshot.revision,
                items=tuple(rendered),
            )
            tx.insert_batch(
                batch_id=identifier,
                content_hash=content_hash,
                registry_revision=snapshot.revision,
                response=outcome.as_dict(),
            )
        return outcome

    def _apply_in_tx(
        self,
        tx: Transaction,
        snapshot: RegistrySnapshot,
        api_version: str,
        key: ResourceKey,
        body: Mapping[str, Any],
        *,
        field_manager: str,
        force: bool,
        batch_id: str | None = None,
    ) -> MutationResult:
        current = tx.get_resource(key)
        current_canonical = None
        current_owners: Sequence[OwnerEntry] = ()
        if current is not None:
            current_canonical, _ = self.converter.canonicalize(
                current.object, current.storage_version, self._snapshot_for_record(current)
            )
            current_owners = tx.list_owners(key)
        decision = self.ownership.apply(
            current_canonical=current_canonical,
            desired_external=body,
            owners=current_owners,
            manager=field_manager,
            api_version=api_version,
            snapshot=snapshot,
            force=force,
        )
        storage_object, warnings = self.converter.project_canonical(
            decision.object, snapshot.storage_version, snapshot
        )
        if current is None:
            record = tx.insert_resource(
                key=key,
                storage_version=snapshot.storage_version,
                registry_revision=snapshot.revision,
                object=storage_object,
            )
            event_type = "ADDED"
        else:
            generation = current.generation + (
                1 if spec_hash(decision.object) != spec_hash(current_canonical or {}) else 0
            )
            record = tx.update_resource(
                key=key,
                expected_resource_version=current.resource_version,
                storage_version=snapshot.storage_version,
                registry_revision=snapshot.revision,
                object=storage_object,
                generation=generation,
            )
            event_type = "MODIFIED"
        tx.replace_owners(key, decision.owners)
        self._maybe_fault(tx, "after_resource_before_event")
        tx.append_event(
            resource_version=record.resource_version,
            event_type=event_type,
            key=key,
            uid=record.uid,
            storage_version=record.storage_version,
            registry_revision=snapshot.revision,
            object=record.object,
            owners=decision.owners,
            source="api-apply",
            semantic_change=True,
            batch_id=batch_id,
        )
        conversion = {
            "sourceVersion": api_version,
            "targetVersion": snapshot.storage_version,
            "registryRevision": snapshot.revision,
            "warnings": list(warnings),
        }
        return MutationResult(
            object=self._render(record, decision.owners, api_version, snapshot),
            event_type=event_type,
            conversion=conversion,
            forced_from=decision.forced_from,
        )

    def delete(
        self,
        api_version: str,
        namespace: str,
        name: str,
        *,
        expected_resource_version: int | None = None,
    ) -> dict[str, Any]:
        snapshot = self.registry.current()
        snapshot.version(api_version, require_served=True)
        key = ResourceKey(namespace, name)
        with self.database.transaction() as tx:
            record = tx.require_resource(key)
            owners = tx.list_owners(key)
            tombstone = self._render(record, owners, api_version, snapshot)
            deleted = tx.delete_resource(key, expected_resource_version=expected_resource_version)
            resource_version = tx.allocate_resource_version()
            tx.append_event(
                resource_version=resource_version,
                event_type="DELETED",
                key=key,
                uid=deleted.uid,
                storage_version=deleted.storage_version,
                registry_revision=snapshot.revision,
                object=deleted.object,
                owners=owners,
                source="api-delete",
                semantic_change=True,
            )
        tombstone["metadata"]["resourceVersion"] = str(resource_version)
        return tombstone

    def publish_registry(self, raw: Mapping[str, Any], *, source: str = "api") -> dict[str, Any]:
        candidate = self.registry.publish_mapping(raw, source=source)
        with self.database.transaction() as tx:
            tx.save_registry_snapshot(
                revision=candidate.revision,
                fingerprint=candidate.fingerprint,
                content=raw,
                active=True,
            )
        return candidate.describe()

    def configure_fault(self, name: str, remaining: int, payload: Mapping[str, Any] | None = None) -> None:
        if remaining < 0:
            raise Invalid("fault remaining count cannot be negative")
        with self.database.transaction() as tx:
            tx.set_fault(name, remaining, payload)

    def health(self) -> dict[str, Any]:
        with self.database.read() as tx:
            version = tx.current_resource_version()
            compacted = tx.compacted_through()
        return {
            "status": "ok",
            "resourceVersion": str(version),
            "compactedThrough": str(compacted),
            "registry": self.registry.current().describe(),
            "integrity": self.database.integrity_check(),
        }

    def _render(
        self,
        record: ResourceRecord,
        owners: Sequence[OwnerEntry],
        api_version: str,
        snapshot: RegistrySnapshot,
    ) -> dict[str, Any]:
        projected = self.converter.convert(record.object, record.storage_version, api_version, snapshot)
        return resource_envelope(
            api_version=api_version,
            record=record,
            projected=projected.object,
            managed_fields=self.ownership.render(owners, api_version=api_version, snapshot=snapshot),
        )

    def _snapshot_for_record(self, record: ResourceRecord) -> RegistrySnapshot:
        try:
            return self.registry.at(record.registry_revision)
        except NotFound:
            return self.registry.current()

    def _persist_loaded_registry(self) -> None:
        snapshot = self.registry.current()
        with self.database.transaction() as tx:
            tx.save_registry_snapshot(
                revision=snapshot.revision,
                fingerprint=snapshot.fingerprint,
                content=self._snapshot_to_mapping(snapshot),
                active=True,
            )

    def _load_persisted_registry(self) -> None:
        with self.database.read() as tx:
            snapshots = tx.load_registry_snapshots()
        for item in snapshots:
            if item["revision"] in self.registry.loaded_revisions():
                continue
            candidate = self.registry.publish_mapping(item["content"], source="database")

    @staticmethod
    def _snapshot_to_mapping(snapshot: RegistrySnapshot) -> dict[str, Any]:
        return {
            "revision": snapshot.revision,
            "versions": {
                name: {
                    "served": item.served,
                    "storage": item.storage,
                    "deprecated": item.deprecated,
                    "unknownFieldPath": item.unknown_field_path,
                    "fields": {
                        rule.canonical: {
                            "path": rule.external,
                            **({"required": True} if rule.required else {}),
                            **({"default": deep_copy(rule.default)} if rule.has_default else {}),
                        }
                        for rule in item.fields
                    },
                }
                for name, item in snapshot.versions.items()
            },
            "edges": [
                {"from": edge.source, "to": edge.target, "lossless": edge.lossless, "cost": edge.cost}
                for edge in snapshot.edges
            ],
        }

    @staticmethod
    def _body_name(body: Mapping[str, Any]) -> str:
        metadata = body.get("metadata")
        if not isinstance(metadata, Mapping) or not isinstance(metadata.get("name"), str):
            raise Invalid("metadata.name is required")
        return str(metadata["name"])

    @staticmethod
    def _item_version(item: Mapping[str, Any]) -> str:
        raw = item.get("apiVersion")
        if not isinstance(raw, str) or not raw:
            raise Invalid("batch item requires apiVersion")
        if "/" in raw:
            group, _, version = raw.partition("/")
            if group != "typebridge.io":
                raise Invalid("batch item apiVersion group is not served", apiVersion=raw)
            raw = version
        return raw

    @staticmethod
    def _item_namespace(item: Mapping[str, Any], default: str) -> str:
        metadata = item.get("metadata")
        if isinstance(metadata, Mapping) and metadata.get("namespace") is not None:
            return str(metadata["namespace"])
        return default

    @staticmethod
    def _maybe_fault(tx: Transaction, name: str) -> None:
        payload = tx.consume_fault(name)
        if payload is not None:
            raise RuntimeError(str(payload.get("message", f"injected fault: {name}")))
