"""
Schema drift detector — the core governance engine.

Continuously snapshots the XDM schema state, diffs against baseline,
classifies changes as breaking/non-breaking/risky, and emits governance events.
"""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from datetime import datetime, timezone
from enum import Enum
from pathlib import Path
from typing import Any

import structlog
import yaml
from deepdiff import DeepDiff

from datasentinel.aep.schema_registry import SchemaInfo, SchemaRegistryClient, schema_registry
from datasentinel.config import settings

logger = structlog.get_logger(__name__)


class Severity(str, Enum):
    CRITICAL = "critical"
    WARNING = "warning"
    INFO = "info"


class ChangeType(str, Enum):
    FIELD_ADDED = "field_added"
    FIELD_REMOVED = "field_removed"
    FIELD_TYPE_CHANGED = "field_type_changed"
    FIELD_REQUIRED_CHANGED = "field_required_changed"
    IDENTITY_DESCRIPTOR_ADDED = "identity_descriptor_added"
    IDENTITY_DESCRIPTOR_REMOVED = "identity_descriptor_removed"
    FIELD_GROUP_ADDED = "field_group_added"
    FIELD_GROUP_REMOVED = "field_group_removed"
    DESCRIPTION_CHANGED = "description_changed"
    PROFILE_TOGGLE_CHANGED = "profile_toggle_changed"
    NESTING_DEPTH_EXCEEDED = "nesting_depth_exceeded"
    DUPLICATE_FIELD_GROUP = "duplicate_field_group"
    OTHER = "other"


@dataclass
class SchemaChange:
    """A single detected change in a schema."""

    schema_id: str
    schema_title: str
    change_type: ChangeType
    severity: Severity
    field_path: str
    description: str
    old_value: Any = None
    new_value: Any = None
    detected_at: datetime = field(default_factory=lambda: datetime.now(timezone.utc))


@dataclass
class DriftReport:
    """Full drift detection report for one scan cycle."""

    sandbox: str
    scan_id: str
    scanned_at: datetime
    schemas_scanned: int
    changes: list[SchemaChange]
    critical_count: int = 0
    warning_count: int = 0
    info_count: int = 0

    def __post_init__(self) -> None:
        self.critical_count = sum(1 for c in self.changes if c.severity == Severity.CRITICAL)
        self.warning_count = sum(1 for c in self.changes if c.severity == Severity.WARNING)
        self.info_count = sum(1 for c in self.changes if c.severity == Severity.INFO)

    def to_dict(self) -> dict[str, Any]:
        return {
            "sandbox": self.sandbox,
            "scan_id": self.scan_id,
            "scanned_at": self.scanned_at.isoformat(),
            "schemas_scanned": self.schemas_scanned,
            "summary": {
                "total_changes": len(self.changes),
                "critical": self.critical_count,
                "warning": self.warning_count,
                "info": self.info_count,
            },
            "changes": [
                {
                    "schema_id": c.schema_id,
                    "schema_title": c.schema_title,
                    "change_type": c.change_type.value,
                    "severity": c.severity.value,
                    "field_path": c.field_path,
                    "description": c.description,
                    "old_value": str(c.old_value) if c.old_value else None,
                    "new_value": str(c.new_value) if c.new_value else None,
                }
                for c in self.changes
            ],
        }


class GovernanceRule:
    """A configurable rule for classifying schema changes."""

    def __init__(self, name: str, severity: str, change_type: str, description: str) -> None:
        self.name = name
        self.severity = Severity(severity)
        self.change_type = ChangeType(change_type)
        self.description = description


class SchemaDriftDetector:
    """
    Detects and classifies schema changes between scan cycles.

    Workflow:
        1. Snapshot current state from Schema Registry API
        2. Diff against stored baseline
        3. Classify each change using governance rules
        4. Produce a DriftReport
        5. Store the new snapshot as the next baseline
    """

    def __init__(
        self,
        registry: SchemaRegistryClient | None = None,
    ) -> None:
        self.registry = registry or schema_registry
        self._baselines: dict[str, dict[str, Any]] = {}  # sandbox -> {schema_id -> raw}
        self._rules: list[GovernanceRule] = []
        self._scan_counter = 0

    # ── Rule loading ───────────────────────────────────────────────────

    def load_rules(self, rules_path: Path | None = None) -> None:
        """Load governance rules from a YAML file."""
        path = rules_path or settings.rules_path
        if not path.exists():
            logger.warning("drift_detector.rules_file_missing", path=str(path))
            self._load_default_rules()
            return

        with open(path) as f:
            config = yaml.safe_load(f)

        self._rules = []
        for rule_data in config.get("rules", []):
            self._rules.append(
                GovernanceRule(
                    name=rule_data["name"],
                    severity=rule_data["severity"],
                    change_type=rule_data.get("change_type", "other"),
                    description=rule_data.get("description", ""),
                )
            )
        logger.info("drift_detector.rules_loaded", count=len(self._rules))

    def _load_default_rules(self) -> None:
        """Built-in rules when no YAML is provided."""
        self._rules = [
            GovernanceRule("required_field_removed", "critical", "field_removed",
                           "A required field was removed from the schema"),
            GovernanceRule("field_type_changed", "critical", "field_type_changed",
                           "A field's data type was changed"),
            GovernanceRule("identity_descriptor_removed", "critical", "identity_descriptor_removed",
                           "An identity descriptor was removed"),
            GovernanceRule("identity_descriptor_added", "warning", "identity_descriptor_added",
                           "A new identity descriptor was added — may expand the identity graph"),
            GovernanceRule("field_group_removed", "warning", "field_group_removed",
                           "A field group was removed from the schema"),
            GovernanceRule("profile_toggle_changed", "critical", "profile_toggle_changed",
                           "Schema profile-enabled status changed"),
            GovernanceRule("nesting_depth_exceeded", "warning", "nesting_depth_exceeded",
                           "Field nesting depth exceeds recommended limit of 4"),
        ]
        logger.info("drift_detector.default_rules_loaded", count=len(self._rules))

    # ── Snapshot and diff ──────────────────────────────────────────────

    async def take_snapshot(self, sandbox: str | None = None) -> dict[str, dict[str, Any]]:
        """
        Snapshot the current schema state from the Schema Registry.

        Returns a dict of {schema_id: schema_raw_dict}.
        """
        target_sandbox = sandbox or settings.aep.sandbox_name
        schemas = await self.registry.list_schemas(sandbox=target_sandbox)

        snapshot: dict[str, dict[str, Any]] = {}
        for schema_summary in schemas:
            try:
                full_schema = await self.registry.get_schema(
                    schema_summary.schema_id, sandbox=target_sandbox
                )
                snapshot[full_schema.schema_id] = full_schema.raw
            except Exception as e:
                logger.warning(
                    "drift_detector.schema_fetch_failed",
                    schema_id=schema_summary.schema_id,
                    error=str(e),
                )

        logger.info("drift_detector.snapshot_taken", schema_count=len(snapshot))
        return snapshot

    def diff_snapshots(
        self,
        baseline: dict[str, dict[str, Any]],
        current: dict[str, dict[str, Any]],
    ) -> list[SchemaChange]:
        """
        Compare two schema snapshots and return classified changes.
        """
        changes: list[SchemaChange] = []

        all_schema_ids = set(baseline.keys()) | set(current.keys())

        for schema_id in all_schema_ids:
            old = baseline.get(schema_id)
            new = current.get(schema_id)

            if old is None and new is not None:
                # New schema added — info only
                changes.append(
                    SchemaChange(
                        schema_id=schema_id,
                        schema_title=new.get("title", "Unknown"),
                        change_type=ChangeType.OTHER,
                        severity=Severity.INFO,
                        field_path="/",
                        description=f"New schema created: {new.get('title', schema_id)}",
                    )
                )
                continue

            if old is not None and new is None:
                # Schema removed — critical
                changes.append(
                    SchemaChange(
                        schema_id=schema_id,
                        schema_title=old.get("title", "Unknown"),
                        change_type=ChangeType.OTHER,
                        severity=Severity.CRITICAL,
                        field_path="/",
                        description=f"Schema deleted: {old.get('title', schema_id)}",
                    )
                )
                continue

            if old is not None and new is not None:
                schema_changes = self._diff_single_schema(schema_id, old, new)
                changes.extend(schema_changes)

        return changes

    def _diff_single_schema(
        self,
        schema_id: str,
        old: dict[str, Any],
        new: dict[str, Any],
    ) -> list[SchemaChange]:
        """Deep-diff a single schema's old and new states."""
        changes: list[SchemaChange] = []
        title = new.get("title", old.get("title", "Unknown"))

        # --- Profile toggle change ---
        old_profile = "union" in old.get("meta:immutableTags", [])
        new_profile = "union" in new.get("meta:immutableTags", [])
        if old_profile != new_profile:
            changes.append(
                SchemaChange(
                    schema_id=schema_id,
                    schema_title=title,
                    change_type=ChangeType.PROFILE_TOGGLE_CHANGED,
                    severity=Severity.CRITICAL,
                    field_path="meta:immutableTags",
                    description=f"Profile-enabled changed: {old_profile} → {new_profile}",
                    old_value=old_profile,
                    new_value=new_profile,
                )
            )

        # --- Field group changes ---
        old_fg = set(old.get("meta:extends", []))
        new_fg = set(new.get("meta:extends", []))
        for removed_fg in old_fg - new_fg:
            changes.append(
                SchemaChange(
                    schema_id=schema_id,
                    schema_title=title,
                    change_type=ChangeType.FIELD_GROUP_REMOVED,
                    severity=Severity.WARNING,
                    field_path="meta:extends",
                    description=f"Field group removed: {removed_fg}",
                    old_value=removed_fg,
                )
            )
        for added_fg in new_fg - old_fg:
            changes.append(
                SchemaChange(
                    schema_id=schema_id,
                    schema_title=title,
                    change_type=ChangeType.FIELD_GROUP_ADDED,
                    severity=Severity.INFO,
                    field_path="meta:extends",
                    description=f"Field group added: {added_fg}",
                    new_value=added_fg,
                )
            )

        # --- Deep property diff ---
        old_props = old.get("properties", {})
        new_props = new.get("properties", {})
        property_changes = self._diff_properties(schema_id, title, old_props, new_props, "")
        changes.extend(property_changes)

        # --- Identity descriptor changes ---
        old_descs = {d.get("sourceProperty", ""): d for d in old.get("meta:descriptors", [])
                     if d.get("@type") == "xdm:descriptorIdentity"}
        new_descs = {d.get("sourceProperty", ""): d for d in new.get("meta:descriptors", [])
                     if d.get("@type") == "xdm:descriptorIdentity"}

        for removed_prop in set(old_descs.keys()) - set(new_descs.keys()):
            changes.append(
                SchemaChange(
                    schema_id=schema_id,
                    schema_title=title,
                    change_type=ChangeType.IDENTITY_DESCRIPTOR_REMOVED,
                    severity=Severity.CRITICAL,
                    field_path=removed_prop,
                    description=f"Identity descriptor removed from field: {removed_prop}",
                )
            )
        for added_prop in set(new_descs.keys()) - set(old_descs.keys()):
            changes.append(
                SchemaChange(
                    schema_id=schema_id,
                    schema_title=title,
                    change_type=ChangeType.IDENTITY_DESCRIPTOR_ADDED,
                    severity=Severity.WARNING,
                    field_path=added_prop,
                    description=f"Identity descriptor added to field: {added_prop}",
                )
            )

        # --- Nesting depth check (only report NEW violations to avoid noise on every scan) ---
        old_depth_violations = set(self._check_nesting_depth(old_props, "", max_depth=4))
        new_depth_violations = set(self._check_nesting_depth(new_props, "", max_depth=4))
        for path in new_depth_violations - old_depth_violations:
            changes.append(
                SchemaChange(
                    schema_id=schema_id,
                    schema_title=title,
                    change_type=ChangeType.NESTING_DEPTH_EXCEEDED,
                    severity=Severity.WARNING,
                    field_path=path,
                    description=f"Field nesting exceeds 4 levels at: {path}",
                )
            )

        return changes

    def _diff_properties(
        self,
        schema_id: str,
        title: str,
        old_props: dict[str, Any],
        new_props: dict[str, Any],
        parent_path: str,
    ) -> list[SchemaChange]:
        """Recursively diff schema properties to detect field-level changes."""
        changes: list[SchemaChange] = []

        all_fields = set(old_props.keys()) | set(new_props.keys())

        for field_name in all_fields:
            field_path = f"{parent_path}/{field_name}" if parent_path else field_name

            if field_name not in new_props:
                # Field removed
                changes.append(
                    SchemaChange(
                        schema_id=schema_id,
                        schema_title=title,
                        change_type=ChangeType.FIELD_REMOVED,
                        severity=Severity.CRITICAL,
                        field_path=field_path,
                        description=f"Field removed: {field_path}",
                    )
                )
                continue

            if field_name not in old_props:
                # Field added
                changes.append(
                    SchemaChange(
                        schema_id=schema_id,
                        schema_title=title,
                        change_type=ChangeType.FIELD_ADDED,
                        severity=Severity.INFO,
                        field_path=field_path,
                        description=f"New field added: {field_path}",
                    )
                )
                continue

            old_field = old_props[field_name]
            new_field = new_props[field_name]

            # Type change
            old_type = old_field.get("type") or old_field.get("meta:xdmType")
            new_type = new_field.get("type") or new_field.get("meta:xdmType")
            if old_type and new_type and old_type != new_type:
                changes.append(
                    SchemaChange(
                        schema_id=schema_id,
                        schema_title=title,
                        change_type=ChangeType.FIELD_TYPE_CHANGED,
                        severity=Severity.CRITICAL,
                        field_path=field_path,
                        description=f"Type changed: {old_type} → {new_type}",
                        old_value=old_type,
                        new_value=new_type,
                    )
                )

            # Recurse into nested objects
            if old_field.get("type") == "object" and new_field.get("type") == "object":
                nested_changes = self._diff_properties(
                    schema_id, title,
                    old_field.get("properties", {}),
                    new_field.get("properties", {}),
                    field_path,
                )
                changes.extend(nested_changes)

        return changes

    def _check_nesting_depth(
        self,
        properties: dict[str, Any],
        parent_path: str,
        max_depth: int,
        current_depth: int = 0,
    ) -> list[str]:
        """Check for fields that exceed the max nesting depth."""
        violations: list[str] = []

        # >= fires when we're examining properties AT max_depth, meaning any
        # child object would be one level too deep.
        if current_depth >= max_depth:
            violations.append(parent_path)
            return violations

        for field_name, field_def in properties.items():
            field_path = f"{parent_path}/{field_name}" if parent_path else field_name
            if isinstance(field_def, dict) and field_def.get("type") == "object":
                nested = field_def.get("properties", {})
                violations.extend(
                    self._check_nesting_depth(nested, field_path, max_depth, current_depth + 1)
                )

        return violations

    # ── Main scan entry point ──────────────────────────────────────────

    async def run_scan(self, sandbox: str | None = None) -> DriftReport:
        """
        Execute a full schema drift scan.

        1. Snapshot current state
        2. Diff against baseline
        3. Classify changes
        4. Store new baseline
        5. Return report
        """
        target_sandbox = sandbox or settings.aep.sandbox_name
        self._scan_counter += 1
        scan_id = f"scan-{self._scan_counter}-{datetime.now(timezone.utc).strftime('%Y%m%d%H%M%S')}"

        logger.info("drift_detector.scan_starting", sandbox=target_sandbox, scan_id=scan_id)

        # Load rules if not loaded
        if not self._rules:
            self.load_rules()

        # Take current snapshot
        current_snapshot = await self.take_snapshot(target_sandbox)

        # Get or initialize baseline
        baseline = self._baselines.get(target_sandbox, {})

        # Diff
        if baseline:
            changes = self.diff_snapshots(baseline, current_snapshot)
        else:
            changes = []
            logger.info("drift_detector.first_scan", sandbox=target_sandbox,
                        message="No baseline — storing initial snapshot")

        # Update baseline
        self._baselines[target_sandbox] = current_snapshot

        report = DriftReport(
            sandbox=target_sandbox,
            scan_id=scan_id,
            scanned_at=datetime.now(timezone.utc),
            schemas_scanned=len(current_snapshot),
            changes=changes,
        )

        logger.info(
            "drift_detector.scan_complete",
            scan_id=scan_id,
            schemas_scanned=report.schemas_scanned,
            critical=report.critical_count,
            warning=report.warning_count,
            info=report.info_count,
        )

        return report


# Module-level singleton
drift_detector = SchemaDriftDetector()
