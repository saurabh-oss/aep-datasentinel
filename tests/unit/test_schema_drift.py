"""
Tests for the schema drift detector.

These tests validate the core diffing and classification logic
without requiring a live AEP connection.
"""

from __future__ import annotations

import pytest

from datasentinel.core.schema_drift import (
    ChangeType,
    DriftReport,
    SchemaDriftDetector,
    Severity,
)


@pytest.fixture
def detector() -> SchemaDriftDetector:
    """Create a detector with default rules loaded."""
    d = SchemaDriftDetector(registry=None)  # No live registry needed for diff tests
    d._load_default_rules()
    return d


@pytest.fixture
def baseline_schema() -> dict:
    """A minimal AEP schema structure for testing."""
    return {
        "$id": "https://ns.adobe.com/tenant/schemas/test123",
        "title": "Test Schema",
        "description": "A test schema",
        "version": 1,
        "meta:class": "https://ns.adobe.com/xdm/context/profile",
        "meta:extends": [
            "https://ns.adobe.com/xdm/context/profile-person-details",
            "https://ns.adobe.com/tenant/fieldgroups/custom-loyalty",
        ],
        "meta:immutableTags": ["union"],
        "meta:descriptors": [
            {
                "@type": "xdm:descriptorIdentity",
                "sourceProperty": "/personalEmail/address",
                "namespace": "Email",
                "primary": True,
            }
        ],
        "properties": {
            "personalEmail": {
                "type": "object",
                "properties": {
                    "address": {"type": "string"},
                    "primary": {"type": "boolean"},
                },
            },
            "loyaltyTier": {
                "type": "string",
            },
            "memberSince": {
                "type": "string",
                "format": "date-time",
            },
        },
    }


class TestSchemaDiffing:
    """Test the core schema diff logic."""

    def test_no_changes(self, detector: SchemaDriftDetector, baseline_schema: dict) -> None:
        baseline = {"schema1": baseline_schema}
        current = {"schema1": baseline_schema.copy()}

        changes = detector.diff_snapshots(baseline, current)
        assert len(changes) == 0

    def test_new_schema_added(self, detector: SchemaDriftDetector, baseline_schema: dict) -> None:
        baseline = {}
        current = {"schema1": baseline_schema}

        changes = detector.diff_snapshots(baseline, current)
        assert len(changes) == 1
        assert changes[0].severity == Severity.INFO
        assert "New schema created" in changes[0].description

    def test_schema_deleted(self, detector: SchemaDriftDetector, baseline_schema: dict) -> None:
        baseline = {"schema1": baseline_schema}
        current = {}

        changes = detector.diff_snapshots(baseline, current)
        assert len(changes) == 1
        assert changes[0].severity == Severity.CRITICAL
        assert "Schema deleted" in changes[0].description

    def test_field_removed(self, detector: SchemaDriftDetector, baseline_schema: dict) -> None:
        import copy
        current = copy.deepcopy(baseline_schema)
        del current["properties"]["loyaltyTier"]

        changes = detector.diff_snapshots(
            {"s1": baseline_schema},
            {"s1": current},
        )

        field_removed = [c for c in changes if c.change_type == ChangeType.FIELD_REMOVED]
        assert len(field_removed) == 1
        assert field_removed[0].severity == Severity.CRITICAL
        assert "loyaltyTier" in field_removed[0].field_path

    def test_field_added(self, detector: SchemaDriftDetector, baseline_schema: dict) -> None:
        import copy
        current = copy.deepcopy(baseline_schema)
        current["properties"]["newField"] = {"type": "string"}

        changes = detector.diff_snapshots(
            {"s1": baseline_schema},
            {"s1": current},
        )

        field_added = [c for c in changes if c.change_type == ChangeType.FIELD_ADDED]
        assert len(field_added) == 1
        assert field_added[0].severity == Severity.INFO

    def test_field_type_changed(self, detector: SchemaDriftDetector, baseline_schema: dict) -> None:
        import copy
        current = copy.deepcopy(baseline_schema)
        current["properties"]["loyaltyTier"]["type"] = "integer"

        changes = detector.diff_snapshots(
            {"s1": baseline_schema},
            {"s1": current},
        )

        type_changed = [c for c in changes if c.change_type == ChangeType.FIELD_TYPE_CHANGED]
        assert len(type_changed) == 1
        assert type_changed[0].severity == Severity.CRITICAL
        assert "string" in str(type_changed[0].old_value)
        assert "integer" in str(type_changed[0].new_value)

    def test_identity_descriptor_removed(
        self, detector: SchemaDriftDetector, baseline_schema: dict
    ) -> None:
        import copy
        current = copy.deepcopy(baseline_schema)
        current["meta:descriptors"] = []

        changes = detector.diff_snapshots(
            {"s1": baseline_schema},
            {"s1": current},
        )

        id_removed = [c for c in changes if c.change_type == ChangeType.IDENTITY_DESCRIPTOR_REMOVED]
        assert len(id_removed) == 1
        assert id_removed[0].severity == Severity.CRITICAL

    def test_identity_descriptor_added(
        self, detector: SchemaDriftDetector, baseline_schema: dict
    ) -> None:
        import copy
        current = copy.deepcopy(baseline_schema)
        current["meta:descriptors"].append({
            "@type": "xdm:descriptorIdentity",
            "sourceProperty": "/loyaltyTier",
            "namespace": "LoyaltyId",
            "primary": False,
        })

        changes = detector.diff_snapshots(
            {"s1": baseline_schema},
            {"s1": current},
        )

        id_added = [c for c in changes if c.change_type == ChangeType.IDENTITY_DESCRIPTOR_ADDED]
        assert len(id_added) == 1
        assert id_added[0].severity == Severity.WARNING

    def test_field_group_removed(
        self, detector: SchemaDriftDetector, baseline_schema: dict
    ) -> None:
        import copy
        current = copy.deepcopy(baseline_schema)
        current["meta:extends"] = [
            "https://ns.adobe.com/xdm/context/profile-person-details"
        ]

        changes = detector.diff_snapshots(
            {"s1": baseline_schema},
            {"s1": current},
        )

        fg_removed = [c for c in changes if c.change_type == ChangeType.FIELD_GROUP_REMOVED]
        assert len(fg_removed) == 1
        assert fg_removed[0].severity == Severity.WARNING

    def test_profile_toggle_changed(
        self, detector: SchemaDriftDetector, baseline_schema: dict
    ) -> None:
        import copy
        current = copy.deepcopy(baseline_schema)
        current["meta:immutableTags"] = []

        changes = detector.diff_snapshots(
            {"s1": baseline_schema},
            {"s1": current},
        )

        toggle_changed = [c for c in changes if c.change_type == ChangeType.PROFILE_TOGGLE_CHANGED]
        assert len(toggle_changed) == 1
        assert toggle_changed[0].severity == Severity.CRITICAL

    def test_nesting_depth_exceeded(
        self, detector: SchemaDriftDetector, baseline_schema: dict
    ) -> None:
        import copy
        current = copy.deepcopy(baseline_schema)
        # Create deeply nested structure (5 levels)
        current["properties"]["level1"] = {
            "type": "object",
            "properties": {
                "level2": {
                    "type": "object",
                    "properties": {
                        "level3": {
                            "type": "object",
                            "properties": {
                                "level4": {
                                    "type": "object",
                                    "properties": {
                                        "level5": {"type": "string"},
                                    },
                                },
                            },
                        },
                    },
                },
            },
        }

        changes = detector.diff_snapshots(
            {"s1": baseline_schema},
            {"s1": current},
        )

        nesting = [c for c in changes if c.change_type == ChangeType.NESTING_DEPTH_EXCEEDED]
        assert len(nesting) >= 1


class TestDriftReport:
    """Test drift report generation."""

    def test_report_counts(self) -> None:
        from datasentinel.core.schema_drift import SchemaChange
        from datetime import datetime, timezone

        changes = [
            SchemaChange("s1", "Test", ChangeType.FIELD_REMOVED, Severity.CRITICAL, "/a", "removed"),
            SchemaChange("s1", "Test", ChangeType.FIELD_REMOVED, Severity.CRITICAL, "/b", "removed"),
            SchemaChange("s1", "Test", ChangeType.FIELD_GROUP_REMOVED, Severity.WARNING, "/c", "removed"),
            SchemaChange("s1", "Test", ChangeType.FIELD_ADDED, Severity.INFO, "/d", "added"),
        ]

        report = DriftReport(
            sandbox="test",
            scan_id="scan-1",
            scanned_at=datetime.now(timezone.utc),
            schemas_scanned=5,
            changes=changes,
        )

        assert report.critical_count == 2
        assert report.warning_count == 1
        assert report.info_count == 1

    def test_report_serialization(self) -> None:
        from datetime import datetime, timezone

        report = DriftReport(
            sandbox="prod",
            scan_id="scan-1",
            scanned_at=datetime.now(timezone.utc),
            schemas_scanned=10,
            changes=[],
        )

        data = report.to_dict()
        assert data["sandbox"] == "prod"
        assert data["schemas_scanned"] == 10
        assert data["summary"]["total_changes"] == 0


class TestHealthScorer:
    """Test health score computation."""

    def test_perfect_score(self) -> None:
        from datasentinel.core.health_scorer import health_scorer

        score = health_scorer.compute(sandbox="test")
        assert score.overall_score == 100.0
        assert score.grade == "A"

    def test_degraded_score(self) -> None:
        from datetime import datetime, timezone
        from datasentinel.core.health_scorer import health_scorer
        from datasentinel.core.schema_drift import SchemaChange

        changes = [
            SchemaChange("s1", "Test", ChangeType.FIELD_REMOVED, Severity.CRITICAL, "/a", "x"),
            SchemaChange("s1", "Test", ChangeType.FIELD_REMOVED, Severity.CRITICAL, "/b", "x"),
        ]
        report = DriftReport(
            sandbox="test",
            scan_id="scan-1",
            scanned_at=datetime.now(timezone.utc),
            schemas_scanned=5,
            changes=changes,
        )

        score = health_scorer.compute(sandbox="test", drift_report=report)
        assert score.schema_score < 100
        assert score.overall_score < 100
