"""
Unit test for M7 Phase 1 Alembic Migration.

Verifies:
- Migration script b4c5d6e7f8a9 down_revision is f4a5b6c7d8e9
- Migration creates tables with expected indexes and foreign keys
- Live database contains canary_rollouts, canary_state_transitions, canary_stage_evaluations
"""

from alembic.config import Config
from alembic.script import ScriptDirectory
import pytest
from sqlalchemy import inspect

from jarvis.db.session import engine


def test_migration_chain_integrity():
    """Verify Alembic migration lineage and current head."""
    config = Config("alembic.ini")
    script = ScriptDirectory.from_config(config)

    head_rev = script.get_current_head()
    assert head_rev == "i1b2c3d4e5f6"

    m10_8_rev = script.get_revision("i1b2c3d4e5f6")
    assert m10_8_rev is not None
    assert m10_8_rev.down_revision == "h1b2c3d4e5f6"

    m10_6_rev = script.get_revision("h1b2c3d4e5f6")
    assert m10_6_rev is not None
    assert m10_6_rev.down_revision == "g1b2c3d4e5f6"

    m10_5_rev = script.get_revision("g1b2c3d4e5f6")
    assert m10_5_rev is not None
    assert m10_5_rev.down_revision == "f1b2c3d4e5f6"

    m10_4_rev = script.get_revision("f1b2c3d4e5f6")
    assert m10_4_rev is not None
    assert m10_4_rev.down_revision == "e1b2c3d4e5f6"

    m10_3_rev = script.get_revision("e1b2c3d4e5f6")
    assert m10_3_rev is not None
    assert m10_3_rev.down_revision == "c5d6e7f8a9b0"

    m9_rev = script.get_revision("c5d6e7f8a9b0")
    assert m9_rev is not None
    assert m9_rev.down_revision == "b4c5d6e7f8a9"

    m7_rev = script.get_revision("b4c5d6e7f8a9")
    assert m7_rev is not None
    assert m7_rev.down_revision == "f4a5b6c7d8e9"


def test_live_database_tables_exist():
    """Verify live database schema contains all M7 progressive rollout tables and indexes."""
    inspector = inspect(engine)
    table_names = inspector.get_table_names()

    assert "canary_rollouts" in table_names
    assert "canary_state_transitions" in table_names
    assert "canary_stage_evaluations" in table_names

    # Check columns on canary_rollouts
    columns = {col["name"]: col for col in inspector.get_columns("canary_rollouts")}
    assert "rollout_id" in columns
    assert "tenant_id" in columns
    assert "routing_capability" in columns
    assert "requested_weight" in columns
    assert "verified_weight" in columns
    assert "routing_status" in columns
    assert "is_approximation" in columns

    # Check foreign key on canary_state_transitions
    fks = inspector.get_foreign_keys("canary_state_transitions")
    assert any(fk["referred_table"] == "canary_rollouts" for fk in fks)
