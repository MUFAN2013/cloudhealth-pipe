"""Add site_id tenant scoping, async ingestion_jobs, and dead_letter_messages table.

Revision ID: 0002_tenant_scoping_and_dlq
Revises: 0001_initial_clinical_schema
Create Date: 2026-12-30
"""

from collections.abc import Sequence

import sqlalchemy as sa
from sqlalchemy.dialects import postgresql

from alembic import op

revision: str = "0002_tenant_scoping_and_dlq"
down_revision: str | None = "0001_initial_clinical_schema"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    """Add site_id tenant columns and create ingestion_jobs and dead_letter_messages tables."""
    op.add_column(
        "patients",
        sa.Column(
            "site_id",
            sa.String(length=128),
            nullable=False,
            server_default="default-site",
        ),
    )
    op.create_index("ix_patients_site_id", "patients", ["site_id"])
    op.create_index(
        "ix_patients_site_state_last",
        "patients",
        ["site_id", "state", "last_name"],
    )

    op.add_column(
        "ingestion_runs",
        sa.Column(
            "site_id",
            sa.String(length=128),
            nullable=False,
            server_default="default-site",
        ),
    )
    op.create_index("ix_ingestion_runs_site_id", "ingestion_runs", ["site_id"])

    op.create_table(
        "ingestion_jobs",
        sa.Column("job_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column(
            "site_id",
            sa.String(length=128),
            nullable=False,
            server_default="default-site",
        ),
        sa.Column(
            "source_partner_id",
            sa.String(length=128),
            nullable=False,
            server_default="synthea",
        ),
        sa.Column("payload_sha256", sa.String(length=64), nullable=False),
        sa.Column("status", sa.String(length=32), nullable=False, server_default="queued"),
        sa.Column("attempt_count", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("run_id", sa.String(length=64), nullable=True),
        sa.Column("dlq_id", sa.String(length=64), nullable=True),
        sa.Column("last_error", sa.Text(), nullable=True),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.func.now(),
        ),
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.func.now(),
        ),
        sa.PrimaryKeyConstraint("job_id"),
    )
    op.create_index("ix_ingestion_jobs_site_id", "ingestion_jobs", ["site_id"])
    op.create_index("ix_ingestion_jobs_payload_sha256", "ingestion_jobs", ["payload_sha256"])
    op.create_index("ix_ingestion_jobs_status", "ingestion_jobs", ["status"])

    op.create_table(
        "dead_letter_messages",
        sa.Column("dlq_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("job_id", sa.String(length=64), nullable=False),
        sa.Column(
            "site_id",
            sa.String(length=128),
            nullable=False,
            server_default="default-site",
        ),
        sa.Column(
            "source_partner_id",
            sa.String(length=128),
            nullable=False,
            server_default="synthea",
        ),
        sa.Column("payload_sha256", sa.String(length=64), nullable=False),
        sa.Column(
            "raw_payload",
            postgresql.JSONB(astext_type=sa.Text()),
            nullable=False,
        ),
        sa.Column("error_message", sa.Text(), nullable=False),
        sa.Column("attempt_count", sa.Integer(), nullable=False, server_default="1"),
        sa.Column("status", sa.String(length=32), nullable=False, server_default="pending"),
        sa.Column("replayed_run_id", sa.String(length=64), nullable=True),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.func.now(),
        ),
        sa.Column("replayed_at", sa.DateTime(timezone=True), nullable=True),
        sa.PrimaryKeyConstraint("dlq_id"),
    )
    op.create_index("ix_dead_letter_messages_job_id", "dead_letter_messages", ["job_id"])
    op.create_index("ix_dead_letter_messages_site_id", "dead_letter_messages", ["site_id"])
    op.create_index(
        "ix_dead_letter_messages_payload_sha256",
        "dead_letter_messages",
        ["payload_sha256"],
    )
    op.create_index("ix_dead_letter_messages_status", "dead_letter_messages", ["status"])
    op.create_index("ix_dead_letter_messages_created_at", "dead_letter_messages", ["created_at"])


def downgrade() -> None:
    """Revert DLQ, async job tables, and site_id tenant columns cleanly."""
    op.drop_table("dead_letter_messages")
    op.drop_table("ingestion_jobs")
    op.drop_index("ix_ingestion_runs_site_id", table_name="ingestion_runs")
    op.drop_column("ingestion_runs", "site_id")
    op.drop_index("ix_patients_site_state_last", table_name="patients")
    op.drop_index("ix_patients_site_id", table_name="patients")
    op.drop_column("patients", "site_id")
