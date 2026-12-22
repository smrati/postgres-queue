"""Initial queue and message schema.

Revision ID: 0001_initial
Revises:
Create Date: 2026-12-22
"""

from __future__ import annotations

from alembic import op

revision = "0001_initial"
down_revision = None
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute(
        """
        CREATE TABLE queues (
            id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
            name TEXT NOT NULL,
            state TEXT NOT NULL DEFAULT 'active'
                CHECK (state IN ('active', 'deleted')),
            generation BIGINT NOT NULL DEFAULT 0 CHECK (generation >= 0),
            visibility_timeout INTEGER NOT NULL DEFAULT 30,
            delay_seconds INTEGER NOT NULL DEFAULT 0,
            message_retention_period INTEGER NOT NULL DEFAULT 345600,
            receive_wait_time_seconds INTEGER NOT NULL DEFAULT 0,
            maximum_message_size INTEGER NOT NULL DEFAULT 1048576,
            redrive_target_queue_id BIGINT,
            redrive_target_arn TEXT,
            max_receive_count INTEGER,
            created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
            modified_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
            deleted_at TIMESTAMPTZ,
            CHECK (
                (redrive_target_queue_id IS NULL AND redrive_target_arn IS NULL
                    AND max_receive_count IS NULL)
                OR
                (redrive_target_queue_id IS NOT NULL AND redrive_target_arn IS NOT NULL
                    AND max_receive_count IS NOT NULL)
            ),
            CHECK (redrive_target_queue_id IS NULL OR redrive_target_queue_id <> id)
        )
        """
    )
    op.execute(
        """
        CREATE UNIQUE INDEX queues_active_name_idx
            ON queues (name)
            WHERE state = 'active'
        """
    )
    op.execute(
        """
        CREATE TABLE messages (
            id UUID PRIMARY KEY,
            queue_id BIGINT NOT NULL REFERENCES queues(id) ON DELETE CASCADE,
            generation BIGINT NOT NULL,
            body TEXT NOT NULL,
            attributes JSONB NOT NULL DEFAULT '{}'::jsonb,
            sent_at TIMESTAMPTZ NOT NULL,
            visible_at TIMESTAMPTZ NOT NULL,
            expires_at TIMESTAMPTZ NOT NULL,
            receive_count INTEGER NOT NULL DEFAULT 0 CHECK (receive_count >= 0),
            first_received_at TIMESTAMPTZ,
            sender_id TEXT NOT NULL,
            receipt_hash BYTEA,
            receipt_issued_at TIMESTAMPTZ,
            CHECK (expires_at > sent_at),
            CHECK ((receipt_hash IS NULL) = (receipt_issued_at IS NULL))
        )
        """
    )
    op.execute(
        """
        CREATE INDEX messages_claim_idx
            ON messages (queue_id, generation, visible_at)
        """
    )
    op.execute(
        """
        CREATE INDEX messages_expiry_idx
            ON messages (expires_at)
        """
    )
    op.execute(
        """
        CREATE UNIQUE INDEX messages_receipt_idx
            ON messages (receipt_hash)
            WHERE receipt_hash IS NOT NULL
        """
    )


def downgrade() -> None:
    op.execute("DROP TABLE messages")
    op.execute("DROP TABLE queues")
