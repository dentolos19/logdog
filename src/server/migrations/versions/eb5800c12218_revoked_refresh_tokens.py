"""Persist refresh-token revocations.

Revision ID: eb5800c12218
Revises: c9c2c1df0144
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "eb5800c12218"
down_revision: str | Sequence[str] | None = "c9c2c1df0144"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade(engine_name: str) -> None:
    globals()[f"upgrade_{engine_name}"]()


def downgrade(engine_name: str) -> None:
    globals()[f"downgrade_{engine_name}"]()


def upgrade_main() -> None:
    op.create_table(
        "revoked_refresh_tokens",
        sa.Column("token_hash", sa.String(length=64), nullable=False),
        sa.Column("expires_at", sa.DateTime(timezone=True), nullable=True),
        sa.PrimaryKeyConstraint("token_hash"),
    )
    op.create_index(
        op.f("ix_revoked_refresh_tokens_expires_at"),
        "revoked_refresh_tokens",
        ["expires_at"],
    )


def downgrade_main() -> None:
    op.drop_index(
        op.f("ix_revoked_refresh_tokens_expires_at"),
        table_name="revoked_refresh_tokens",
    )
    op.drop_table("revoked_refresh_tokens")


def upgrade_swarm() -> None:
    pass


def downgrade_swarm() -> None:
    pass
