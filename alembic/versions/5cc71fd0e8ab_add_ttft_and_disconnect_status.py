"""add ttft and client disconnect status

Revision ID: 5cc71fd0e8ab
Revises: b9c4d2a71f03
Create Date: 2026-12-08 17:21:34.000000

"""
from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa


# revision identifiers, used by Alembic.
revision: str = "5cc71fd0e8ab"
down_revision: Union[str, Sequence[str], None] = "b9c4d2a71f03"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.add_column(
        "request_records",
        sa.Column("ttft_ms", sa.Integer(), nullable=True),
    )
    op.drop_constraint(
        "ck_request_records_status",
        "request_records",
        type_="check",
    )
    op.create_check_constraint(
        "ck_request_records_status",
        "request_records",
        "status IN ('success', 'provider_error', 'rejected', 'client_disconnected')",
    )


def downgrade() -> None:
    op.execute(
        "UPDATE request_records "
        "SET status = 'provider_error' "
        "WHERE status = 'client_disconnected'"
    )
    op.drop_constraint(
        "ck_request_records_status",
        "request_records",
        type_="check",
    )
    op.create_check_constraint(
        "ck_request_records_status",
        "request_records",
        "status IN ('success', 'provider_error', 'rejected')",
    )
    op.drop_column("request_records", "ttft_ms")
