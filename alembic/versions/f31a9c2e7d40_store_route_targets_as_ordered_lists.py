"""store route targets as ordered lists

Revision ID: f31a9c2e7d40
Revises: d14f6a8c21b0
Create Date: 2026-12-11 20:27:00.000000

"""
from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa


revision: str = "f31a9c2e7d40"
down_revision: Union[str, Sequence[str], None] = "a62f10c5b493"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.add_column("routes", sa.Column("targets", sa.JSON(), nullable=True))
    op.execute(
        sa.text(
            """
            UPDATE routes AS route
            SET targets = grouped.targets
            FROM (
                SELECT
                    nickname,
                    json_agg(
                        json_build_object(
                            'provider', provider,
                            'model', model,
                            'enabled', enabled
                        )
                        ORDER BY position
                    ) AS targets
                FROM routes
                GROUP BY nickname
            ) AS grouped
            WHERE route.nickname = grouped.nickname
              AND route.id = (
                  SELECT MIN(first_route.id)
                  FROM routes AS first_route
                  WHERE first_route.nickname = route.nickname
              )
            """
        )
    )
    op.execute(
        sa.text(
            """
            DELETE FROM routes AS route
            USING routes AS first_route
            WHERE route.nickname = first_route.nickname
              AND route.id > first_route.id
            """
        )
    )
    op.drop_constraint(
        "ck_routes_position_nonnegative",
        "routes",
        type_="check",
    )
    op.drop_constraint(
        "uq_routes_nickname_position",
        "routes",
        type_="unique",
    )
    op.drop_column("routes", "position")
    op.drop_column("routes", "provider")
    op.drop_column("routes", "model")
    op.drop_column("routes", "enabled")
    op.alter_column("routes", "targets", nullable=False)
    op.create_unique_constraint("uq_routes_nickname", "routes", ["nickname"])


def downgrade() -> None:
    op.drop_constraint("uq_routes_nickname", "routes", type_="unique")
    op.add_column("routes", sa.Column("position", sa.Integer(), nullable=True))
    op.add_column("routes", sa.Column("provider", sa.Text(), nullable=True))
    op.add_column("routes", sa.Column("model", sa.Text(), nullable=True))
    op.add_column(
        "routes",
        sa.Column("enabled", sa.Boolean(), nullable=True),
    )
    op.execute(
        sa.text(
            """
            UPDATE routes
            SET position = 0,
                provider = targets->0->>'provider',
                model = targets->0->>'model',
                enabled = COALESCE((targets->0->>'enabled')::boolean, true)
            """
        )
    )
    op.execute(
        sa.text(
            """
            INSERT INTO routes (
                nickname,
                position,
                provider,
                model,
                enabled,
                created_at,
                updated_at
            )
            SELECT
                route.nickname,
                (target.ordinality - 1)::integer,
                target.value->>'provider',
                target.value->>'model',
                COALESCE((target.value->>'enabled')::boolean, true),
                route.created_at,
                route.updated_at
            FROM routes AS route
            CROSS JOIN LATERAL
                json_array_elements(route.targets) WITH ORDINALITY
                AS target(value, ordinality)
            WHERE target.ordinality > 1
            """
        )
    )
    op.alter_column("routes", "position", nullable=False)
    op.alter_column("routes", "provider", nullable=False)
    op.alter_column("routes", "model", nullable=False)
    op.alter_column(
        "routes",
        "enabled",
        nullable=False,
        server_default=sa.text("true"),
    )
    op.create_check_constraint(
        "ck_routes_position_nonnegative",
        "routes",
        "position >= 0",
    )
    op.create_unique_constraint(
        "uq_routes_nickname_position",
        "routes",
        ["nickname", "position"],
    )
    op.drop_column("routes", "targets")
