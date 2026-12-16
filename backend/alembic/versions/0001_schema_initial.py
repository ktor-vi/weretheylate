"""Schéma initial : stations, import_runs, stop_events, daily_stats.

Revision ID: 0001
Revises:
Create Date: 2026-12-16
"""

from collections.abc import Sequence

import sqlalchemy as sa

from alembic import op

revision: str = "0001"
down_revision: str | None = None
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    # Points d'arrêt Infrabel (PTCAR). L'identifiant est le numéro PTCAR d'Infrabel,
    # stable d'un fichier à l'autre, ce qui rend l'upsert trivial.
    op.create_table(
        "stations",
        sa.Column("id", sa.Integer, primary_key=True, autoincrement=False),
        sa.Column("name_nl", sa.Text, nullable=False),
        sa.Column("name_fr", sa.Text),
        sa.Column(
            "updated_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.func.now()
        ),
    )

    # Une ligne par exécution d'import, réussie ou non : trace et garde-fou contre
    # les doubles imports (même fichier = même sha256).
    op.create_table(
        "import_runs",
        sa.Column("id", sa.BigInteger, sa.Identity(), primary_key=True),
        sa.Column("source", sa.Text, nullable=False),
        sa.Column("source_name", sa.Text, nullable=False),
        sa.Column("sha256", sa.CHAR(64), nullable=False),
        sa.Column("status", sa.Text, nullable=False),
        sa.Column(
            "started_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.func.now()
        ),
        sa.Column("finished_at", sa.DateTime(timezone=True)),
        sa.Column("rows_read", sa.BigInteger),
        sa.Column("rows_deleted", sa.BigInteger),
        sa.Column("rows_inserted", sa.BigInteger),
        sa.Column("date_min", sa.Date),
        sa.Column("date_max", sa.Date),
        sa.Column("error", sa.Text),
        sa.CheckConstraint(
            "status IN ('running', 'succeeded', 'failed', 'skipped')", name="ck_import_runs_status"
        ),
    )
    op.create_index("ix_import_runs_sha256", "import_runs", ["sha256"])

    # Un passage d'un train à un point d'arrêt un jour donné.
    op.create_table(
        "stop_events",
        sa.Column("id", sa.BigInteger, sa.Identity(), primary_key=True),
        sa.Column("service_date", sa.Date, nullable=False),
        sa.Column("train_no", sa.Integer, nullable=False),
        sa.Column("relation", sa.Text),
        sa.Column("operator", sa.Text),
        sa.Column("direction", sa.Text),
        sa.Column("station_id", sa.Integer, sa.ForeignKey("stations.id"), nullable=False),
        # Codes d'arrêt Infrabel (OP1_COD à l'arrivée, THOP1_COD au départ) :
        # D et P = passage sans arrêt, vide = origine ou terminus.
        sa.Column("arr_code", sa.Text),
        sa.Column("dep_code", sa.Text),
        sa.Column("is_stop", sa.Boolean, nullable=False),
        sa.Column("line_no_arr", sa.Text),
        sa.Column("line_no_dep", sa.Text),
        sa.Column("planned_arr", sa.DateTime(timezone=True)),
        sa.Column("real_arr", sa.DateTime(timezone=True)),
        sa.Column("planned_dep", sa.DateTime(timezone=True)),
        sa.Column("real_dep", sa.DateTime(timezone=True)),
        sa.Column("delay_arr_s", sa.Integer),
        sa.Column("delay_dep_s", sa.Integer),
        sa.Column("import_run_id", sa.BigInteger, sa.ForeignKey("import_runs.id"), nullable=False),
    )
    op.create_index("ix_stop_events_service_date", "stop_events", ["service_date"])
    # (date, train, point d'arrêt) n'est pas unique : un train peut repasser au même
    # point (boucles). L'heure prévue lève l'ambiguïté (0 doublon sur octobre 2026).
    op.create_index(
        "ux_stop_events_passage",
        "stop_events",
        [
            "service_date",
            "train_no",
            "station_id",
            sa.text("COALESCE(planned_arr, planned_dep)"),
        ],
        unique=True,
    )
    op.create_index("ix_stop_events_station_date", "stop_events", ["station_id", "service_date"])
    op.create_index("ix_stop_events_train_date", "stop_events", ["train_no", "service_date"])

    # Agrégats journaliers par gare, recalculés pour les jours touchés par un import.
    # Seuls les vrais arrêts comptent (pas les passages D/P). Seuil de ponctualité
    # Infrabel : un train est à l'heure sous 6 minutes (360 s). Les retards aberrants
    # (hors de -1 h à +12 h) sont gardés dans stop_events mais exclus des agrégats.
    op.create_table(
        "daily_stats",
        sa.Column("service_date", sa.Date, primary_key=True),
        sa.Column("station_id", sa.Integer, sa.ForeignKey("stations.id"), primary_key=True),
        sa.Column("n_events", sa.Integer, nullable=False),
        sa.Column("n_arrivals", sa.Integer, nullable=False),
        sa.Column("n_late_arrivals", sa.Integer, nullable=False),
        sa.Column("total_delay_arr_s", sa.BigInteger, nullable=False),
        sa.Column("max_delay_arr_s", sa.Integer),
    )
    op.create_index("ix_daily_stats_station", "daily_stats", ["station_id", "service_date"])


def downgrade() -> None:
    op.drop_table("daily_stats")
    op.drop_table("stop_events")
    op.drop_table("import_runs")
    op.drop_table("stations")
