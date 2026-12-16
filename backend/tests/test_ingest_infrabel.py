import zipfile
from datetime import UTC, datetime
from pathlib import Path

import psycopg
import pytest

from alembic import command
from app.ingest.infrabel import (
    InfrabelFormatError,
    import_file,
    import_stream,
    iter_file_chunks,
)
from tests.conftest import alembic_config

SAMPLE = Path(__file__).parent / "fixtures" / "infrabel_sample.csv"
TABLES = ("stations", "stop_events", "daily_stats")


def counts(conn: psycopg.Connection) -> dict[str, int]:
    result = {}
    for table in TABLES:
        row = conn.execute(f"SELECT count(*) FROM {table}").fetchone()
        assert row is not None
        result[table] = int(row[0])
    conn.commit()
    return result


def test_two_runs_give_same_row_counts(db_url: str, conn: psycopg.Connection) -> None:
    first = import_file(SAMPLE, database_url=db_url)
    after_first = counts(conn)
    second = import_file(SAMPLE, database_url=db_url)

    assert first.status == "succeeded"
    assert first.rows_inserted == 8
    assert after_first == {"stations": 3, "stop_events": 8, "daily_stats": 6}
    assert second.status == "skipped"
    assert counts(conn) == after_first


def test_forced_rerun_replaces_rows_instead_of_duplicating(
    db_url: str, conn: psycopg.Connection
) -> None:
    import_file(SAMPLE, database_url=db_url)
    after_first = counts(conn)
    second = import_file(SAMPLE, database_url=db_url, force=True)

    assert second.status == "succeeded"
    assert second.rows_deleted == 8
    assert second.rows_inserted == 8
    assert counts(conn) == after_first


def test_overlapping_file_only_replaces_its_days(
    db_url: str, conn: psycopg.Connection, tmp_path: Path
) -> None:
    import_file(SAMPLE, database_url=db_url)
    lines = SAMPLE.read_text().splitlines()
    # Fichier « J-1 » : seulement le 2 novembre, avec un retard corrigé.
    day2 = [lines[0]] + [
        line.replace(";60;;", ";120;;") for line in lines if "2026-11-02;1501" in line
    ]
    daily = tmp_path / "j-1.csv"
    daily.write_text("\n".join(day2) + "\n")

    result = import_file(daily, database_url=db_url)

    assert (result.rows_deleted, result.rows_inserted) == (3, 3)
    assert counts(conn)["stop_events"] == 8
    row = conn.execute(
        "SELECT delay_arr_s FROM stop_events"
        " WHERE service_date = '2026-11-02' AND train_no = 1501 AND station_id = 102"
    ).fetchone()
    assert row == (120,)


def test_after_midnight_uses_its_own_date(db_url: str, conn: psycopg.Connection) -> None:
    import_file(SAMPLE, database_url=db_url)
    row = conn.execute(
        "SELECT service_date::text, planned_arr, real_arr FROM stop_events"
        " WHERE train_no = 2399 AND station_id = 102"
    ).fetchone()

    assert row is not None
    service_date, planned_arr, real_arr = row
    assert service_date == "2026-11-01"
    # 00:01 et 00:09:30 heure de Bruxelles (UTC+1 en novembre) le 2 novembre.
    assert planned_arr == datetime(2026, 11, 1, 23, 1, tzinfo=UTC)
    assert real_arr == datetime(2026, 11, 1, 23, 9, 30, tzinfo=UTC)


def test_daily_stats_count_late_arrivals(db_url: str, conn: psycopg.Connection) -> None:
    import_file(SAMPLE, database_url=db_url)
    row = conn.execute(
        "SELECT n_events, n_arrivals, n_late_arrivals, total_delay_arr_s, max_delay_arr_s"
        " FROM daily_stats WHERE service_date = '2026-11-01' AND station_id = 102"
    ).fetchone()
    # 600 s et 510 s : deux arrivées à plus de 6 minutes.
    assert row == (2, 2, 2, 1110, 600)


def test_streamed_small_chunks_and_zip_give_same_result(
    db_url: str, conn: psycopg.Connection, tmp_path: Path
) -> None:
    import_stream(conn, iter_file_chunks(SAMPLE, chunk_size=7), "flux")
    streamed = counts(conn)

    archive = tmp_path / "sample.zip"
    with zipfile.ZipFile(archive, "w") as zf:
        zf.write(SAMPLE, "sample.csv")
    result = import_file(archive, database_url=db_url)

    assert result.status == "skipped"  # même contenu, même sha256
    assert counts(conn) == streamed == {"stations": 3, "stop_events": 8, "daily_stats": 6}


def test_failed_import_changes_nothing_and_is_logged(
    db_url: str, conn: psycopg.Connection, tmp_path: Path
) -> None:
    import_file(SAMPLE, database_url=db_url)
    before = counts(conn)
    broken = tmp_path / "broken.csv"
    lines = SAMPLE.read_text().splitlines()
    broken.write_text(lines[0] + "\n" + lines[1].replace("2026-11-01", "pas-une-date", 1) + "\n")

    with pytest.raises(InfrabelFormatError):
        import_file(broken, database_url=db_url)

    assert counts(conn) == before
    row = conn.execute("SELECT status, error FROM import_runs ORDER BY id DESC LIMIT 1").fetchone()
    assert row is not None
    assert row[0] == "failed"
    assert "sans date" in row[1]


def test_missing_required_column_is_rejected(db_url: str, tmp_path: Path) -> None:
    bad = tmp_path / "bad.csv"
    bad.write_text("DATDEP;TRAIN_NO\n2026-11-01;1\n")
    with pytest.raises(InfrabelFormatError, match="PTCAR_NO"):
        import_file(bad, database_url=db_url)


def test_migrations_downgrade_to_base(db_url: str) -> None:
    command.downgrade(alembic_config(db_url), "base")
    command.upgrade(alembic_config(db_url), "head")
