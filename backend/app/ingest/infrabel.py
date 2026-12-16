"""Import des données brutes de ponctualité Infrabel dans PostgreSQL.

Principes :

* Le fichier est envoyé tel quel à PostgreSQL par ``COPY ... FROM STDIN`` dans une
  table temporaire de textes bruts, morceau par morceau : la mémoire reste constante
  quelle que soit la taille du fichier, et la source peut être un fichier, un zip ou
  un flux HTTP (voir :func:`import_stream`).
* Le typage (dates, heures, retards) se fait ensuite en SQL.
* L'import est relançable : dans une seule transaction, on supprime les passages des
  jours présents dans le fichier puis on insère ceux du fichier. Relancer le même
  fichier (ou un fichier qui recouvre les mêmes jours) donne donc le même état final.
  Si la transaction échoue, rien n'est modifié.
* Chaque exécution laisse une ligne dans ``import_runs``. Un fichier déjà importé avec
  succès (même sha256) est sauté, sauf avec ``force=True``.
"""

from __future__ import annotations

import csv
import hashlib
import zipfile
from collections.abc import Iterable, Iterator
from dataclasses import dataclass
from datetime import date
from pathlib import Path

import psycopg
from psycopg import sql

from app.db_url import psycopg_url

SOURCE = "infrabel_raw_punctuality"
CHUNK_SIZE = 1 << 20
# Verrou consultatif : deux imports ne tournent jamais en même temps.
ADVISORY_LOCK_KEY = 0x57524C54  # "WRLT"
LATE_THRESHOLD_S = 360
# Bornes des retards plausibles pour les agrégats (le fichier contient des valeurs
# jusqu'à -46 h ; la nuit du changement d'heure donne ±3600 s).
DELAY_MIN_S = -3600
DELAY_MAX_S = 12 * 3600
# Codes d'arrêt signifiant « passage sans arrêt ».
NON_STOP_CODES = ("D", "P")

# Colonnes du fichier Infrabel. Les obligatoires font échouer l'import si absentes ;
# les autres valent NULL si le fichier ne les a pas.
REQUIRED_COLUMNS = ("DATDEP", "TRAIN_NO", "PTCAR_NO", "PTCAR_LG_NM_NL")
OPTIONAL_COLUMNS = (
    "RELATION",
    "TRAIN_SERV",
    "RELATION_DIRECTION",
    "OP1_COD",
    "THOP1_COD",
    "LINE_NO_ARR",
    "LINE_NO_DEP",
    "PLANNED_DATE_ARR",
    "PLANNED_TIME_ARR",
    "REAL_DATE_ARR",
    "REAL_TIME_ARR",
    "PLANNED_DATE_DEP",
    "PLANNED_TIME_DEP",
    "REAL_DATE_DEP",
    "REAL_TIME_DEP",
    "DELAY_ARR",
    "DELAY_DEP",
)


class InfrabelFormatError(Exception):
    """Fichier inutilisable (colonnes manquantes, en-tête vide…)."""


@dataclass(frozen=True)
class ImportResult:
    run_id: int
    status: str
    sha256: str
    rows_read: int
    rows_deleted: int
    rows_inserted: int
    date_min: date | None
    date_max: date | None


# --------------------------------------------------------------------------- lecture


def iter_file_chunks(path: Path, chunk_size: int = CHUNK_SIZE) -> Iterator[bytes]:
    """Lit un CSV, ou le premier CSV d'un zip, par morceaux d'octets."""
    if path.suffix.lower() == ".zip":
        with zipfile.ZipFile(path) as archive:
            members = [n for n in archive.namelist() if n.lower().endswith(".csv")]
            if not members:
                raise InfrabelFormatError(f"aucun CSV dans {path.name}")
            with archive.open(members[0]) as fh:
                while chunk := fh.read(chunk_size):
                    yield chunk
        return
    with path.open("rb") as fh:
        while chunk := fh.read(chunk_size):
            yield chunk


def _split_header(chunks: Iterator[bytes]) -> tuple[bytes, bytes]:
    """Renvoie (ligne d'en-tête, reste déjà lu) sans consommer tout le flux."""
    buffer = b""
    for chunk in chunks:
        buffer += chunk
        if b"\n" in buffer:
            header, rest = buffer.split(b"\n", 1)
            return header, rest
    return buffer, b""


def _parse_header(raw: bytes, encoding: str) -> tuple[list[str], str]:
    text = raw.decode(encoding).lstrip("﻿").rstrip("\r")
    if not text.strip():
        raise InfrabelFormatError("en-tête vide")
    delimiter = max((";", ",", "\t"), key=text.count)
    columns = [c.strip().upper() for c in next(csv.reader([text], delimiter=delimiter))]
    missing = [c for c in REQUIRED_COLUMNS if c not in columns]
    if missing:
        raise InfrabelFormatError(f"colonnes obligatoires absentes : {', '.join(missing)}")
    return columns, delimiter


def _pg_encoding(encoding: str) -> str:
    """Nom Python de l'encodage -> nom PostgreSQL."""
    names = {
        "utf-8": "UTF8",
        "utf8": "UTF8",
        "latin-1": "LATIN1",
        "iso-8859-1": "LATIN1",
        "cp1252": "WIN1252",
        "windows-1252": "WIN1252",
    }
    try:
        return names[encoding.lower()]
    except KeyError:
        raise InfrabelFormatError(f"encodage non géré : {encoding}") from None


# ------------------------------------------------------------------------ SQL typé


def _txt(columns: list[str], name: str) -> sql.Composable:
    """Valeur texte nettoyée d'une colonne de staging, ou NULL si absente."""
    if name not in columns:
        return sql.SQL("NULL::text")
    return sql.SQL("NULLIF(btrim({}), '')").format(sql.Identifier(name.lower()))


def _date(expr: sql.Composable) -> sql.Composable:
    """Accepte 2024-01-31, 31/01/2024 et 31JAN2024 (formats vus chez Infrabel)."""
    return sql.SQL(
        "(CASE"
        " WHEN {e} ~ '^\\d{{4}}-\\d{{2}}-\\d{{2}}' THEN to_date(left({e}, 10), 'YYYY-MM-DD')"
        " WHEN {e} ~ '^\\d{{2}}/\\d{{2}}/\\d{{4}}' THEN to_date(left({e}, 10), 'DD/MM/YYYY')"
        " WHEN {e} ~* '^\\d{{2}}[a-z]{{3}}\\d{{4}}' THEN to_date(left({e}, 9), 'DDMONYYYY')"
        " END)"
    ).format(e=expr)


def _timestamp(columns: list[str], date_col: str, time_col: str) -> sql.Composable:
    """Date + heure locales (Europe/Brussels) -> timestamptz.

    Les passages après minuit ont leur propre date (PLANNED_DATE_*), distincte de
    DATDEP ; à défaut on retombe sur DATDEP.
    """
    day = sql.SQL("COALESCE({}, {})").format(
        _date(_txt(columns, date_col)), _date(_txt(columns, "DATDEP"))
    )
    time = _txt(columns, time_col)
    return sql.SQL(
        "(CASE WHEN {t} IS NULL THEN NULL"
        " ELSE ({d} + {t}::time) AT TIME ZONE 'Europe/Brussels' END)"
    ).format(d=day, t=time)


def _seconds(columns: list[str], name: str) -> sql.Composable:
    return sql.SQL("round(({})::numeric)::integer").format(_txt(columns, name))


def _parsed_select(columns: list[str]) -> sql.Composable:
    c = columns
    return sql.SQL(
        """
        SELECT
            {service_date} AS service_date,
            ({train_no})::integer AS train_no,
            {relation} AS relation,
            {operator} AS operator,
            {direction} AS direction,
            ({ptcar_no})::integer AS station_id,
            {station_name} AS station_name,
            {arr_code} AS arr_code,
            {dep_code} AS dep_code,
            NOT (COALESCE({arr_code}, '') IN ({non_stop})
                 AND COALESCE({dep_code}, '') IN ({non_stop})) AS is_stop,
            {line_no_arr} AS line_no_arr,
            {line_no_dep} AS line_no_dep,
            {planned_arr} AS planned_arr,
            {real_arr} AS real_arr,
            {planned_dep} AS planned_dep,
            {real_dep} AS real_dep,
            {delay_arr} AS delay_arr_s,
            {delay_dep} AS delay_dep_s
        FROM staging
        """
    ).format(
        service_date=_date(_txt(c, "DATDEP")),
        train_no=_txt(c, "TRAIN_NO"),
        relation=_txt(c, "RELATION"),
        operator=_txt(c, "TRAIN_SERV"),
        direction=_txt(c, "RELATION_DIRECTION"),
        ptcar_no=_txt(c, "PTCAR_NO"),
        station_name=_txt(c, "PTCAR_LG_NM_NL"),
        arr_code=_txt(c, "OP1_COD"),
        dep_code=_txt(c, "THOP1_COD"),
        non_stop=sql.SQL(", ").join(sql.Literal(code) for code in NON_STOP_CODES),
        line_no_arr=_txt(c, "LINE_NO_ARR"),
        line_no_dep=_txt(c, "LINE_NO_DEP"),
        planned_arr=_timestamp(c, "PLANNED_DATE_ARR", "PLANNED_TIME_ARR"),
        real_arr=_timestamp(c, "REAL_DATE_ARR", "REAL_TIME_ARR"),
        planned_dep=_timestamp(c, "PLANNED_DATE_DEP", "PLANNED_TIME_DEP"),
        real_dep=_timestamp(c, "REAL_DATE_DEP", "REAL_TIME_DEP"),
        delay_arr=_seconds(c, "DELAY_ARR"),
        delay_dep=_seconds(c, "DELAY_DEP"),
    )


# -------------------------------------------------------------------------- import


def _start_run(conn: psycopg.Connection, source_name: str) -> int:
    row = conn.execute(
        "INSERT INTO import_runs (source, source_name, sha256, status)"
        " VALUES (%s, %s, '', 'running') RETURNING id",
        (SOURCE, source_name),
    ).fetchone()
    assert row is not None
    conn.commit()
    return int(row[0])


def _fail_run(conn: psycopg.Connection, run_id: int, error: BaseException) -> None:
    conn.rollback()
    conn.execute(
        "UPDATE import_runs SET status = 'failed', finished_at = now(), error = %s WHERE id = %s",
        (f"{type(error).__name__}: {error}", run_id),
    )
    conn.commit()


def import_stream(
    conn: psycopg.Connection,
    chunks: Iterable[bytes],
    source_name: str,
    *,
    force: bool = False,
    encoding: str = "utf-8",
) -> ImportResult:
    """Importe un CSV Infrabel fourni sous forme de morceaux d'octets.

    ``chunks`` peut venir d'un fichier, d'un zip ou d'une réponse HTTP en flux.
    """
    run_id = _start_run(conn, source_name)
    try:
        return _import(conn, run_id, iter(chunks), force=force, encoding=encoding)
    except BaseException as exc:
        _fail_run(conn, run_id, exc)
        raise


def _import(
    conn: psycopg.Connection,
    run_id: int,
    chunks: Iterator[bytes],
    *,
    force: bool,
    encoding: str,
) -> ImportResult:
    conn.execute("SELECT pg_advisory_xact_lock(%s)", (ADVISORY_LOCK_KEY,))

    header, rest = _split_header(chunks)
    columns, delimiter = _parse_header(header, encoding)
    conn.execute(
        sql.SQL("CREATE TEMP TABLE staging ({}) ON COMMIT DROP").format(
            sql.SQL(", ").join(
                sql.SQL("{} text").format(sql.Identifier(c.lower())) for c in columns
            )
        )
    )

    digest = hashlib.sha256(header + b"\n")
    copy_stmt = sql.SQL("COPY staging FROM STDIN (FORMAT csv, DELIMITER {}, ENCODING {})").format(
        sql.Literal(delimiter), sql.Literal(_pg_encoding(encoding))
    )
    with conn.cursor() as cur, cur.copy(copy_stmt) as copy:
        if rest:
            digest.update(rest)
            copy.write(rest)
        for chunk in chunks:
            digest.update(chunk)
            copy.write(chunk)
    sha256 = digest.hexdigest()

    rows_read = _scalar(conn, "SELECT count(*) FROM staging")
    conn.execute("UPDATE import_runs SET sha256 = %s WHERE id = %s", (sha256, run_id))

    already = conn.execute(
        "SELECT 1 FROM import_runs WHERE sha256 = %s AND status = 'succeeded' LIMIT 1",
        (sha256,),
    ).fetchone()
    if already and not force:
        conn.execute(
            "UPDATE import_runs SET status = 'skipped', finished_at = now(),"
            " rows_read = %s, rows_deleted = 0, rows_inserted = 0 WHERE id = %s",
            (rows_read, run_id),
        )
        conn.commit()
        return ImportResult(run_id, "skipped", sha256, rows_read, 0, 0, None, None)

    conn.execute(
        sql.SQL("CREATE TEMP TABLE parsed ON COMMIT DROP AS {}").format(_parsed_select(columns))
    )
    bad = _scalar(
        conn,
        "SELECT count(*) FROM parsed"
        " WHERE service_date IS NULL OR train_no IS NULL OR station_id IS NULL",
    )
    if bad:
        raise InfrabelFormatError(f"{bad} ligne(s) sans date, numéro de train ou point d'arrêt")

    conn.execute(
        "CREATE TEMP TABLE touched_dates ON COMMIT DROP AS SELECT DISTINCT service_date FROM parsed"
    )

    conn.execute(
        """
        INSERT INTO stations (id, name_nl)
        SELECT DISTINCT ON (station_id) station_id, station_name
        FROM parsed WHERE station_name IS NOT NULL
        ORDER BY station_id, station_name
        ON CONFLICT (id) DO UPDATE
            SET name_nl = EXCLUDED.name_nl, updated_at = now()
            WHERE stations.name_nl IS DISTINCT FROM EXCLUDED.name_nl
        """
    )
    # Points d'arrêt sans nom dans le fichier : on garde le numéro comme nom provisoire.
    conn.execute(
        "INSERT INTO stations (id, name_nl)"
        " SELECT DISTINCT station_id, station_id::text FROM parsed"
        " ON CONFLICT (id) DO NOTHING"
    )

    conn.execute(
        "DELETE FROM daily_stats WHERE service_date IN (SELECT service_date FROM touched_dates)"
    )
    with conn.cursor() as cur:
        cur.execute(
            "DELETE FROM stop_events WHERE service_date IN (SELECT service_date FROM touched_dates)"
        )
        rows_deleted = cur.rowcount
        cur.execute(
            """
            INSERT INTO stop_events (
                service_date, train_no, relation, operator, direction, station_id,
                arr_code, dep_code, is_stop, line_no_arr, line_no_dep,
                planned_arr, real_arr, planned_dep, real_dep,
                delay_arr_s, delay_dep_s, import_run_id)
            SELECT service_date, train_no, relation, operator, direction, station_id,
                arr_code, dep_code, is_stop, line_no_arr, line_no_dep,
                planned_arr, real_arr, planned_dep, real_dep,
                delay_arr_s, delay_dep_s, %s
            FROM parsed
            """,
            (run_id,),
        )
        rows_inserted = cur.rowcount

    conn.execute(
        """
        INSERT INTO daily_stats (
            service_date, station_id, n_events, n_arrivals, n_late_arrivals,
            total_delay_arr_s, max_delay_arr_s)
        SELECT service_date, station_id,
            count(*),
            count(delay),
            count(*) FILTER (WHERE delay >= %(late)s),
            COALESCE(sum(delay), 0),
            max(delay)
        FROM (
            SELECT service_date, station_id,
                CASE WHEN delay_arr_s BETWEEN %(lo)s AND %(hi)s THEN delay_arr_s END AS delay
            FROM stop_events
            WHERE service_date IN (SELECT service_date FROM touched_dates) AND is_stop
        ) AS stops
        GROUP BY service_date, station_id
        """,
        {"late": LATE_THRESHOLD_S, "lo": DELAY_MIN_S, "hi": DELAY_MAX_S},
    )

    span = conn.execute("SELECT min(service_date), max(service_date) FROM parsed").fetchone()
    assert span is not None
    date_min, date_max = span
    conn.execute(
        """
        UPDATE import_runs SET status = 'succeeded', finished_at = now(),
            rows_read = %s, rows_deleted = %s, rows_inserted = %s,
            date_min = %s, date_max = %s
        WHERE id = %s
        """,
        (rows_read, rows_deleted, rows_inserted, date_min, date_max, run_id),
    )
    conn.commit()
    return ImportResult(
        run_id, "succeeded", sha256, rows_read, rows_deleted, rows_inserted, date_min, date_max
    )


def _scalar(conn: psycopg.Connection, query: str) -> int:
    row = conn.execute(query).fetchone()
    assert row is not None
    return int(row[0])


def import_file(
    path: Path,
    *,
    database_url: str | None = None,
    force: bool = False,
    encoding: str = "utf-8",
) -> ImportResult:
    with psycopg.connect(psycopg_url(database_url)) as conn:
        return import_stream(
            conn, iter_file_chunks(path), path.name, force=force, encoding=encoding
        )


def main(argv: list[str] | None = None) -> int:
    import argparse

    parser = argparse.ArgumentParser(description="Importe un fichier Infrabel (CSV ou zip).")
    parser.add_argument("paths", nargs="+", type=Path)
    parser.add_argument("--force", action="store_true", help="réimporter même si déjà fait")
    parser.add_argument("--encoding", default="utf-8")
    args = parser.parse_args(argv)
    for path in args.paths:
        result = import_file(path, force=args.force, encoding=args.encoding)
        print(
            f"{path.name}: {result.status}, {result.rows_read} lues,"
            f" {result.rows_deleted} supprimées, {result.rows_inserted} insérées"
            f" ({result.date_min} → {result.date_max})"
        )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
