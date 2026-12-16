"""Opt-in real MariaDB tests; never point these at production."""
import datetime
import os
import threading
import uuid
from pathlib import Path

import pymysql
import pytest

from src.RetractionBot.db import Database

pytestmark = pytest.mark.skipif(
    os.environ.get("RETBOT_MARIADB_TEST") != "1", reason="Requires disposable MariaDB"
)
ROOT = Path(__file__).resolve().parents[1]


@pytest.fixture(params=[False, True])
def connections(request):
    options = dict(host=os.environ.get("RETBOT_MARIADB_HOST", "127.0.0.1"),
                   port=int(os.environ.get("RETBOT_MARIADB_PORT", "3306")),
                   user="root", password=os.environ["RETBOT_MARIADB_PASSWORD"],
                   connect_timeout=10, read_timeout=15, write_timeout=15)
    name = "retbot_test_" + uuid.uuid4().hex
    admin = pymysql.connect(**options, autocommit=True)
    writer = observer = None
    try:
        with admin.cursor() as cur:
            cur.execute(f"CREATE DATABASE `{name}`")
        writer = pymysql.connect(**options, database=name, autocommit=request.param)
        observer = pymysql.connect(**options, database=name, autocommit=True)
        with writer.cursor() as cur:
            cur.execute((ROOT / "schema.sql").read_text().split(";", 1)[0])
        database = Database.__new__(Database)
        database._db = writer
        database.allow_large_snapshot_shrink = False
        yield database, observer
    finally:
        if observer is not None:
            observer.close()
        if writer is not None and writer.open:
            writer.close()
        with admin.cursor() as cur:
            cur.execute(f"DROP DATABASE IF EXISTS `{name}`")
        admin.close()


def row(index=0, timestamp=None, doi=None):
    return (timestamp if timestamp is not None else datetime.datetime(2020, 1, 1),
            "Crossref", doi or f"10.1234/paper{index}", "10.1234/notice", "", "",
            "Retraction", "", str(index), datetime.date(2021, 2, 3))


def count(connection, table="retractions"):
    assert table in {"retractions", "retractions_old"}
    with connection.cursor() as cur:
        cur.execute(f"SELECT COUNT(*) FROM {table}")
        return cur.fetchone()[0]


def test_real_swap_and_previous_snapshot(connections):
    database, observer = connections
    assert database.replace_retractions([row()]) == 1
    assert count(observer) == 1
    [record] = database.retrieve_retracted_identifier("10.1234/PAPER0")
    assert record.notice_date == datetime.date(2021, 2, 3)
    assert database.replace_retractions([row(i) for i in range(5)]) == 5
    assert count(observer) == 5
    assert count(observer, "retractions_old") == 1
    with observer.cursor() as cur:
        cur.execute("SHOW TABLES LIKE 'retractions_new'")
        assert not cur.fetchall()


def test_real_lock_and_failed_stage_leave_both_snapshots(connections):
    database, observer = connections
    database.replace_retractions([row()])
    with observer.cursor() as cur:
        cur.execute("SELECT GET_LOCK(CONCAT(DATABASE(), '.retractions.refresh'), 0)")
        assert cur.fetchone()[0] == 1
        try:
            with pytest.raises(RuntimeError, match="refresh lock"):
                database.replace_retractions([row()])
        finally:
            cur.execute("DO RELEASE_LOCK(CONCAT(DATABASE(), '.retractions.refresh'))")
    with pytest.raises(pymysql.MySQLError):
        database.replace_retractions([row(timestamp="not a timestamp")])
    assert count(observer) == 1
    assert count(observer, "retractions_old") == 0
    assert database.retrieve_retracted_identifier("10.1234/paper0")
    assert database.replace_retractions([row(doi="10.1234/revised")]) == 1
    assert database.retrieve_retracted_identifier("10.1234/revised")


def test_real_reader_observes_only_complete_snapshots(connections):
    database, observer = connections
    database.replace_retractions([row()])
    stop, started = threading.Event(), threading.Event()
    observations, errors = [], []

    def read():
        try:
            while not stop.is_set():
                observations.append(count(observer))
                started.set()
        except Exception as exc:
            errors.append(exc)
            started.set()

    thread = threading.Thread(target=read)
    thread.start()
    try:
        assert started.wait(10)
        database.replace_retractions([row(i) for i in range(1000)])
    finally:
        stop.set()
        thread.join(20)
    assert not thread.is_alive()
    assert not errors
    observations.append(count(observer))
    assert set(observations) == {1, 1000}


def test_repeatable_migration_and_schema_preflight(connections):
    database, observer = connections
    with database._db.cursor() as cur:
        cur.execute("ALTER TABLE retractions DROP INDEX source_record_id, "
                    "DROP COLUMN source_record_id, DROP COLUMN notice_date, "
                    "DROP INDEX original_doi, DROP INDEX original_pmid")
    with pytest.raises(pymysql.MySQLError):
        database.replace_retractions([row()])
    migration = (ROOT / "migrations/001-snapshot-schema.sql").read_text()
    with database._db.cursor() as cur:
        cur.execute(migration)
        cur.execute(migration)
    assert database.replace_retractions([row()]) == 1
    assert count(observer) == 1


def test_legacy_placeholders_require_review_before_first_shrink(connections):
    database, observer = connections
    with database._db.cursor() as cur:
        cur.execute(
            "INSERT INTO retractions (timestamp, origin, original_doi, retraction_doi, "
            "original_pmid, retraction_pmid, retraction_nature, url) VALUES "
            "('2020-01-01', 'Crossref', 'unavailable', '', '0', '', 'Retraction', ''), "
            "('2020-01-01', 'Crossref', '10.1234/paper0', '', '0', '', 'Retraction', '')"
        )
    database._db.commit()
    with pytest.raises(RuntimeError, match="Snapshot shrank"):
        database.replace_retractions([row()])
    assert count(observer) == 2
    database.allow_large_snapshot_shrink = True
    assert database.replace_retractions([row()]) == 1
    assert count(observer, "retractions_old") == 2
    database.allow_large_snapshot_shrink = False
    assert database.replace_retractions([row()]) == 1
    with pytest.raises(RuntimeError, match="lost source record IDs"):
        database.replace_retractions([row(1)])
    assert count(observer) == 1
