"""Offline database contracts that also pass before the edit-log mapping fix."""

from datetime import datetime
from unittest.mock import MagicMock

import pytest

from src.RetractionBot import db


@pytest.fixture
def connection(monkeypatch):
    def deny_connect(*args, **kwargs):
        pytest.fail("Mocked database tests must not open a real connection")

    monkeypatch.setattr(db.pymysql, "connect", deny_connect)
    database = db.Database.__new__(db.Database)
    database._db = MagicMock()
    return database, database._db


def test_successful_edit_log_write_commits(connection):
    database, conn = connection
    database.log_retraction_edit(
        datetime(2026, 1, 1), "en.wikipedia.org", "Example", "10.1234/a", "123"
    )
    conn.cursor.return_value.execute.assert_called_once()
    conn.commit.assert_called_once_with()


def test_failed_edit_log_write_does_not_commit(connection):
    database, conn = connection
    conn.cursor.return_value.execute.side_effect = db.pymysql.MySQLError("synthetic failure")
    with pytest.raises(db.pymysql.MySQLError, match="synthetic failure"):
        database.log_retraction_edit(
            datetime(2026, 1, 1), "en.wikipedia.org", "Example", "10.1234/a", "123"
        )
    conn.commit.assert_not_called()


def test_edit_lookup_binds_parameters(connection):
    database, conn = connection
    cursor = conn.cursor.return_value
    cursor.fetchall.return_value = [("synthetic record",)]
    page = "O'Brien"
    identifier = "10.1234/a"
    assert database.check_edits(page, identifier) == [("synthetic record",)]
    sql, params = cursor.execute.call_args.args
    assert page not in sql
    assert identifier not in sql
    assert params == (page, identifier, identifier)
    conn.commit.assert_not_called()


def test_edit_log_commit_failure_reaches_caller(connection):
    database, conn = connection
    conn.commit.side_effect = db.pymysql.MySQLError("commit failed")
    with pytest.raises(db.pymysql.MySQLError, match="commit failed"):
        database.log_retraction_edit(
            datetime(2026, 1, 1), "en.wikipedia.org", "Example", "10.1234/a", "123"
        )
    conn.cursor.return_value.execute.assert_called_once()
    conn.commit.assert_called_once_with()
