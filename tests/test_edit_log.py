from datetime import datetime
from unittest.mock import Mock
from src.RetractionBot.db import Database


def test_log_mapping():
    db = Database.__new__(Database)
    db._db = Mock()
    cur = db._db.cursor.return_value
    now = datetime(2026, 1, 1)
    db.log_retraction_edit(now, 'en.wikipedia.org', 'Example', '10.1234/a', '123',
                           notice_doi='10.1234/b', notice_pmid='456')
    sql, params = cur.execute.call_args.args
    assert 'original_doi, retraction_doi,' in sql
    assert params == (now, 'en.wikipedia.org', 'Example', '10.1234/a', '10.1234/b', '123', '456')
    db._db.commit.assert_called_once()
