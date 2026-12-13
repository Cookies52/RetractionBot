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


def test_legacy_keyword_arguments_preserve_original_pmid():
    db = Database.__new__(Database)
    db._db = Mock()
    db.log_retraction_edit(
        datetime(2026, 1, 1), "en.wikipedia.org", "Page", orig_doi="0", orig_pmid="12"
    )
    _, args = db._db.cursor.return_value.execute.call_args.args
    assert args[3:] == ("0", "0", "12", "0")


def test_distinct_notice_ids_and_missing_paper_doi():
    from src.RetractionBot.db import Retraction
    from src.RetractionBot.edit_log import log_page_edits

    first, second = [
        Retraction(b"Crossref", b"", doi, b"123", b"456", b"Retraction", b"")
        for doi in (b"10.1234/first", b"10.1234/second")
    ]
    db = Database.__new__(Database)
    db._db = Mock()
    log_page_edits(db, "fr.wikipedia.org", "Title", [first, first, second])
    writes = db._db.cursor.return_value.execute.call_args_list
    assert [call.args[1][1:] for call in writes] == [
        ("fr.wikipedia.org", "Title", "0", "10.1234/first", "123", "456"),
        ("fr.wikipedia.org", "Title", "0", "10.1234/second", "123", "456"),
    ]
    assert db._db.commit.call_count == 2
