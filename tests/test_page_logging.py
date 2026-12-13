"""Exercise logging at the wiki save boundary without a network connection."""

import os
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

os.environ.setdefault("PYWIKIBOT_NO_USER_CONFIG", "2")
from src.RetractionBot import retraction_bot as bot
from src.RetractionBot.db import Retraction


@pytest.fixture
def page_job(monkeypatch):
    record = Retraction(
        b"Crossref", b"", b"10.1234/notice", b"123", b"456", b"Retraction", b""
    )
    database = Mock()
    database.load_retracted_identifiers.return_value = [(b"", b"123")]
    database.retrieve_retracted_identifier.side_effect = (
        lambda key: [record] if key == "123" else []
    )
    settings = {
        "template_name_map": {"en": {"retraction": "Retracted"}},
        "template_field_names": {"en": {}},
        "summary_map": {"en": "Test"},
        "citation_templates": {"en": ["Cite journal"]},
        "db": {},
    }
    page = Mock()
    page.title.return_value = "Offline page"
    page.text = "<ref>{{Cite journal|doi=10.1000/other}}</ref><ref>{{pmid|123}}</ref>"
    switch = SimpleNamespace(text="yes", get=lambda **kwargs: "yes")
    monkeypatch.setattr(bot, "load_bot_settings", lambda: settings)
    monkeypatch.setattr(bot, "Database", lambda *args: database)
    monkeypatch.setattr(bot.pywikibot, "Site", lambda *args: Mock())
    monkeypatch.setattr(bot.pywikibot, "Page", lambda *args: switch)
    monkeypatch.setattr(bot.time, "sleep", lambda seconds: None)
    monkeypatch.setattr(
        bot.pagegenerators, "SearchPageGenerator", lambda *a, **kw: iter([page])
    )
    return page, database


def test_standalone_pmid_preserves_both_notice_identifiers(page_job):
    page, database = page_job
    bot.run_bot()
    page.save.assert_called_once()
    database.log_retraction_edit.assert_called_once()
    args, kwargs = database.log_retraction_edit.call_args
    assert args[1:] == ("en.wikipedia.org", "Offline page", "0", "123")
    assert kwargs == {"notice_doi": "10.1234/notice", "notice_pmid": "456"}


def test_failed_save_does_not_create_a_log_entry(page_job):
    page, database = page_job
    page.save.side_effect = RuntimeError("save failed")
    with pytest.raises(RuntimeError, match="save failed"):
        bot.run_bot()
    database.log_retraction_edit.assert_not_called()
