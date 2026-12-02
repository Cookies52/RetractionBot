import pytest
from src.RetractionBot.identifiers import is_doi, is_pmid, normalize_notice_url
from src.RetractionBot.settings import load_bot_settings

@pytest.mark.parametrize('value', ['', '0', 'unavailable', '１２３', '-1'])
def test_placeholder_identifiers(value):
    assert not is_doi(value)
    assert not is_pmid(value)

def test_identifier_syntax():
    assert is_doi('10.1234/A(1):b')
    assert is_pmid('1234')
    assert not is_doi('10.1234/a\x00b')

def test_safe_notice_urls():
    assert normalize_notice_url('http://retractionwatch.com/a') == 'https://retractionwatch.com/a'
    assert normalize_notice_url('https://example.org/a') == 'https://example.org/a'
    for url in ['https://user@example.org/a', 'https://example.org/a|b', 'ftp://example.org/a']:
        assert not normalize_notice_url(url)

def test_settings_use_safe_yaml(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    (tmp_path / 'bot_settings.yml').write_text('db: {host: localhost}')
    assert load_bot_settings() == {'db': {'host': 'localhost'}}
