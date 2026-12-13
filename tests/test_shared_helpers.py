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


def test_settings_reject_python_specific_tags(tmp_path, monkeypatch):
    import yaml

    monkeypatch.chdir(tmp_path)
    (tmp_path / "bot_settings.yml").write_text("db: !!python/tuple [localhost]")
    with pytest.raises(yaml.constructor.ConstructorError):
        load_bot_settings()


@pytest.mark.parametrize("url", [
    "https://example.org:bad/data",
    "https://example.org:65536/data",
    "https://example.org/a\nb",
    "https://example.org/a{{b}}",
    "https://example.org/%20|extra=1",
])
def test_bad_notice_urls_are_excluded(url):
    assert normalize_notice_url(url) == ""


def test_https_upgrade_is_limited_to_known_hosts():
    query = "/?s=One%20Two&x=y#part"
    assert normalize_notice_url("http://www.retractionwatch.com" + query) == (
        "https://www.retractionwatch.com" + query
    )
    for host in ("retractionwatch.com.example.org", "retractionwatch.com:8080"):
        url = "http://" + host + query
        assert normalize_notice_url(url) == url
