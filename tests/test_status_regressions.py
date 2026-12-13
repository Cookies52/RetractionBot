"""Offline regressions from the citation, notice priority and tag edit reviews."""

from datetime import date
from itertools import permutations
from types import SimpleNamespace

import mwparserfromhell
import pytest

from src.RetractionBot.db import Retraction
from src.RetractionBot.wiki_edit import edit_page

PAPER = "10.1038/s41586-024-07219-0"
PMID = "38632481"
CITE = "{{Cite journal|doi=" + PAPER + "|pmid=" + PMID + "}}"
CORRECTION = "10.1038/s41586-024-07732-2"
RETRACTION = "10.1038/s41586-025-09726-0"
URL = "https://retractionwatch.com/?s=search%20term&x=1"
LABEL = " ''Retraction Watch''"


def event(kind="Retraction", doi=RETRACTION, pmid="41339560", url="", day=2):
    return Retraction(
        b"Crossref",
        PAPER.encode(),
        doi.encode(),
        PMID.encode(),
        pmid.encode(),
        kind.encode(),
        url.encode(),
        date(2026, 1, day),
    )


def edit(text, *events, fields=None, names=None):
    db = SimpleNamespace(
        retrieve_retracted_identifier=lambda key: [
            r for r in events if key in (r.original_doi, r.original_pubmed)
        ]
    )
    return edit_page(text, db, ["Lien web"], names or {}, fields or {})


def last_tag(text):
    return mwparserfromhell.parse(text).filter_templates()[-1]


@pytest.mark.parametrize(
    "field", ["checked=yes", "intentional=yes", "pmc=123", "doi-access=free"]
)
def test_kotz_upgrade_preserves_existing_fields_in_either_event_order(field):
    correction = event("Correction", CORRECTION, "38914865", day=1)
    retraction = event(url=URL + ";https://retractionwatch.com/story")
    text = "<ref>" + CITE + "{{Erratum|doi=" + CORRECTION + "|" + field + "}}</ref>"
    for order in permutations([correction, retraction]):
        result, changes = edit(text, *order)
        assert changes == [retraction]
        tag = last_tag(result)
        assert tag.name == "Retracted"
        assert tag.get("doi").value == RETRACTION
        assert tag.get("pmid").value == "41339560"
        assert tag.get("1").value == URL + LABEL
        assert tag.get("2").value == "https://retractionwatch.com/story" + LABEL
        assert field in str(tag)
        assert edit(result, *order) == (result, [])


def test_localized_intentional_field_survives_status_change():
    text = "{{Lien__web|doi=" + PAPER + "}}{{Erratum|intentionnel=oui}}"
    result, changes = edit(
        text,
        event(),
        fields={"intentional": "intentionnel"},
        names={"retraction": "Rétracté"},
    )
    assert len(changes) == 1
    assert last_tag(result).name == "Rétracté"
    assert last_tag(result).get("intentionnel").value == "oui"


@pytest.mark.parametrize(
    "suffix",
    [
        "",
        "{{Retracted|" + URL + LABEL + "}}",
        "{{Retracted|" + URL + LABEL + "|1=" + URL + LABEL + "}}",
    ],
)
def test_query_link_is_numbered_once_even_after_legacy_edits(suffix):
    record = event(url=URL)
    result, changes = edit(CITE + suffix, record)
    assert changes == [record]
    assert result.count(URL) == 1
    assert last_tag(result).get("1").value == URL + LABEL
    assert edit(result, record) == (result, [])


@pytest.mark.parametrize(
    "note", ["Editor note", "Notes from" + LABEL, "See https://example.org/" + LABEL]
)
def test_editor_text_in_numbered_fields_is_never_a_bot_link(note):
    text = CITE + "{{Retracted|1=" + note + "}}"
    record = event(url=URL)
    result, _ = edit(text, record)
    assert last_tag(result).get("1").value == note
    assert last_tag(result).get("2").value == URL + LABEL
    assert edit(result, record) == (result, [])


def test_preserve_secure_variant_during_a_real_metadata_change():
    text = CITE + "{{Retracted|1=https://example.org/story" + LABEL + "}}"
    record = event(url="http://example.org/story")
    result, _ = edit(text, record)
    assert "https://example.org/story" in result
    assert edit(result, record) == (result, [])


def test_reinstatement_does_not_delete_checked_tag():
    text = CITE + "{{Retracted|checked=yes}}"
    assert edit(text, event(), event("Reinstatement", day=3)) == (text, [])


@pytest.mark.parametrize("template", ["Cited by", "Book cite statistics", "Recite"])
def test_lookalike_citation_templates_stay_unchanged(template):
    text = "<ref>{{" + template + "|doi=" + PAPER + "}}</ref>"
    assert edit(text, event()) == (text, [])


@pytest.mark.parametrize(
    "citation",
    [
        "{{PMID|" + PMID + "}}",
        "{{doi|" + PAPER + "}}",
        "{{CITE_JOURNAL|pmid=" + PMID + "}}",
        CITE,
    ],
)
def test_status_is_consistent_on_subsequent_visits(citation):
    text = "<ref>" + citation + "</ref>"
    correction = event("Correction", CORRECTION, "38914865", day=1)
    retraction = event()
    reinstatement = event("Reinstatement", day=3)
    erratum, _ = edit(text, correction)
    assert last_tag(erratum).name == "Erratum"
    updated, _ = edit(erratum, retraction, correction)
    assert last_tag(updated).name == "Retracted"
    for order in permutations([correction, retraction, reinstatement]):
        assert edit(updated, *order) == (text, [reinstatement])
        assert edit(text, *order) == (text, [])
    assert edit(updated, retraction, event("Unknown")) == (updated, [])


def test_never_update_a_different_reference():
    other = "<ref>{{Erratum|doi=10.1234/unrelated|checked=yes}}</ref>"
    text = "<ref>" + CITE + "</ref>" + other
    result, changes = edit(text, event())
    assert len(changes) == 1
    assert result.endswith("</ref>" + other)
    assert "{{Retracted" in result
