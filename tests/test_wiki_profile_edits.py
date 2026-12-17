"""Exercise configured notice generation with real parsing and isolated services."""

import os
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch

import mwparserfromhell

os.environ.setdefault("PYWIKIBOT_NO_USER_CONFIG", "2")

from src.RetractionBot import retraction_bot
from src.RetractionBot.settings import load_bot_settings

ROOT = Path(__file__).resolve().parents[1]


class WikiProfileEditTests(unittest.TestCase):
    def test_notices_and_repeated_runs_per_wiki(self):
        settings = load_bot_settings(ROOT / "bot_settings.yml")
        for nature, english in (
            ("Retraction", "Retracted"),
            ("Expression of concern", "Expression of Concern"),
            ("Correction", "Erratum"),
        ):
            for lang, citation in (("en", "Cite journal"), ("fr", "Article")):
                with self.subTest(lang=lang, nature=nature):
                    expected = (
                        "Rétracté"
                        if nature == "Retraction" and lang == "fr"
                        else english
                    )
                    self.exercise_profile(settings, lang, citation, nature, expected)

    def exercise_profile(self, settings, lang, citation, nature, expected):
        # Run a single wiki in each fixture.
        selected = dict(settings, enabled_wikis=[lang])
        for key in (
            "template_name_map",
            "template_field_names",
            "summary_map",
            "citation_templates",
        ):
            selected[key] = {lang: settings[key][lang]}
        fields = selected["template_field_names"][lang]
        intentional = fields["intentional"]
        summary = selected["summary_map"][lang]
        record = SimpleNamespace(
            retraction_nature=nature,
            original_doi="10.1234/test",
            original_pubmed="123",
            retraction_doi="10.1234/notice",
            retraction_pubmed="321",
            url="",
        )
        original = "<ref>{{" + citation + "|doi=10.1234/test}}</ref>"
        page = Mock(text=original)
        page.title.return_value = "Fixture"

        with (
            patch.object(retraction_bot, "load_bot_settings", return_value=selected),
            patch.object(retraction_bot, "Database") as db,
            patch.object(retraction_bot.pywikibot, "Site") as site,
            patch.object(
                retraction_bot, "check_bot_killswitches", return_value=True
            ) as kill,
            patch.object(retraction_bot.time, "sleep"),
            patch.object(
                retraction_bot.pagegenerators,
                "SearchPageGenerator",
                return_value=[page],
            ),
        ):
            db.return_value.load_retracted_identifiers.return_value = [
                (b"10.1234/test", b"0")
            ]
            db.return_value.retrieve_retracted_identifier.side_effect = (
                lambda identifier: (
                    [record] if identifier == record.original_doi else []
                )
            )

            retraction_bot.run_bot()
            site.assert_called_once_with(lang, "wikipedia")
            page.save.assert_called_once_with(summary, minor=False)
            parsed = mwparserfromhell.parse(page.text)
            templates = parsed.filter_templates()
            self.assertEqual(
                [str(node.name) for node in templates], [citation, expected]
            )
            self.assertEqual(str(templates[1].get("doi").value), record.retraction_doi)
            self.assertEqual(
                str(templates[1].get("pmid").value), record.retraction_pubmed
            )

            # Repeating the run must not introduce another notice.
            first = page.text
            page.save.reset_mock()
            retraction_bot.run_bot()
            self.assertEqual(page.text, first)
            page.save.assert_not_called()

            # A real notice update must preserve the local intentional parameter.
            note = parsed.filter_templates()[1]
            note.add(intentional, "yes")
            note.add("checked", "yes")
            note.add("doi", "10.1234/stale")
            page.text = str(parsed)
            retraction_bot.run_bot()
            page.save.assert_called_once_with(summary, minor=False)
            updated = mwparserfromhell.parse(page.text).filter_templates()[1]
            self.assertEqual(str(updated.get("doi").value), record.retraction_doi)
            self.assertEqual(str(updated.get(intentional).value), "yes")
            self.assertEqual(str(updated.get("checked").value), "yes")

            # A local kill switch must continue to prevent edits.
            page.text = original
            page.save.reset_mock()
            kill.return_value = False
            retraction_bot.run_bot()
            page.save.assert_not_called()
            self.assertEqual(page.text, original)
