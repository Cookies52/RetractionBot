"""Ensure notice-selection cleanup preserves priority and tie-breaking."""

import os
import unittest
from types import SimpleNamespace
from unittest.mock import Mock, patch

os.environ.setdefault("PYWIKIBOT_NO_USER_CONFIG", "2")

from src.RetractionBot import retraction_bot


class NoticePriorityTests(unittest.TestCase):
    def selected_notice(self, natures):
        settings = {
            "db": {},
            "template_name_map": {
                "en": {
                    "retracted": "Retracted",
                    "expression of concern": "Expression of Concern",
                    "erratum": "Erratum",
                }
            },
            "template_field_names": {"en": {"doi": "doi", "pmid": "pmid"}},
            "citation_templates": {"en": ["Cite journal"]},
            "summary_map": {"en": "Test edit"},
        }
        records = [
            SimpleNamespace(
                retraction_nature=nature,
                original_doi="10.1234/example",
                original_pubmed="123",
                retraction_doi=f"10.1234/notice-{index}",
                retraction_pubmed="0",
                url="",
            )
            for index, nature in enumerate(natures)
        ]
        database = Mock()
        database.load_retracted_identifiers.return_value = [
            (b"10.1234/example", b"123")
        ]
        database.retrieve_retracted_identifier.return_value = records
        page = Mock()
        page.text = (
            "<ref>{{Cite journal|doi=10.1234/example}}"
            "{{Retracted|doi=10.1234/old|checked=yes}}</ref>"
        )
        with (
            patch.object(retraction_bot, "load_bot_settings", return_value=settings),
            patch.object(retraction_bot, "Database", return_value=database),
            patch.object(retraction_bot.pywikibot, "Site"),
            patch.object(retraction_bot, "check_bot_killswitches", return_value=True),
            patch.object(retraction_bot.time, "sleep"),
            patch.object(
                retraction_bot.pagegenerators,
                "SearchPageGenerator",
                return_value=[page],
            ),
        ):
            retraction_bot.run_bot()
        page.save.assert_called_once()
        return page.text

    def test_priority_and_ties(self):
        cases = [
            (["Correction", "Expression of concern", "Retraction"], "Retracted", 2),
            (["Retraction", "Expression of concern", "Correction"], "Retracted", 0),
            (["Retraction", "Retraction"], "Retracted", 0),
            (["Correction", "Expression of concern"], "Expression of Concern", 1),
            (["Expression of concern", "Correction"], "Expression of Concern", 0),
            (
                ["Expression of concern", "Expression of concern"],
                "Expression of Concern",
                1,
            ),
            (["Correction", "Correction"], "Erratum", 0),
        ]
        for natures, name, index in cases:
            with self.subTest(natures=natures):
                result = self.selected_notice(natures)
                self.assertIn(
                    "{{" + name + f"|doi=10.1234/notice-{index}|checked=yes" + "}}",
                    result,
                )
                self.assertNotIn("10.1234/old", result)


if __name__ == "__main__":
    unittest.main()
