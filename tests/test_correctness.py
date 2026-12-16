"""Regression tests for identifier handling and safe configuration loading."""

import csv
import io
import os
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch

import yaml

# Import Pywikibot without requiring the production bot's credentials.
os.environ.setdefault("PYWIKIBOT_NO_USER_CONFIG", "2")

from src.RetractionBot import find_retractions, retraction_bot


class CitationTests(unittest.TestCase):
    def run_bot(self, text, identifiers=None):
        settings = {
            "db": {},
            "template_name_map": {"en": {"retraction": "Retracted"}},
            "template_field_names": {"en": {"doi": "doi", "pmid": "pmid"}},
            "citation_templates": {"en": []},
            "summary_map": {"en": "Test edit"},
        }
        record = SimpleNamespace(
            retraction_nature="Retraction",
            original_doi="10.1234/example",
            original_pubmed="123",
            retraction_doi="10.1234/notice",
            retraction_pubmed="456",
            url="",
        )
        database = Mock()
        database.load_retracted_identifiers.return_value = (
            [(b"10.1234/example", b"123")] if identifiers is None else identifiers
        )
        database.retrieve_retracted_identifier.return_value = [record]
        page = Mock()
        page.text = text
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
            ) as search,
        ):
            retraction_bot.run_bot()
        return page, database, search

    def test_missing_or_blank_positional_identifiers(self):
        for template in ("doi", "doi-inline", "pmid"):
            for argument in ("", "|", "|   "):
                with self.subTest(template=template, argument=argument):
                    text = "<ref>10.1234/example</ref>{{" + template + argument + "}}"
                    page, database, _ = self.run_bot(text)
                    self.assertEqual(page.text, text)
                    page.save.assert_not_called()
                    database.retrieve_retracted_identifier.assert_not_called()

    def test_missing_identifiers_do_not_reuse_a_prior_record(self):
        for name, identifier in (("doi", "10.1234/example"), ("pmid", "123")):
            for empty in ("doi", "pmid", "doi-inline"):
                with self.subTest(valid=name, empty=empty):
                    valid = "{{" + name + "|" + identifier + "}}"
                    invalid = "{{" + empty + "}}"
                    text = "<ref>10.1234/example</ref>" + valid + invalid
                    page, database, _ = self.run_bot(text)
                    self.assertEqual(page.text.count("{{Retracted|"), 1)
                    self.assertTrue(page.text.endswith(invalid))
                    database.retrieve_retracted_identifier.assert_called_once_with(
                        identifier
                    )
                    page.save.assert_called_once()

    def test_empty_pmid_is_not_added_to_doi_search(self):
        _, _, search = self.run_bot("", identifiers=[(b"10.1234/example", b"  ")])
        search.assert_called_once()
        self.assertEqual(search.call_args.args[0], '"10.1234/example"')

    def test_both_missing_identifiers_do_not_trigger_search(self):
        _, _, search = self.run_bot("", identifiers=[(b"", b"")])
        search.assert_not_called()


class ConfigurationTests(unittest.TestCase):
    def test_utf8_configuration(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "bot_settings.yml"
            path.write_text("fr: Rétracté\n", encoding="utf-8")
            with patch(
                "src.RetractionBot.retraction_bot.open",
                side_effect=lambda name, **kwargs: path.open(**kwargs),
                create=True,
            ) as opened:
                self.assertEqual(retraction_bot.load_bot_settings(), {"fr": "Rétracté"})
                opened.assert_called_once_with("bot_settings.yml", encoding="utf-8")

    def test_python_specific_yaml_tag_is_rejected(self):
        with (
            patch(
                "src.RetractionBot.retraction_bot.open",
                return_value=io.StringIO("value: !!python/tuple [1, 2]\n"),
                create=True,
            ),
            self.assertRaises(yaml.constructor.ConstructorError),
        ):
            retraction_bot.load_bot_settings()

    def test_killswitch_diagnostic_and_exact_yes(self):
        site = SimpleNamespace(code="en")
        for value in ("no", "", "yes\n", "Yes"):
            with self.subTest(value=value):
                with (
                    patch.object(retraction_bot.pywikibot, "Page") as page,
                    self.assertLogs(retraction_bot.logger, level="ERROR") as logs,
                ):
                    page.return_value.text = value
                    self.assertFalse(retraction_bot.check_bot_killswitches(site))
                self.assertIn(
                    "User:RetractionBot/run not set to 'yes' on en; not running.",
                    logs.output[0],
                )
        with patch.object(retraction_bot.pywikibot, "Page") as page:
            page.return_value.text = "yes"
            self.assertTrue(retraction_bot.check_bot_killswitches(site))


class ImportTests(unittest.TestCase):
    def import_row(self, original_doi, original_pmid):
        row = {
            "OriginalPaperDate": "01/01/2020 00:00",
            "OriginalPaperDOI": original_doi,
            "OriginalPaperPubMedID": original_pmid,
            "RetractionDOI": "10.1234/notice",
            "RetractionPubMedID": "456",
            "RetractionNature": "Retraction",
            "URLS": "",
            "Record ID": "1",
        }
        content = io.StringIO()
        writer = csv.DictWriter(content, fieldnames=list(row))
        writer.writeheader()
        writer.writerow(row)
        database = Mock()
        database.retracted_id_exists.return_value = False
        response = SimpleNamespace(content=content.getvalue().encode("utf-8"))
        with patch.object(find_retractions.requests, "Session") as session:
            session.return_value.__enter__.return_value.get.return_value = response
            find_retractions.get_crossref_retractions(database)
        return database

    def test_rows_without_identifiers_are_ignored(self):
        for doi in ("", "0", " Unavailable "):
            for pmid in ("", "0", "  "):
                with self.subTest(doi=doi, pmid=pmid):
                    database = self.import_row(doi, pmid)
                    database.retracted_id_exists.assert_not_called()
                    database.save_retraction_to_db.assert_not_called()

    def test_doi_only(self):
        database = self.import_row("10.1234/example", "0")
        database.retracted_id_exists.assert_called_once_with("10.1234/notice")
        database.save_retraction_to_db.assert_called_once()

    def test_pmid_only(self):
        database = self.import_row("0", "123")
        database.retracted_id_exists.assert_called_once_with("456")
        database.save_retraction_to_db.assert_called_once()


if __name__ == "__main__":
    unittest.main()
