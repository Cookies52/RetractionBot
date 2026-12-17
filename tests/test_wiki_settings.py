import tempfile
import unittest

import yaml
from pathlib import Path

from src.RetractionBot.settings import load_bot_settings, load_yaml

ROOT = Path(__file__).resolve().parents[1]


class WikiSettingsTests(unittest.TestCase):
    def test_default_wikis(self):
        settings = load_bot_settings(ROOT / "bot_settings.yml")
        self.assertEqual(list(settings["template_name_map"]), ["en", "fr"])
        self.assertEqual(settings["template_name_map"]["fr"]["retracted"], "Rétracté")
        self.assertEqual(
            settings["template_field_names"]["fr"]["intentional"], "intentionnel"
        )
        self.assertIn("Article", settings["citation_templates"]["fr"])
        self.assertIn("Cite journal", settings["citation_templates"]["en"])
        self.assertEqual(settings["db"], load_yaml(ROOT / "bot_settings.yml")["db"])

    def test_fr_can_run_independently(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "bot_settings.yml"
            path.write_text("enabled_wikis: [fr]\n", encoding="utf-8")
            directory = path.parent / "config" / "wikis"
            directory.mkdir(parents=True)
            profile = directory / "fr.yml"
            profile.write_bytes((ROOT / "config/wikis/fr.yml").read_bytes())
            settings = load_bot_settings(path)
            self.assertEqual(list(settings["template_name_map"]), ["fr"])
            self.assertIn("Article", settings["citation_templates"]["fr"])
            self.assertEqual(settings["template_field_names"]["fr"]["pmid"], "pmid")
            self.assertIn("Retraction Watch", settings["summary_map"]["fr"])

    def test_invalid_or_missing_profile(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "bot_settings.yml"
            for value in ("fr", "[../en]", "[false]"):
                with self.subTest(value=value), self.assertRaises(ValueError):
                    path.write_text(f"enabled_wikis: {value}\n", encoding="utf-8")
                    load_bot_settings(path)
            path.write_text("enabled_wikis: [fr]\n", encoding="utf-8")
            with self.assertRaises(FileNotFoundError):
                load_bot_settings(path)

    def test_reject_malformed_profiles_before_editing(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "bot_settings.yml"
            path.write_text("enabled_wikis: [fr]\n", encoding="utf-8")
            profile = path.parent / "config/wikis/fr.yml"
            profile.parent.mkdir(parents=True)
            valid = (ROOT / "config/wikis/fr.yml").read_text(encoding="utf-8")
            for bad in (
                "",
                valid.replace("  erratum:", "  extra: null\n  erratum:"),
                valid.replace("  erratum:", "  typo:"),
                valid.replace("Rétracté", "null"),
                valid.replace("pmid: pmid", "pmid: false"),
                valid.replace("summary_map:", "missing:"),
                valid.replace("- Article", "- null"),
                valid.replace("retracted: Rétracté", 'retracted: " Rétracté "'),
                valid.replace("erratum: Erratum", "erratum: rétracté"),
                valid.replace("pmid: pmid", "pmid: doi"),
                valid.replace("doi: doi", 'doi: "doi "'),
                valid.replace("- Article", '- "Article "'),
            ):
                with self.subTest(profile=bad), self.assertRaises(ValueError):
                    profile.write_text(bad, encoding="utf-8")
                    load_bot_settings(path)

    def test_duplicate_yaml_key_is_rejected(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "bot_settings.yml"
            path.write_text(
                "enabled_wikis: [en]\nenabled_wikis: [fr]\n", encoding="utf-8"
            )
            with self.assertRaises(yaml.constructor.ConstructorError):
                load_bot_settings(path)
            path.write_text("tag: !!python/tuple [en, fr]\n", encoding="utf-8")
            with self.assertRaises(yaml.constructor.ConstructorError):
                load_yaml(path)

    def test_duplicate_or_missing_wiki_selection(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "bot_settings.yml"
            path.write_text("enabled_wikis: [fr, fr]\n", encoding="utf-8")
            directory = path.parent / "config" / "wikis"
            directory.mkdir(parents=True)
            (directory / "fr.yml").write_bytes(
                (ROOT / "config/wikis/fr.yml").read_bytes()
            )
            with self.assertRaisesRegex(ValueError, "Duplicate enabled wiki"):
                load_bot_settings(path)
            path.write_text("db: {}\n", encoding="utf-8")
            with self.assertRaises(ValueError):
                load_bot_settings(path)
            path.write_text("enabled_wikis: []\n", encoding="utf-8")
            self.assertEqual(load_bot_settings(path)["template_name_map"], {})
