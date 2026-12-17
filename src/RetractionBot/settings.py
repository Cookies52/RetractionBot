"""Read shared settings and the explicitly selected Wikipedia profiles."""

import re
from pathlib import Path

import yaml


class UniqueKeyLoader(yaml.SafeLoader):
    """Reject mappings with duplicate keys instead of silently taking the last."""

    def construct_mapping(self, node, deep=False):
        mapping = super().construct_mapping(node, deep=deep)
        if len(mapping) != len(node.value):
            raise yaml.constructor.ConstructorError(
                None, None, "Duplicate YAML mapping key", node.start_mark
            )
        return mapping


def load_yaml(path=Path("bot_settings.yml")):
    with Path(path).open(encoding="utf-8") as stream:
        data = yaml.load(stream, Loader=UniqueKeyLoader)
    if not isinstance(data, dict):
        raise ValueError(f"Expected a YAML mapping in {path}")
    return data


def load_bot_settings(path=Path("bot_settings.yml")):
    """Build the language-indexed maps used by the editing loop."""
    settings = load_yaml(path)
    codes = settings.get("enabled_wikis")
    if not isinstance(codes, list):
        raise ValueError("enabled_wikis must be a list of Wikipedia codes")

    directory = Path(path).parent / "config" / "wikis"
    keys = (
        "template_name_map",
        "template_field_names",
        "summary_map",
        "citation_templates",
    )
    for key in keys:
        settings[key] = {}

    for code in codes:
        if not isinstance(code, str) or not re.fullmatch(r"[a-z][a-z0-9-]*", code):
            raise ValueError(f"Invalid Wikipedia code: {code!r}")
        if code in settings["template_name_map"]:
            raise ValueError(f"Duplicate enabled wiki: {code}")
        profile = load_yaml(directory / f"{code}.yml")
        names = profile.get("template_name_map")
        fields = profile.get("template_field_names")
        citations = profile.get("citation_templates")
        # Every notice name participates in adjacent-template detection.
        if not isinstance(names, dict) or set(names) != {
            "retracted",
            "expression of concern",
            "erratum",
        }:
            raise ValueError(f"Invalid template_name_map for {code}")
        if (
            not isinstance(fields, dict)
            or not {"doi", "pmid", "intentional"} <= fields.keys()
        ):
            raise ValueError(f"Invalid template_field_names for {code}")
        if not isinstance(citations, list) or not citations:
            raise ValueError(f"Missing citation templates for {code}")
        values = [
            *names.values(),
            *fields.values(),
            profile.get("summary_map"),
            *citations,
        ]
        if not all(isinstance(value, str) and value.strip() for value in values):
            raise ValueError(f"Invalid wiki settings for {code}")
        identifiers = [*names.values(), *fields.values(), *citations]
        if any(value != value.strip() for value in identifiers):
            raise ValueError(
                f"Unexpected surrounding whitespace in settings for {code}"
            )
        if len({value.casefold() for value in names.values()}) != len(names):
            raise ValueError(f"Duplicate notice template names for {code}")
        if len({fields[key].casefold() for key in ("doi", "pmid", "intentional")}) != 3:
            raise ValueError(f"Duplicate identifier or intentional field for {code}")
        for key in keys:
            settings[key][code] = profile[key]
    return settings
