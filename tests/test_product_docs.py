"""Checks docs/products/README.md against products.yaml and the method text in code.

Each documented collection links to ``README.md#<output_type>``, so every such
output type needs a ``## <output_type>`` section. Each section quotes its
product's method description verbatim, so the docs can't drift from the code.
"""

import re
from pathlib import Path

import pytest
import yaml

from backend.trend_stats import TREND_METHOD_DESCRIPTION

ROOT = Path(__file__).resolve().parents[1]
README = ROOT / "docs" / "products" / "README.md"
PRODUCTS_YAML = ROOT / "orchestration" / "config" / "products.yaml"
SOURCES_YAML = ROOT / "orchestration" / "config" / "sources.yaml"

METHOD_TEXT = {
    "ogc_waterlevel_trend": TREND_METHOD_DESCRIPTION,
}


def _products() -> list:
    return yaml.safe_load(PRODUCTS_YAML.read_text())["products"]


def _sections() -> dict:
    """Map each "## <heading>" in the README to the text under it."""
    parts = re.split(r"^## (.+)$", README.read_text(), flags=re.M)
    return {heading.strip(): body for heading, body in zip(parts[1::2], parts[2::2])}


def _documented_output_types() -> set:
    return {p["output_type"] for p in _products() if p.get("abstract")}


def test_every_linked_output_type_has_a_section():
    missing = _documented_output_types() - _sections().keys()
    assert not missing, f"README.md has no section for {sorted(missing)}"


def test_every_output_type_section_is_used():
    output_types = {p["output_type"] for p in _products()}
    section_types = {h for h in _sections() if h.startswith("ogc_")}
    assert not section_types - output_types, "README section for an unknown output type"


def test_section_lists_its_products():
    sections = _sections()
    for product in _products():
        if product.get("abstract"):
            assert f"`{product['id']}`" in sections[product["output_type"]]


@pytest.mark.parametrize("output_type", sorted(METHOD_TEXT))
def test_section_quotes_method_text_from_code(output_type):
    assert METHOD_TEXT[output_type] in _sections()[output_type]


# --- Source registry -----------------------------------------------------------

def _registry() -> list:
    return yaml.safe_load(SOURCES_YAML.read_text())["sources"]


def test_registry_has_one_entry_per_backend_source():
    from backend.config import SOURCE_DICT

    keys = [src["key"] for src in _registry()]
    assert sorted(keys) == sorted(SOURCE_DICT)


def test_registry_entries_are_complete_and_tags_unique():
    tags = []
    for src in _registry():
        assert src.get("abbreviation") and src.get("name") and src.get("tags"), src
        tags += src["tags"]
    assert len(tags) == len(set(tags))


def test_readme_sources_table_matches_the_registry():
    rows = re.findall(r"^\| `([^`]+)` \| ([^|]+) \| ([^|]+) \|$", _sections()["Sources"], flags=re.M)
    expected = [
        (tag, src["abbreviation"], src["name"]) for src in _registry() for tag in src["tags"]
    ]
    assert [tuple(cell.strip() for cell in row) for row in rows] == expected
