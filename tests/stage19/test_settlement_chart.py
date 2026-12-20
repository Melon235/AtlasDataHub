from xml.etree import ElementTree

import pytest

from scripts.settlement_chart import DIRECTORY, chart


@pytest.mark.parametrize(("english", "suffix"), [(False, ""), (True, ".en")])
def test_settlement_figure_matches_the_verified_trials(english: bool, suffix: str) -> None:
    published = (DIRECTORY / f"settlement-mixed{suffix}.svg").read_text(encoding="utf-8")
    assert chart(english) == published
    elements = ElementTree.fromstring(published).iter()
    assert all(
        e.tag.split("}")[-1] in {"svg", "title", "desc", "rect", "path", "text"} for e in elements
    )
