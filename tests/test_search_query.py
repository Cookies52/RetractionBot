import pytest

from src.RetractionBot.search import search_query


@pytest.mark.parametrize(
    "pair, expected",
    [
        ((b"10.1234/A", b""), '"10.1234/a"'),
        ((b"10.1234/A", b"0"), '"10.1234/a"'),
        (
            (b"10.1061/(ASCE)EM.1943-7889.0001310", b""),
            '"10.1061/(asce)em.1943-7889.0001310"',
        ),
        ((b"unavailable", b"1234"), '"1234"'),
        ((b"", b""), ""),
        ((None, None), ""),
        ((" 10.1234/AbC ", " 123 "), '"10.1234/abc" OR "123"'),
        (('10.1234/bad"quote', "１２３"), ""),
        (("0", "000"), ""),
        ((b"10.1234/A(1):b", b"1234"), '"10.1234/a(1):b" OR "1234"'),
    ],
)
def test_search_query(pair, expected):
    assert search_query(pair) == expected
