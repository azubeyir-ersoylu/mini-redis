import pytest

from miniredis.glob import glob_match


@pytest.mark.parametrize(
    "pattern, string, expected",
    [
        (b"*", b"", True),
        (b"*", b"anything", True),
        (b"h*llo", b"hllo", True),
        (b"h*llo", b"heeeello", True),
        (b"h*llo", b"hello!", False),
        (b"*o", b"hello", True),
        (b"h*", b"", False),
        (b"a**b", b"axyzb", True),
        (b"h?llo", b"hello", True),
        (b"h?llo", b"hllo", False),
        (b"h[ae]llo", b"hello", True),
        (b"h[ae]llo", b"hallo", True),
        (b"h[ae]llo", b"hillo", False),
        (b"h[^e]llo", b"hallo", True),
        (b"h[^e]llo", b"hello", False),
        (b"h[a-b]llo", b"hbllo", True),
        (b"h[a-b]llo", b"hcllo", False),
        (b"h[z-a]llo", b"hmllo", True),  # reversed range
        (b"[0-9]*", b"7up", True),
        (b"h\\*llo", b"h*llo", True),
        (b"h\\*llo", b"hello", False),
        (b"h\\?", b"h?", True),
        (b"[\\]]", b"]", True),
        (b"[\\-]", b"-", True),
        # Redis quirk kept on purpose: in "[a-]" the "-]" is read as the range
        # a..']' (and the class is then unterminated), so "-" does not match.
        (b"[a-]", b"-", False),
        (b"[a-]", b"_", True),
        (b"[abc", b"c", True),  # unterminated class ends at pattern end
        (b"[abc", b"cd", False),
        (b"user:*:name", b"user:42:name", True),
        (b"user:*:name", b"user:42:email", False),
        (b"abc", b"ABC", False),  # case-sensitive
    ],
)
def test_glob(pattern, string, expected):
    assert glob_match(pattern, string) is expected


def test_binary_and_utf8():
    assert glob_match(b"\x00*\xff", b"\x00abc\xff")
    assert glob_match("Z?beyir".encode(), "Zübeyir".encode()) is False  # ü is 2 bytes
    assert glob_match("Z??beyir".encode(), "Zübeyir".encode())
    assert glob_match("*ü*".encode(), "Zübeyir".encode())


def test_differs_from_fnmatch():
    # fnmatch uses [!x] for negation; Redis treats '!' as a literal.
    assert glob_match(b"[!a]", b"!")
    assert not glob_match(b"[!a]", b"b")


def test_pathological_pattern_is_fast():
    pattern = b"a*" * 30 + b"b"
    string = b"a" * 60
    assert glob_match(pattern, string) is False  # returns quickly
