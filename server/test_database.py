import pytest

import database
from database import Analysis, parse_z_spec, select_z_planes


# --- parse_z_spec -------------------------------------------------------------

@pytest.mark.parametrize("spec", ["all", "ALL", " All "])
def test_parse_z_spec_all_means_every_plane(spec):
    assert parse_z_spec(spec) is None


@pytest.mark.parametrize("spec, expected", [
    ("3", [(3, 3)]),
    ("2-5,7", [(2, 5), (7, 7)]),
    ("5-2", [(2, 5)]),              # reversed range
    (" 0 - 2 , 9 ", [(0, 2), (9, 9)]),
    ("-1", [(-1, -1)]),             # single negative value, as before
    ("1,,2", [(1, 1), (2, 2)]),     # empty elements are skipped
    (4, [(4, 4)]),                  # non-string meta value
])
def test_parse_z_spec_values_and_ranges(spec, expected):
    assert parse_z_spec(spec) == expected


@pytest.mark.parametrize("spec", ["abc", "1-2-3", "middle", "1;2", "", ","])
def test_parse_z_spec_rejects_malformed(spec):
    with pytest.raises(ValueError):
        parse_z_spec(spec)


# --- select_z_planes ----------------------------------------------------------

def test_select_all_returns_every_available_plane_sorted():
    assert select_z_planes("all", [3, 0, 2, 1, 2]) == [0, 1, 2, 3]


def test_select_clips_out_of_bounds_range():
    assert select_z_planes("0-100", [0, 1, 2, 3, 4]) == [0, 1, 2, 3, 4]
    assert select_z_planes("3-8,20", [0, 1, 2, 3, 4]) == [3, 4]


def test_select_huge_range_is_not_expanded():
    # Would build a billion-element list if ranges were expanded.
    assert select_z_planes("0-1000000000", [5, 6]) == [5, 6]


def test_select_fully_out_of_bounds_is_empty():
    assert select_z_planes("7-9", [0, 1, 2]) == []


def test_select_with_no_images_is_empty():
    assert select_z_planes("all", []) == []


# --- Analysis.z_filter ----------------------------------------------------------

class FakeDb:
    def __init__(self, planes):
        self.planes = planes
        self.z_plane_calls = 0

    def get_z_planes(self, acq_id):
        self.z_plane_calls += 1
        return list(self.planes)

    def get_middle_z_plane(self, acq_id):
        return self.planes[(len(self.planes) - 1) // 2] if self.planes else None


@pytest.fixture
def fake_db(monkeypatch):
    db = FakeDb([0, 1, 2, 3, 4])
    monkeypatch.setattr(database.Database, "get_instance", classmethod(lambda cls: db))
    return db


def make_analysis(z=None):
    meta = {} if z is None else {"z": z}
    return Analysis({"sub_id": 1, "plate_acquisition_id": 42, "meta": meta})


def test_z_filter_default_is_middle_plane(fake_db):
    assert make_analysis().z_filter() == [2]


def test_z_filter_empty_string_is_middle_plane(fake_db):
    assert make_analysis("  ").z_filter() == [2]


def test_z_filter_all(fake_db):
    assert make_analysis("all").z_filter() == [0, 1, 2, 3, 4]


def test_z_filter_clips_range(fake_db):
    assert make_analysis("3-50").z_filter() == [3, 4]


def test_z_filter_no_match_raises_instead_of_returning_empty(fake_db):
    # An empty list would mean "no z filter" (all planes) in get_images.
    with pytest.raises(ValueError, match="matches none of the z planes"):
        make_analysis("10-20").z_filter()


def test_z_filter_no_images_raises(monkeypatch):
    db = FakeDb([])
    monkeypatch.setattr(database.Database, "get_instance", classmethod(lambda cls: db))
    with pytest.raises(ValueError, match="no images yet"):
        make_analysis("all").z_filter()


def test_z_filter_malformed_fails_before_db_query(fake_db):
    with pytest.raises(ValueError, match="Invalid z filter"):
        make_analysis("middle").z_filter()
    assert fake_db.z_plane_calls == 0
