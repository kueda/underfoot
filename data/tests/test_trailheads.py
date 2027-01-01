"""Tests for trailheads.py"""

from trailheads import ways_out


def row(way, point, distance, on_trail=False, on_road=False):
    """A point of a service road, with how far along the road it is"""
    return (way, point, distance, on_trail, on_road)


# Like the staging area at Sibley Volcanic (issue #158): a trail starts at a
# parking aisle, which connects to a driveway, which connects to the road
PARKING_LOT = [
    row("aisle", 1, 0, on_trail=True),
    row("aisle", 2, 30),
    row("driveway", 2, 0),
    row("driveway", 3, 20, on_road=True),
]


def test_ways_out_follows_service_roads_from_a_trail_to_a_road():
    assert ways_out(PARKING_LOT) == {"aisle", "driveway"}


def test_ways_out_takes_the_shortest_way():
    long_way = [
        row("loop", 1, 0, on_trail=True),
        row("loop", 4, 500, on_road=True),
    ]
    assert ways_out(long_way + PARKING_LOT) == {"aisle", "driveway"}


def test_ways_out_leaves_out_service_roads_that_do_not_lead_to_a_trail():
    other_aisle = [row("other aisle", 2, 0), row("other aisle", 5, 30)]
    assert ways_out(PARKING_LOT + other_aisle) == {"aisle", "driveway"}


def test_ways_out_leaves_out_service_roads_that_do_not_lead_to_a_road():
    assert ways_out([row("aisle", 1, 0, on_trail=True), row("aisle", 2, 30)]) == set()


def test_ways_out_does_not_need_any_if_the_trail_is_on_a_road():
    assert ways_out([
        row("driveway", 1, 0, on_trail=True, on_road=True),
        row("driveway", 2, 30, on_road=True)
    ]) == set()


def test_ways_out_does_not_connect_pieces_of_different_ways():
    # These are next to each other in the list, but don't have a point in common
    assert ways_out([
        row("a", 1, 0, on_trail=True), row("a", 2, 10),
        row("b", 3, 0), row("b", 4, 10, on_road=True),
    ]) == set()
