"""Finds the service roads that connect trails to roads

Trails often start at a parking lot, which OSM maps as service roads: a trail
might connect to a parking aisle that connects to a driveway that connects to the
road. Without those, there's no way to get from the road to the trail. There are
far too many service roads to include them all, so this finds the shortest way
along them to a road from every place one connects to a trail.
"""

from collections import defaultdict
from heapq import heapify, heappop, heappush
from itertools import groupby, pairwise


def ways_out(points):
    """Find the service roads on the shortest ways from trails to roads

    points: iterable of tuples, one for each point where a service road meets other
      ways, grouped by service road and in order along it, of
        way: which service road, which must be unique to each continuous line
        point: identifies the point, so ways with a point in common connect there
        distance: how far along the service road the point is
        on_trail: whether a trail has this point
        on_road: whether a road has this point

    Returns the set of service roads
    """
    neighbors = defaultdict(list)
    trail_points = set()
    road_points = set()
    for way, way_points in groupby(points, key=lambda row: row[0]):
        way_points = list(way_points)
        for _, point, _, on_trail, on_road in way_points:
            if on_trail:
                trail_points.add(point)
            if on_road:
                road_points.add(point)
        for (_, start, start_distance, *_), (_, end, end_distance, *_) in pairwise(way_points):
            length = end_distance - start_distance
            neighbors[start].append((end, length, way))
            neighbors[end].append((start, length, way))

    # Search outward from every road at once, so this finds the closest road to
    # each point and the next step on the way there
    distances = {point: 0 for point in road_points}
    steps = {}
    queue = [(0, point) for point in road_points]
    heapify(queue)
    while queue:
        distance, point = heappop(queue)
        if distance > distances[point]:
            continue
        for neighbor, length, way in neighbors[point]:
            if distance + length < distances.get(neighbor, float("inf")):
                distances[neighbor] = distance + length
                steps[neighbor] = (way, point)
                heappush(queue, (distance + length, neighbor))

    ways = set()
    followed = set()
    for point in trail_points:
        while point in steps and point not in followed:
            followed.add(point)
            way, point = steps[point]
            ways.add(way)
    return ways
