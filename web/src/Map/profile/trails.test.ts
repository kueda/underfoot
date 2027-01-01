import { describe, expect, it } from 'vitest';

import { type TestFeature, tileSource } from '../../test/vectorTiles';
import { type LngLat, type Route, lineLength } from './line';
import { TrailNetwork } from './trails';

const LNG = -122.2;
const LAT = 37.8;
// About 88 m and 111 m
const STEP = 0.001;

// A point a number of steps east and north of a corner
function at(east: number, north: number): LngLat {
  return [LNG + east * STEP, LAT + north * STEP];
}

let nextId = 1;
function way(points: LngLat[], highway = 'path'): TestFeature {
  nextId += 1;
  return { type: 'line', points, properties: { id: nextId, highway } };
}

function network(ways: TestFeature[]) {
  const source = tileSource({ underfoot_ways: ways }, 13);
  return { source, trails: new TrailNetwork(source) };
}

function expectRoute(route: Route | undefined, points: LngLat[]) {
  expect(route?.line).toHaveLength(points.length);
  route?.line.forEach(([lng, lat], i) => {
    expect(lng).toBeCloseTo(points[i][0], 4);
    expect(lat).toBeCloseTo(points[i][1], 4);
  });
}

describe('TrailNetwork', () => {
  it('follows connected ways from the closest point on one to the closest on another', async () => {
    const { trails } = network([
      way([at(0, 0), at(5, 0), at(10, 0)]),
      way([at(5, 0), at(5, 5), at(8, 8)]),
    ]);
    expectRoute(
      await trails.route([at(2, 0.3), at(5.2, 3)]),
      [at(2, 0), at(5, 0), at(5, 3)],
    );
  });

  it('goes along part of a single way, in either direction', async () => {
    const { trails } = network([way([at(0, 0), at(10, 0)])]);
    expectRoute(await trails.route([at(2, 0), at(7, 0)]), [at(2, 0), at(7, 0)]);
    expectRoute(await trails.route([at(7, 0), at(2, 0)]), [at(7, 0), at(2, 0)]);
  });

  it('takes the shortest way around', async () => {
    const { trails } = network([
      way([at(0, 0), at(0, 2), at(10, 2), at(10, 0)]),
      way([at(0, 0), at(0, -9), at(10, -9), at(10, 0)]),
    ]);
    expectRoute(
      await trails.route([at(0, 0), at(10, 0)]),
      [at(0, 0), at(0, 2), at(10, 2), at(10, 0)],
    );
  });

  it('prefers a trail to a road that is a little shorter, but not a much shorter one', async () => {
    const road = way([at(0, 0), at(10, 0)], 'secondary');
    const { trails } = network([road, way([at(0, 0), at(5, 2), at(10, 0)])]);
    expect((await trails.route([at(0, 0), at(10, 0)]))?.line).toHaveLength(3);
    const { trails: longWayAround } = network([road, way([at(0, 0), at(5, 40), at(10, 0)])]);
    expect((await longWayAround.route([at(0, 0), at(10, 0)]))?.line).toHaveLength(2);
  });

  it('stays off of freeways', async () => {
    const { trails } = network([way([at(0, 0), at(10, 0)], 'motorway')]);
    expect(await trails.route([at(0, 0), at(10, 0)])).toBeUndefined();
  });

  it('does not connect ways that cross without a point in common, like at a bridge', async () => {
    const { trails } = network([
      way([at(0, 5), at(10, 5)]),
      way([at(5, 0), at(5, 10)]),
    ]);
    expect(await trails.route([at(0, 5), at(5, 10)])).toBeUndefined();
  });

  it('follows a way across tiles without any points near their edges', async () => {
    // Tiles are about 44 steps across
    const { source, trails } = network([way([at(0, 0), at(70, 31)])]);
    const ends = [at(0, 0), at(70, 31)];
    const route = await trails.route(ends);
    expect(source.getZxy.mock.calls.length).toBeGreaterThan(1);
    expect(lineLength(route!.line) / lineLength(ends)).toBeCloseTo(1, 3);
  });

  it('goes through points in between', async () => {
    const { trails } = network([way([at(0, 0), at(5, 0), at(10, 0)]), way([at(5, 0), at(5, 5)])]);
    const route = await trails.route([at(0, 0), at(5, 5), at(10, 0)]);
    expectRoute(route, [at(0, 0), at(5, 0), at(5, 5), at(5, 0), at(10, 0)]);
    expect(route?.stops).toEqual([0, 2, 4]);
  });

  it('can make a loop', async () => {
    const { trails } = network([way([at(0, 0), at(5, 5), at(10, 0), at(0, 0)])]);
    const route = await trails.route([at(0, 0), at(5, 5), at(10, 0), at(0, 0)]);
    expectRoute(route, [at(0, 0), at(5, 5), at(10, 0), at(0, 0)]);
    expect(route?.stops).toEqual([0, 1, 2, 3]);
  });

  it('does not read a tile again for another route', async () => {
    const { source, trails } = network([way([at(0, 0), at(10, 0)])]);
    await trails.route([at(0, 0), at(5, 0)]);
    const count = source.getZxy.mock.calls.length;
    await trails.route([at(0, 0), at(6, 0)]);
    expect(source.getZxy).toHaveBeenCalledTimes(count);
  });

  it('finds no route without any ways, or between points that are too far apart', async () => {
    expect(await network([]).trails.route([at(0, 0), at(5, 0)])).toBeUndefined();
    const { source, trails } = network([way([at(0, 0), at(5, 0)])]);
    expect(await trails.route([at(0, 0), [-80, 45]])).toBeUndefined();
    expect(source.getZxy).not.toHaveBeenCalled();
  });
});
