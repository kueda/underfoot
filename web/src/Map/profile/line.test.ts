import { describe, expect, it } from 'vitest';

import {
  type LngLat,
  addPoint,
  closestOnLine,
  lineAround,
  lineLength,
  movePoint,
  pointAlong,
  removePoint,
} from './line';

const OAKLAND: LngLat = [-122.2, 37.8];

describe('lineLength', () => {
  it('measures in meters on the ground', () => {
    // A hundredth of a degree of latitude is about 1112 m everywhere
    expect(lineLength([OAKLAND, [-122.2, 37.81]])).toBeCloseTo(1112, 0);
    // and of longitude is less the farther it is from the equator
    expect(lineLength([OAKLAND, [-122.19, 37.8]])).toBeCloseTo(
      1112 * Math.cos(37.8 * Math.PI / 180),
      0,
    );
  });
});

describe('a line with bends', () => {
  // About 1 km east, then 1 km north
  const corner = pointAlong(lineAround(OAKLAND, 2000), 1);
  const line = [OAKLAND, corner, pointAlong([corner, [corner[0], 37.9]], 1000 / 11120)];

  it('is as long as all of its segments', () => {
    expect(lineLength(line)).toBeCloseTo(2000, -1);
  });

  it('has points along every segment and past its ends', () => {
    const [lng, lat] = pointAlong(line, 0.25);
    expect(lat).toBeCloseTo(OAKLAND[1], 6);
    expect(lng).toBeCloseTo((OAKLAND[0] + corner[0]) / 2, 4);
    expect(pointAlong(line, 0.75)[0]).toBeCloseTo(corner[0], 6);
    expect(pointAlong(line, 0.75)[1]).toBeGreaterThan(OAKLAND[1]);
    expect(pointAlong(line, -0.1)[0]).toBeLessThan(OAKLAND[0]);
    expect(pointAlong(line, 1.1)[1]).toBeGreaterThan(line[2][1]);
  });
});

describe('lineAround', () => {
  it('runs from west to east through the center', () => {
    const line = lineAround(OAKLAND, 2000);
    expect(lineLength(line)).toBeCloseTo(2000, 3);
    expect(line[0][0]).toBeLessThan(line[1][0]);
    const middle = pointAlong(line, 0.5);
    expect(middle[0]).toBeCloseTo(OAKLAND[0], 9);
    expect(middle[1]).toBeCloseTo(OAKLAND[1], 9);
  });
});

describe('movePoint', () => {
  const points = [...lineAround(OAKLAND, 2000), [-122.2, 37.82] as LngLat];

  it('moves one point and leaves the others', () => {
    const to: LngLat = [-122.21, 37.81];
    expect(movePoint(points, 1, to)).toEqual([points[0], to, points[2]]);
    expect(movePoint(points, 2, to)).toEqual([points[0], points[1], to]);
  });

  it('does not let a point meet the ones next to it', () => {
    expect(movePoint(points, 1, points[0])).toBe(points);
    expect(movePoint(points, 1, points[2])).toBe(points);
  });

  it('can end a loop where it started', () => {
    expect(movePoint(points, 2, points[0])[2]).toEqual(points[0]);
  });
});

describe('closestOnLine', () => {
  const line: LngLat[] = [[-122.2, 37.8], [-122.19, 37.8], [-122.19, 37.81]];

  it('finds the closest spot and which segment it is on', () => {
    const first = closestOnLine(line, [-122.195, 37.801]);
    expect(first.segmentIndex).toBe(0);
    expect(first.point[0]).toBeCloseTo(-122.195, 6);
    expect(first.point[1]).toBeCloseTo(37.8, 6);
    const second = closestOnLine(line, [-122.18, 37.805]);
    expect(second.segmentIndex).toBe(1);
    expect(second.point[0]).toBeCloseTo(-122.19, 6);
  });

  it('does not go past the ends', () => {
    expect(closestOnLine(line, [-122.3, 37.7]).point[0]).toBeCloseTo(-122.2, 6);
  });

  it('measures the distance as a fraction of the width of the world', () => {
    expect(closestOnLine(line, [-122.18, 37.81]).distance).toBeCloseTo(0.01 / 360, 9);
  });
});

describe('addPoint', () => {
  const A: LngLat = [0, 0];
  const B: LngLat = [1, 0];
  const C: LngLat = [2, 0];
  const NEW: LngLat = [0.5, 0];
  // Goes through B at the fourth point of the line
  const route = { line: [A, A, A, B, C], stops: [0, 3, 4] };

  it('goes between the points on either side of it along the route', () => {
    expect(addPoint([A, B, C], route, { segmentIndex: 2, point: NEW })).toEqual([A, NEW, B, C]);
    expect(addPoint([A, B, C], route, { segmentIndex: 3, point: NEW })).toEqual([A, B, NEW, C]);
  });
});

describe('removePoint', () => {
  const [A, B] = lineAround(OAKLAND, 2000);
  const C: LngLat = [-122.2, 37.82];

  it('leaves the other points', () => {
    expect(removePoint([A, C, B], 1)).toEqual([A, B]);
  });

  it('ends at the removed point if a loop would have no length without it', () => {
    expect(removePoint([A, C, A], 1)).toEqual([A, C]);
    expect(removePoint([A, B, C, A], 1)).toEqual([A, C, A]);
  });
});
