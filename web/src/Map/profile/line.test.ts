import { describe, expect, it } from 'vitest';

import {
  type LngLat,
  MAX_LENGTH,
  type ProfileLine,
  lineAround,
  lineLength,
  moveEnd,
  pointAlong,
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

describe('moveEnd', () => {
  const line: ProfileLine = lineAround(OAKLAND, 2000);

  it('moves one end and leaves the other', () => {
    const to: LngLat = [-122.21, 37.81];
    expect(moveEnd(line, 0, to)).toEqual([to, line[1]]);
    expect(moveEnd(line, 1, to)).toEqual([line[0], to]);
  });

  it('stops at the maximum length in the direction it was dragged', () => {
    const [start, end] = moveEnd(line, 1, [-122.2, 38.8]);
    expect(start).toEqual(line[0]);
    expect(lineLength([start, end])).toBeCloseTo(MAX_LENGTH, -1);
    expect(end[1]).toBeGreaterThan(start[1]);
  });

  it('does not let the ends meet', () => {
    expect(moveEnd(line, 1, line[0])).toBe(line);
  });
});
