import { describe, expect, it } from 'vitest';

import { type TestFeature, tileSource } from '../../test/vectorTiles';
import { readDips } from './dips';
import { type LngLat, type Segment, lineLength, pointAlong } from './line';

// About 1.8 km from west to east
const LINE: Segment = [[-122.2, 37.8], [-122.18, 37.8]];
const LENGTH = lineLength(LINE);
// About 100 m
const NEARBY = 0.0009;

function dip(
  fraction: number,
  properties: TestFeature['properties'],
  north = NEARBY,
): TestFeature {
  const [lng, lat] = pointAlong(LINE, fraction);
  return {
    type: 'point',
    points: [[lng, lat + north]],
    properties: { type: 'bedding', strike: 0, dip: 30, ...properties },
  };
}

async function readAngles(...dips: TestFeature[]) {
  const found = await readDips(tileSource({ dips }, 12), LINE);
  return found.map(({ angle }) => angle * 180 / Math.PI);
}

describe('readDips', () => {
  it('slopes down to the right of strike', async () => {
    // North, so down to the east, and south, so down to the west
    expect(await readAngles(dip(0.2, { strike: 0 }), dip(0.4, { strike: 180 })))
      .toEqual([expect.closeTo(-30, 1), expect.closeTo(30, 1)]);
  });

  it('is less steep along a line that is closer to the direction of strike', async () => {
    const [diagonal, parallel] = await readAngles(
      dip(0.2, { strike: 45, dip: 45 }),
      dip(0.4, { strike: 90, dip: 45 }),
    );
    // tan(apparent) = tan(dip) * sin(angle between the line and strike)
    expect(diagonal).toBeCloseTo(-Math.atan(Math.SQRT1_2) * 180 / Math.PI, 1);
    expect(parallel).toBeCloseTo(0, 1);
  });

  it('leaves out vertical layers parallel to the line, which do not slope along it', async () => {
    expect(await readAngles(dip(0.2, { strike: 90, dip: 90 }), dip(0.4, { strike: 0, dip: 90 })))
      .toEqual([expect.closeTo(-90, 1)]);
  });

  it('gets the closest spot on the line and how far it is', async () => {
    const [found] = await readDips(tileSource({ dips: [dip(0.25, {})] }, 12), LINE);
    expect(found.distance / LENGTH).toBeCloseTo(0.25, 2);
    expect(found.offset).toBeGreaterThan(90);
    expect(found.offset).toBeLessThan(110);
  });

  it('finds each one once, even in tiles the line does not go through', async () => {
    const structures = tileSource({ dips: [dip(0.5, {})] }, 15);
    expect(await readDips(structures, LINE)).toHaveLength(1);
    expect(structures.getZxy.mock.calls.length).toBeGreaterThan(4);
  });

  it('leaves out ones that are far away or past the ends', async () => {
    expect(await readAngles(dip(0.5, {}, 0.005), dip(-0.1, {}), dip(1.1, {}))).toEqual([]);
  });

  it('leaves out ones across a fault', async () => {
    const [lng, lat] = pointAlong(LINE, 0.5);
    const points: LngLat[] = [[lng - 0.002, lat + NEARBY / 2], [lng + 0.002, lat + NEARBY / 2]];
    const structures = tileSource({
      dips: [dip(0.5, {}), dip(0.5, { dip: 60 }, -NEARBY)],
      faults: [{ type: 'line', points }],
    }, 12);
    const found = await readDips(structures, LINE);
    expect(found.map(({ angle }) => angle * 180 / Math.PI)).toEqual([expect.closeTo(-60, 1)]);
  });

  it('leaves out measurements of things other than layers', async () => {
    expect(await readAngles(dip(0.5, { type: 'joint' }), dip(0.6, { type: 'foliation' })))
      .toEqual([]);
  });
});
