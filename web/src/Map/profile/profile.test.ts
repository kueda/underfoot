import { describe, expect, it } from 'vitest';

import { type TestFeature, tileSource } from '../../test/vectorTiles';
import { type LngLat, type ProfileLine, lineLength, pointAlong, toWorld } from './line';
import { elevationAt, faultNear, readProfile, unitAt } from './profile';

// About 1.8 km from west to east
const LINE: ProfileLine = [[-122.2, 37.8], [-122.18, 37.8]];
const LENGTH = lineLength(LINE);
const SOUTH = 37.79;
const NORTH = 37.81;

// Goes north across LINE at a fraction of the way along it
function across(fraction: number): LngLat[] {
  const [lng] = pointAlong(LINE, fraction);
  return [[lng, SOUTH], [lng, NORTH]];
}

function contour(fraction: number, elevation: number): TestFeature {
  return { type: 'line', points: across(fraction), properties: { elevation } };
}

function fault(fraction: number, properties: TestFeature['properties'] = {}): TestFeature {
  return { type: 'line', points: across(fraction), properties };
}

function unit(id: string, start: number, end: number, lithology = 'shale'): TestFeature {
  return {
    type: 'polygon',
    points: [...across(start), ...across(end).reverse()],
    properties: { id, lithology },
  };
}

const CONTOURS = tileSource({ contours: [contour(0, 100), contour(1, 200)] }, 12);
const ROCKS = tileSource({ rock_units: [unit('1', -0.5, 0.25), unit('2', 0.25, 1.5, 'tuff')] });

describe('readProfile', () => {
  it('finds the units along the line, joining the parts from different tiles', async () => {
    const { length, units } = await readProfile({ contours: CONTOURS, rocks: ROCKS }, LINE);
    // Otherwise this isn't testing whether it joins them
    expect(ROCKS.getZxy.mock.calls.length).toBeGreaterThan(1);
    expect(length).toBeCloseTo(LENGTH);
    expect(units.map(({ id, lithology }) => [id, lithology])).toEqual([[1, 'shale'], [2, 'tuff']]);
    expect(units[0].start).toBe(0);
    expect(units[0].end / LENGTH).toBeCloseTo(0.25, 2);
    expect(units[1].start / LENGTH).toBeCloseTo(0.25, 2);
    expect(units[1].end).toBeCloseTo(LENGTH);
  });

  it('leaves gaps where there are no units', async () => {
    const rocks = tileSource({ rock_units: [unit('1', -0.5, 0.25), unit('2', 0.5, 1.5)] });
    const profile = await readProfile({ contours: CONTOURS, rocks }, LINE);
    expect(unitAt(profile, LENGTH * 0.2)?.id).toBe(1);
    expect(unitAt(profile, LENGTH * 0.4)).toBeUndefined();
    expect(unitAt(profile, LENGTH * 0.6)?.id).toBe(2);
  });

  it('counts a fault once when it is in more than one tile', async () => {
    const structures = tileSource({
      faults: [fault(0.7, { type: 'thrust', dip_side: 'right' }), fault(0.3), fault(1.2)],
    });
    const { faults } = await readProfile({ contours: CONTOURS, rocks: ROCKS, structures }, LINE);
    expect(structures.getZxy.mock.calls.length).toBeGreaterThan(1);
    expect(faults).toHaveLength(2);
    expect(faults[0].distance / LENGTH).toBeCloseTo(0.3, 2);
    expect(faults[1].distance / LENGTH).toBeCloseTo(0.7, 2);
    expect(faults[1].properties).toEqual({ type: 'thrust', dip_side: 'right' });
  });

  it('has no faults for packs without structures or faults', async () => {
    const structures = tileSource({ folds: [fault(0.5)] });
    expect((await readProfile({ contours: CONTOURS, rocks: ROCKS }, LINE)).faults).toEqual([]);
    expect((await readProfile({ contours: CONTOURS, rocks: ROCKS, structures }, LINE)).faults)
      .toEqual([]);
  });

  it('gets elevations from contours, including ones past the ends of the line', async () => {
    const contours = tileSource({ contours: [contour(-0.5, 100), contour(1.5, 200)] }, 12);
    const profile = await readProfile({ contours, rocks: ROCKS }, LINE);
    expect(elevationAt(profile, 0)).toBeCloseTo(125, 0);
    expect(elevationAt(profile, LENGTH / 2)).toBeCloseTo(150, 0);
    expect(elevationAt(profile, LENGTH)).toBeCloseTo(175, 0);
  });

  it('uses the closest contour when none cross the line', async () => {
    const parallel = (lat: number, elevation: number): TestFeature => (
      { type: 'line', points: [[-122.3, lat], [-122.19, lat], [-122.1, lat]], properties: { elevation } }
    );
    const contours = tileSource({ contours: [parallel(37.803, 25), parallel(37.807, 50)] }, 12);
    expect(elevationAt(await readProfile({ contours, rocks: ROCKS }, LINE), 0)).toBe(25);
  });

  it('does not have more elevations for longer lines, which can be any length', async () => {
    const sources = { contours: CONTOURS, rocks: ROCKS };
    const short = await readProfile(sources, LINE);
    const long = await readProfile(sources, [LINE[0], pointAlong(LINE, 100)]);
    expect(long.elevations).toHaveLength(short.elevations!.length);
  });

  it('has no elevations where there are no contours', async () => {
    const profile = await readProfile({ contours: tileSource({}, 12), rocks: ROCKS }, LINE);
    expect(elevationAt(profile, 0)).toBeUndefined();
    expect(profile.units).toHaveLength(2);
  });

  it('follows a line with bends', async () => {
    // East to 60% of the way along LINE, then back to 20%
    const line = [LINE[0], pointAlong(LINE, 0.6), pointAlong(LINE, 0.2)];
    const structures = tileSource({ faults: [fault(0.5)] });
    const profile = await readProfile({ contours: CONTOURS, rocks: ROCKS, structures }, line);
    expect(profile.length).toBeCloseTo(LENGTH);
    expect(profile.units.map(({ id }) => id)).toEqual([1, 2, 1]);
    expect(profile.units.map(({ end }) => end / LENGTH)).toEqual([
      expect.closeTo(0.25, 2), expect.closeTo(0.95, 2), expect.closeTo(1, 2),
    ]);
    expect(profile.faults.map(({ distance }) => distance / LENGTH)).toEqual([
      expect.closeTo(0.5, 2), expect.closeTo(0.7, 2),
    ]);
  });

  it('has dips near a straight line, but not one with bends', async () => {
    const structures = tileSource({
      dips: [{
        type: 'point',
        points: [pointAlong(LINE, 0.3)],
        properties: { type: 'bedding', strike: 0, dip: 30 },
      }],
    });
    const sources = { contours: CONTOURS, rocks: ROCKS, structures };
    const { dips } = await readProfile(sources, LINE);
    expect(dips).toHaveLength(1);
    expect(dips[0].distance / LENGTH).toBeCloseTo(0.3, 2);
    const bent = [LINE[0], pointAlong(LINE, 0.6), [-122.18, 37.801] as LngLat];
    expect((await readProfile(sources, bent)).dips).toEqual([]);
    expect((await readProfile({ contours: CONTOURS, rocks: ROCKS }, LINE)).dips).toEqual([]);
  });

  it('only reads each tile once, however many segments are in it', async () => {
    const rocks = tileSource({ rock_units: [unit('1', -0.5, 1.5)] });
    const line = Array.from({ length: 51 }, (_, i) => pointAlong(LINE, i / 50));
    const { units } = await readProfile({ contours: CONTOURS, rocks }, line);
    expect(units).toHaveLength(1);
    const tiles = rocks.getZxy.mock.calls.map(tile => tile.join('/'));
    expect(new Set(tiles).size).toBe(tiles.length);
  });

  it('only reads tiles the line goes through', async () => {
    const rocks = tileSource({});
    await readProfile({ contours: CONTOURS, rocks }, [[-122.2, 37.8], [-122.16, 37.83]]);
    const { x: x0, y: y0 } = toWorld([-122.2, 37.8]);
    const { x: x1, y: y1 } = toWorld([-122.16, 37.83]);
    const tilesAcross = Math.floor(x1 * 2 ** 14) - Math.floor(x0 * 2 ** 14);
    const tilesUp = Math.floor(y0 * 2 ** 14) - Math.floor(y1 * 2 ** 14);
    expect(rocks.getZxy).toHaveBeenCalledTimes(1 + tilesAcross + tilesUp);
  });

  it('handles tiles a pack does not have', async () => {
    const missing = { ...tileSource({}), getZxy: () => Promise.resolve(undefined) };
    const profile = await readProfile({ contours: missing, rocks: missing }, LINE);
    expect(profile.units).toEqual([]);
  });
});

describe('faultNear', () => {
  it('finds the closest fault within a distance', async () => {
    const structures = tileSource({ faults: [fault(0.3, { slip: 'a' }), fault(0.4, { slip: 'b' })] });
    const profile = await readProfile({ contours: CONTOURS, rocks: ROCKS, structures }, LINE);
    expect(faultNear(profile, LENGTH * 0.36, LENGTH * 0.1)?.properties.slip).toBe('b');
    expect(faultNear(profile, LENGTH * 0.8, LENGTH * 0.1)).toBeUndefined();
  });
});
