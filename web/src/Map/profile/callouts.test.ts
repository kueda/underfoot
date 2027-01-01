import { describe, expect, it } from 'vitest';

import { CALLOUT_SPACING, placeCallouts } from './callouts';

const flat = () => 100;

describe('placeCallouts', () => {
  it('puts callouts right above spots that are far apart', () => {
    const callouts = placeCallouts([{ x: 50, width: 80 }, { x: 200, width: 80 }], 0, 300, flat);
    expect(callouts.map(callout => callout?.x)).toEqual([50, 200]);
    expect(callouts[0]!.y).toBeLessThan(100);
  });

  it('spreads out callouts that would overlap, keeping their order', () => {
    const spots = [{ x: 100, width: 4 }, { x: 104, width: 4 }, { x: 108, width: 4 }];
    expect(placeCallouts(spots, 0, 300, flat).map(callout => callout?.x))
      .toEqual([104 - CALLOUT_SPACING, 104, 104 + CALLOUT_SPACING]);
  });

  it('stays between the ends', () => {
    const spots = [{ x: 1, width: 2 }, { x: 3, width: 2 }, { x: 299, width: 2 }];
    expect(placeCallouts(spots, 0, 290, flat).map(callout => callout?.x))
      .toEqual([0, CALLOUT_SPACING, 290]);
  });

  it('lines up neighbors above the highest ground under any of them', () => {
    // Uphill to the right
    const highestY = (_from: number, to: number) => 200 - to;
    const [first, second, alone] = placeCallouts(
      [{ x: 50, width: 4 }, { x: 54, width: 4 }, { x: 150, width: 4 }], 0, 300, highestY,
    );
    expect(first!.y).toBe(second!.y);
    expect(alone!.y).toBeLessThan(second!.y);
  });

  it('leaves out the narrowest if there is not room for all of them', () => {
    const spots = [{ x: 5, width: 10 }, { x: 11, width: 2 }, { x: 20, width: 16 }];
    const callouts = placeCallouts(spots, 0, CALLOUT_SPACING, flat);
    expect(callouts.map(callout => callout !== undefined)).toEqual([true, false, true]);
  });
});
