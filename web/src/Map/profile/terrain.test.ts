import { describe, expect, it } from 'vitest';

import { elevationFromContours } from './terrain';

describe('elevationFromContours', () => {
  it('slopes evenly between different contours', () => {
    const contours = [{ distance: 0, elevation: 100 }, { distance: 100, elevation: 125 }];
    expect(elevationFromContours(contours, 40)).toBeCloseTo(110);
  });

  it('stays level past the first and last contours', () => {
    const contours = [{ distance: 0, elevation: 100 }, { distance: 100, elevation: 125 }];
    expect(elevationFromContours(contours, -50)).toBe(100);
    expect(elevationFromContours(contours, 500)).toBe(125);
  });

  const hill = [
    { distance: 0, elevation: 100 },
    { distance: 100, elevation: 125 },
    { distance: 200, elevation: 125 },
    { distance: 300, elevation: 100 },
  ];

  it('rounds off a hilltop, but not up to a contour it would have crossed', () => {
    const top = elevationFromContours(hill, 150);
    expect(top).toBeGreaterThan(125);
    expect(top).toBeLessThan(150);
    expect(elevationFromContours(hill, 100)).toBeCloseTo(125);
    expect(elevationFromContours(hill, 200)).toBeCloseTo(125);

    const wide = hill.map(({ distance, elevation }) => (
      { distance: distance > 100 ? distance + 5000 : distance, elevation }
    ));
    expect(elevationFromContours(wide, 2650)).toBeLessThan(150);
  });

  it('rounds off a valley floor', () => {
    const valley = hill.map(({ distance, elevation }) => ({ distance, elevation: 300 - elevation }));
    expect(elevationFromContours(valley, 150)).toBeLessThan(175);
    expect(elevationFromContours(valley, 150)).toBeGreaterThan(150);
  });

  it('keeps a bench on a slope level', () => {
    const bench = [
      { distance: 0, elevation: 100 },
      { distance: 100, elevation: 125 },
      { distance: 200, elevation: 125 },
      { distance: 300, elevation: 150 },
    ];
    expect(elevationFromContours(bench, 150)).toBe(125);
  });

  it('handles contours at the same spot', () => {
    const cliff = [{ distance: 50, elevation: 100 }, { distance: 50, elevation: 125 }];
    expect(elevationFromContours(cliff, 50)).not.toBeNaN();
  });
});
