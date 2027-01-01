import { lineLength, pointAlong, toLngLat, toWorld, type Segment } from './line';
import { type TileSource, crossings, readAround } from './tiles';

// A measurement of how layers slope, as it looks from the side of a line
export interface ProfileDip {
  // Meters from the start of the line to the closest spot on it
  distance: number;
  // Meters from there to where it was measured
  offset: number;
  // Radians up from the direction of the line, so less than 0 is down toward
  // its end. Layers look less steep along a line that's closer to parallel with
  // them.
  angle: number;
}

// How far from a line to use measurements, in meters. Layers around Oakland
// often slope differently within a few hundred meters.
const MAX_OFFSET = 500;

// Steep layers this close to parallel with a line face it, so they don't slope
// one way or the other. This is the sine of the angle between them.
const MIN_ANGLE_TO_LINE = Math.sin(5 * Math.PI / 180);

// Reads the strike and dip of layers near a line, leaving out any on the other
// side of a fault
export async function readDips(structures: TileSource, line: Segment): Promise<ProfileDip[]> {
  const [dips, faults] = await Promise.all([
    readAround(structures, 'dips', line, MAX_OFFSET),
    readAround(structures, 'faults', line, MAX_OFFSET),
  ]);
  const length = lineLength(line);
  const [a, b] = line.map(toWorld);
  const dx = b.x - a.x;
  const dy = b.y - a.y;
  const worldLength = Math.hypot(dx, dy);
  const east = dx / worldLength;
  const north = -dy / worldLength;

  return dips.flatMap(({ lines: [[spot]], properties }) => {
    // Joints and foliation don't say how layers slope. Some sources don't say
    // what they measured, but that's usually bedding.
    if (properties.type && !String(properties.type).includes('bedding')) return [];
    const along = ((spot.x - a.x) * dx + (spot.y - a.y) * dy) / worldLength ** 2;
    if (along < 0 || along > 1) return [];
    const closest = pointAlong(line, along);
    const toLine: Segment = [toLngLat(spot), closest];
    const offset = lineLength(toLine);
    if (offset > MAX_OFFSET) return [];
    const isAcrossFault = faults.some(fault => (
      crossings(fault, toLine).some(fraction => fraction >= 0 && fraction <= 1)
    ));
    if (isAcrossFault) return [];

    const strike = Number(properties.strike) * Math.PI / 180;
    const dip = Number(properties.dip) * Math.PI / 180;
    // Layers slope down to the right of strike. This is the sine of the angle
    // between strike and the line.
    const towardDip = Math.cos(strike) * east - Math.sin(strike) * north;
    const run = Math.cos(dip);
    const rise = -Math.sin(dip) * towardDip;
    if (Math.hypot(run, rise) < MIN_ANGLE_TO_LINE) return [];
    return [{ distance: along * length, offset, angle: Math.atan2(rise, run) }];
  });
}
