export type LngLat = [number, number];

// The two ends of a profile. What's between them is straight on the map, like
// the line MapLibre draws between them.
export type ProfileLine = [LngLat, LngLat];

// Web Mercator, with the whole world from 0 to 1 and y increasing southward,
// like tile coordinates at zoom 0
export interface WorldPoint {
  x: number;
  y: number;
}

// In meters. At true scale, the terrain along a longer line would look flat.
export const MAX_LENGTH = 5000;
const MIN_LENGTH = 50;
export const DEFAULT_LENGTH = 2500;

// The same radius MapLibre uses for distances
const EARTH_CIRCUMFERENCE = 2 * Math.PI * 6371008.8;

export function toWorld([lng, lat]: LngLat): WorldPoint {
  const radians = lat * Math.PI / 180;
  return {
    x: (lng + 180) / 360,
    y: (1 - Math.asinh(Math.tan(radians)) / Math.PI) / 2,
  };
}

function toLngLat({ x, y }: WorldPoint): LngLat {
  return [
    x * 360 - 180,
    Math.atan(Math.sinh(Math.PI * (1 - 2 * y))) * 180 / Math.PI,
  ];
}

// Meters on the ground. Mercator's scale changes with latitude, but not enough
// to matter from one end of a profile to the other.
export function lineLength([start, end]: ProfileLine) {
  const a = toWorld(start);
  const b = toWorld(end);
  const latitude = (start[1] + end[1]) / 2 * Math.PI / 180;
  return Math.hypot(b.x - a.x, b.y - a.y) * EARTH_CIRCUMFERENCE * Math.cos(latitude);
}

// The point a fraction of the way from the start of a line to its end. Less
// than 0 or more than 1 is past the ends.
export function pointAlong([start, end]: ProfileLine, fraction: number): LngLat {
  const a = toWorld(start);
  const b = toWorld(end);
  return toLngLat({ x: a.x + (b.x - a.x) * fraction, y: a.y + (b.y - a.y) * fraction });
}

// A line from west to east with its middle at a point
export function lineAround([lng, lat]: LngLat, length: number): ProfileLine {
  const metersPerDegree = EARTH_CIRCUMFERENCE * Math.cos(lat * Math.PI / 180) / 360;
  const half = Math.min(Math.max(length, MIN_LENGTH), MAX_LENGTH) / 2 / metersPerDegree;
  return [[lng - half, lat], [lng + half, lat]];
}

// Moves one end of a line as close to a point as the maximum length allows
export function moveEnd(line: ProfileLine, index: 0 | 1, to: LngLat): ProfileLine {
  const fixed = line[1 - index];
  const length = lineLength([fixed, to]);
  if (length < MIN_LENGTH) return line;
  let moved = to;
  if (length > MAX_LENGTH) {
    // The point can be far enough away that Mercator's scale is different
    // there, so the first try only gets close
    for (let i = 0; i < 2; i += 1) {
      moved = pointAlong([fixed, moved], MAX_LENGTH / lineLength([fixed, moved]));
    }
  }
  return index === 0 ? [moved, fixed] : [fixed, moved];
}
