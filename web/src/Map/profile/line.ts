import { minBy, sum } from 'lodash';

export type LngLat = [number, number];

// Straight on the map, like the line MapLibre draws between two points
export type Segment = [LngLat, LngLat];

// What a profile is along: two or more points with straight segments between
// them
export type ProfileLine = LngLat[];

// A line that goes through some points
export interface Route {
  line: ProfileLine;
  // Which point of the line each of those is
  stops: number[];
}

export function straightRoute(points: LngLat[]): Route {
  return { line: points, stops: points.map((_, i) => i) };
}

// Web Mercator, with the whole world from 0 to 1 and y increasing southward,
// like tile coordinates at zoom 0
export interface WorldPoint {
  x: number;
  y: number;
}

// In meters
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

export function toLngLat({ x, y }: WorldPoint): LngLat {
  return [
    x * 360 - 180,
    Math.atan(Math.sinh(Math.PI * (1 - 2 * y))) * 180 / Math.PI,
  ];
}

// How far some meters on the ground are at a latitude, as a fraction of the width
// of the world
export function metersToWorld(meters: number, latitude: number) {
  return meters / EARTH_CIRCUMFERENCE / Math.cos(latitude * Math.PI / 180);
}

export function segmentsOf(line: ProfileLine): Segment[] {
  return line.slice(1).map((end, i) => [line[i], end]);
}

// Meters on the ground. Mercator's scale changes with latitude, but not enough
// to matter from one end of a segment to the other, unless it's far longer than
// a pack is wide.
function segmentLength([start, end]: Segment) {
  const a = toWorld(start);
  const b = toWorld(end);
  const latitude = (start[1] + end[1]) / 2 * Math.PI / 180;
  return Math.hypot(b.x - a.x, b.y - a.y) * EARTH_CIRCUMFERENCE * Math.cos(latitude);
}

export function lineLength(line: ProfileLine) {
  return sum(segmentsOf(line).map(segmentLength));
}

// The point a fraction of the way from the start of a line to its end. Less
// than 0 or more than 1 is straight past the ends.
export function pointAlong(line: ProfileLine, fraction: number): LngLat {
  const segments = segmentsOf(line);
  const lengths = segments.map(segmentLength);
  let distance = sum(lengths) * fraction;
  let i = 0;
  while (i < segments.length - 1 && distance > lengths[i]) {
    distance -= lengths[i];
    i += 1;
  }
  const [a, b] = segments[i].map(toWorld);
  const along = lengths[i] === 0 ? 0 : distance / lengths[i];
  return toLngLat({ x: a.x + (b.x - a.x) * along, y: a.y + (b.y - a.y) * along });
}

// A line from west to east with its middle at a point
export function lineAround([lng, lat]: LngLat, length: number): Segment {
  const metersPerDegree = EARTH_CIRCUMFERENCE * Math.cos(lat * Math.PI / 180) / 360;
  const half = Math.max(length, MIN_LENGTH) / 2 / metersPerDegree;
  return [[lng - half, lat], [lng + half, lat]];
}

// Moves one of the points a profile goes through, unless that's too close to
// the ones next to it
export function movePoint(points: LngLat[], index: number, to: LngLat): LngLat[] {
  const isTooClose = [points[index - 1], points[index + 1]].some(neighbor => (
    neighbor && lineLength([neighbor, to]) < MIN_LENGTH
  ));
  return isTooClose ? points : points.map((point, i) => (i === index ? to : point));
}

// Removes one of the points between the ends
export function removePoint(points: LngLat[], index: number): LngLat[] {
  const rest = points.filter((_, i) => i !== index);
  // A loop with nothing between its ends would have no length
  return rest.length === 2 && lineLength(rest) < MIN_LENGTH ? [rest[0], points[index]] : rest;
}

interface ClosestOnLine {
  segmentIndex: number;
  point: LngLat;
  // As a fraction of the width of the world
  distance: number;
}

export function closestOnLine(line: ProfileLine, to: LngLat): ClosestOnLine {
  const target = toWorld(to);
  const spots = segmentsOf(line).map((segment, segmentIndex) => {
    const [a, b] = segment.map(toWorld);
    const spot = closestOnSegment(a, b, target);
    return {
      segmentIndex,
      point: toLngLat(spot),
      distance: Math.hypot(spot.x - target.x, spot.y - target.y),
    };
  });
  return minBy(spots, 'distance')!;
}

export function closestOnSegment(a: WorldPoint, b: WorldPoint, to: WorldPoint): WorldPoint {
  const dx = b.x - a.x;
  const dy = b.y - a.y;
  const along = ((to.x - a.x) * dx + (to.y - a.y) * dy) / (dx * dx + dy * dy || 1);
  const fraction = Math.min(Math.max(along, 0), 1);
  return { x: a.x + dx * fraction, y: a.y + dy * fraction };
}

// Adds a point that's on a route to the ones it goes through
export function addPoint(
  points: LngLat[],
  { stops }: Route,
  { segmentIndex, point }: Pick<ClosestOnLine, 'segmentIndex' | 'point'>,
): LngLat[] {
  const index = stops.filter(stop => stop <= segmentIndex).length;
  return [...points.slice(0, index), point, ...points.slice(index)];
}
