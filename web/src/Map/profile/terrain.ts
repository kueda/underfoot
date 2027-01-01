import { minBy } from 'lodash';

import { type ProfileLine, lineLength, pointAlong, toWorld } from './line';
import { type TileSource, crossings, readAlong } from './tiles';

// Where a contour crosses a line
interface ContourCrossing {
  // Meters from the start of the line, less than 0 if it's before that
  distance: number;
  elevation: number;
}

// How far past the ends of a line to look for contours, in meters, since the
// ends are usually between contours
const EXTRA_LENGTH = 3000;

// How far terrain between two of the same contour can rise or fall, as a
// fraction of the way to the next contour. It can't be all the way, or that
// contour would be there too.
const MAX_ROUNDING = 0.8;

// Estimates the elevation at a distance along a line from the contours that
// cross it, sorted by distance
export function elevationFromContours(contours: ContourCrossing[], distance: number) {
  const nextIndex = contours.findIndex(contour => contour.distance > distance);
  if (nextIndex === -1) return contours[contours.length - 1].elevation;
  if (nextIndex === 0) return contours[0].elevation;
  const last = contours[nextIndex - 1];
  const next = contours[nextIndex];
  const width = next.distance - last.distance;
  const along = (distance - last.distance) / width;
  if (last.elevation !== next.elevation) {
    return last.elevation + (next.elevation - last.elevation) * along;
  }

  // Between two of the same contour is a hilltop or valley floor if the terrain
  // slopes the same way into it from both sides. Those would come out flat, so
  // continue the slopes on either side into a curve.
  const beforeLast = contours[nextIndex - 2];
  const afterNext = contours[nextIndex + 1];
  if (!beforeLast || !afterNext) return last.elevation;
  const riseIn = last.elevation - beforeLast.elevation;
  const riseOut = next.elevation - afterNext.elevation;
  if (riseIn * riseOut <= 0) return last.elevation;
  const slope = (
    Math.abs(riseIn) / Math.max(last.distance - beforeLast.distance, 1)
    + Math.abs(riseOut) / Math.max(afterNext.distance - next.distance, 1)
  ) / 2;
  const height = Math.min(
    slope * width / 4,
    MAX_ROUNDING * Math.min(Math.abs(riseIn), Math.abs(riseOut)),
  );
  return last.elevation + Math.sign(riseIn) * height * 4 * along * (1 - along);
}

// Reads the contours around a line and returns a function that estimates the
// elevation at a distance along it, or undefined if there aren't any contours
export async function readElevations(
  contours: TileSource,
  line: ProfileLine,
): Promise<((distance: number) => number) | undefined> {
  const length = lineLength(line);
  const extra = EXTRA_LENGTH / length;
  const longLine = [
    pointAlong(line, -extra),
    ...line.slice(1, -1),
    pointAlong(line, 1 + extra),
  ];
  const tiles = await readAlong(contours, 'contours', longLine);
  const found = tiles.flatMap(({
    segment, distanceAt, start, end, features,
  }) => features.flatMap(feature => (
    crossings(feature, segment)
      .filter(fraction => fraction >= start && fraction < end)
      .map(fraction => ({
        distance: distanceAt(fraction) - EXTRA_LENGTH,
        elevation: Number(feature.properties.elevation),
      }))
  ))).sort((a, b) => a.distance - b.distance);
  if (found.length > 0) return distance => elevationFromContours(found, distance);

  // It's too flat to cross any, so it's all about as high as the closest one
  const middle = toWorld(pointAlong(line, 0.5));
  const closest = minBy(
    tiles.flatMap(({ features }) => features).flatMap(({ lines, properties }) => (
      lines.flat().map(({ x, y }) => ({
        elevation: Number(properties.elevation),
        distance: Math.hypot(x - middle.x, y - middle.y),
      }))
    )),
    'distance',
  );
  return closest && (() => closest.elevation);
}
