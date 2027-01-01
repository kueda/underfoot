import { VectorTile } from '@mapbox/vector-tile';
import { memoize, range } from 'lodash';
import { PbfReader } from 'pbf';
import type { PMTiles } from 'pmtiles';

import {
  type ProfileLine,
  type Segment,
  type WorldPoint,
  lineLength,
  metersToWorld,
  segmentsOf,
  toWorld,
} from './line';

// The parts of a PMTiles file this uses
export interface TileSource {
  getHeader: () => Promise<Pick<Awaited<ReturnType<PMTiles['getHeader']>>, 'maxZoom'>>;
  getZxy: (z: number, x: number, y: number) => Promise<{ data: ArrayBuffer } | undefined>;
}

export interface TileFeature {
  properties: Record<string, string | number | boolean>;
  // The feature's lines, or the rings of its polygons, in the direction they
  // were drawn. A point is a line with just that.
  lines: WorldPoint[][];
  min: WorldPoint;
  max: WorldPoint;
}

// The part of a segment of a line that's in a tile, as fractions of the way
// along the segment, and what's in the tile
export interface TileAlongLine {
  segment: Segment;
  // Meters from the start of the line to a fraction of the way along the segment
  distanceAt: (fraction: number) => number;
  start: number;
  end: number;
  features: TileFeature[];
}

// The tiles a segment goes through, in order
function tilesAlong(segment: Segment, zoom: number) {
  const [a, b] = segment.map(point => {
    const { x, y } = toWorld(point);
    return { x: x * 2 ** zoom, y: y * 2 ** zoom };
  });
  const cuts = [0, 1];
  for (const axis of ['x', 'y'] as const) {
    const [low, high] = a[axis] < b[axis] ? [a[axis], b[axis]] : [b[axis], a[axis]];
    for (let edge = Math.floor(low) + 1; edge < high; edge += 1) {
      cuts.push((edge - a[axis]) / (b[axis] - a[axis]));
    }
  }
  cuts.sort((p, q) => p - q);
  return cuts.slice(1).flatMap((end, i) => {
    const start = cuts[i];
    if (end <= start) return [];
    const middle = (start + end) / 2;
    return [{
      start,
      end,
      x: Math.floor(a.x + (b.x - a.x) * middle),
      y: Math.floor(a.y + (b.y - a.y) * middle),
    }];
  });
}

function featuresOf(data: ArrayBuffer, layerName: string, z: number, x: number, y: number) {
  const layer = new VectorTile(new PbfReader(data)).layers[layerName];
  const features: TileFeature[] = [];
  for (let i = 0; layer && i < layer.length; i += 1) {
    const feature = layer.feature(i);
    const min = { x: Infinity, y: Infinity };
    const max = { x: -Infinity, y: -Infinity };
    const lines = feature.loadGeometry().map(points => points.map(point => {
      const worldPoint = {
        x: (x + point.x / layer.extent) / 2 ** z,
        y: (y + point.y / layer.extent) / 2 ** z,
      };
      min.x = Math.min(min.x, worldPoint.x);
      min.y = Math.min(min.y, worldPoint.y);
      max.x = Math.max(max.x, worldPoint.x);
      max.y = Math.max(max.y, worldPoint.y);
      return worldPoint;
    }));
    features.push({ properties: feature.properties, lines, min, max });
  }
  return features;
}

export async function readTile(
  source: TileSource,
  layerName: string,
  z: number,
  x: number,
  y: number,
): Promise<TileFeature[]> {
  const tile = await source.getZxy(z, x, y);
  return tile ? featuresOf(tile.data, layerName, z, x, y) : [];
}

// Reads a layer from the most detailed tiles a line goes through. These come
// from the file instead of the map since they might not be on the screen.
export async function readAlong(
  source: TileSource,
  layerName: string,
  line: ProfileLine,
): Promise<TileAlongLine[]> {
  const { maxZoom } = await source.getHeader();
  // Lines with a lot of bends have a lot of segments in the same tile
  const readTileOnce = memoize(
    (x: number, y: number) => readTile(source, layerName, maxZoom, x, y),
    (x, y) => `${x}/${y}`,
  );
  let distance = 0;
  return Promise.all(segmentsOf(line).flatMap(segment => {
    const segmentStart = distance;
    const length = lineLength(segment);
    distance += length;
    return tilesAlong(segment, maxZoom).map(async ({ start, end, x, y }) => ({
      segment,
      distanceAt: (fraction: number) => segmentStart + fraction * length,
      start,
      end,
      features: await readTileOnce(x, y),
    }));
  }));
}

// Reads a layer from the most detailed tiles within some meters of a segment.
// Points are only in the tile they belong to, but anything else can be repeated.
export async function readAround(
  source: TileSource,
  layerName: string,
  segment: Segment,
  meters: number,
): Promise<TileFeature[]> {
  const { maxZoom } = await source.getHeader();
  const [a, b] = segment.map(toWorld);
  const room = metersToWorld(meters, segment[0][1]);
  const tilesOver = (p: number, q: number) => range(
    Math.floor((Math.min(p, q) - room) * 2 ** maxZoom),
    Math.floor((Math.max(p, q) + room) * 2 ** maxZoom) + 1,
  );
  const tiles = await Promise.all(tilesOver(a.x, b.x).flatMap(x => (
    tilesOver(a.y, b.y).map(async y => {
      const features = await readTile(source, layerName, maxZoom, x, y);
      return features.filter(({ lines: [[first, ...rest]] }) => (
        rest.length > 0
        || (Math.floor(first.x * 2 ** maxZoom) === x && Math.floor(first.y * 2 ** maxZoom) === y)
      ));
    })
  )));
  return tiles.flat();
}

// Where a feature crosses a segment, as fractions of the way along it, including
// past its ends, unless the feature isn't anywhere near it. Something in more than one tile crosses in each of them, so
// only the crossings from a tile's start to its end belong to that tile.
export function crossings({ lines, min, max }: TileFeature, segment: Segment): number[] {
  const [a, b] = segment.map(toWorld);
  if (
    Math.max(a.x, b.x) < min.x || Math.min(a.x, b.x) > max.x
    || Math.max(a.y, b.y) < min.y || Math.min(a.y, b.y) > max.y
  ) return [];
  const dx = b.x - a.x;
  const dy = b.y - a.y;
  const lengthSquared = dx * dx + dy * dy;
  const found: number[] = [];
  for (const points of lines) {
    for (let i = 1; i < points.length; i += 1) {
      const p = points[i - 1];
      const q = points[i];
      // Which side of the segment each is on, and how far
      const pSide = dx * (p.y - a.y) - dy * (p.x - a.x);
      const qSide = dx * (q.y - a.y) - dy * (q.x - a.x);
      if ((pSide < 0) === (qSide < 0)) continue;
      const along = pSide / (pSide - qSide);
      const x = p.x + (q.x - p.x) * along;
      const y = p.y + (q.y - p.y) * along;
      found.push(((x - a.x) * dx + (y - a.y) * dy) / lengthSquared);
    }
  }
  return found;
}
