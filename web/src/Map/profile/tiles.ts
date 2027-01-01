import { VectorTile } from '@mapbox/vector-tile';
import { PbfReader } from 'pbf';
import type { PMTiles } from 'pmtiles';

import { type ProfileLine, type WorldPoint, toWorld } from './line';

// The parts of a PMTiles file this uses
export interface TileSource {
  getHeader: () => Promise<Pick<Awaited<ReturnType<PMTiles['getHeader']>>, 'maxZoom'>>;
  getZxy: (z: number, x: number, y: number) => Promise<{ data: ArrayBuffer } | undefined>;
}

export interface TileFeature {
  properties: Record<string, string | number | boolean>;
  // The feature's lines, or the rings of its polygons, in the direction they
  // were drawn
  lines: WorldPoint[][];
}

// The part of a line that's in a tile, as fractions of the way along the line,
// and what's in the tile
export interface TileAlongLine {
  start: number;
  end: number;
  features: TileFeature[];
}

// The tiles a line goes through, in order
function tilesAlong(line: ProfileLine, zoom: number) {
  const [a, b] = line.map(point => {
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

// Reads a layer from the most detailed tiles a line goes through. These come
// from the file instead of the map since they might not be on the screen.
export async function readAlong(
  source: TileSource,
  layerName: string,
  line: ProfileLine,
): Promise<TileAlongLine[]> {
  const { maxZoom } = await source.getHeader();
  return Promise.all(tilesAlong(line, maxZoom).map(async ({ start, end, x, y }) => {
    const tile = await source.getZxy(maxZoom, x, y);
    const layer = tile && new VectorTile(new PbfReader(tile.data)).layers[layerName];
    const features: TileFeature[] = [];
    for (let i = 0; layer && i < layer.length; i += 1) {
      const feature = layer.feature(i);
      features.push({
        properties: feature.properties,
        lines: feature.loadGeometry().map(points => points.map(point => ({
          x: (x + point.x / layer.extent) / 2 ** maxZoom,
          y: (y + point.y / layer.extent) / 2 ** maxZoom,
        }))),
      });
    }
    return { start, end, features };
  }));
}

// Where features cross a line, as fractions of the way along it, including
// past its ends. Something in more than one tile crosses in each of them, so
// only the crossings from a tile's start to its end belong to that tile.
export function crossings({ lines }: TileFeature, line: ProfileLine): number[] {
  const [a, b] = line.map(toWorld);
  const dx = b.x - a.x;
  const dy = b.y - a.y;
  const lengthSquared = dx * dx + dy * dy;
  const found: number[] = [];
  for (const points of lines) {
    for (let i = 1; i < points.length; i += 1) {
      const p = points[i - 1];
      const q = points[i];
      // Which side of the line each is on, and how far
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
