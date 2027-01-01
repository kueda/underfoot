import { PbfWriter } from 'pbf';
import { vi } from 'vitest';

import { type LngLat, toWorld } from '../Map/profile/line';
import type { TileSource } from '../Map/profile/tiles';

const EXTENT = 4096;
const GEOMETRY_TYPES = { point: 1, line: 2, polygon: 3 };

export interface TestFeature {
  type: keyof typeof GEOMETRY_TYPES;
  // Rings of a polygon don't repeat their first point at the end
  points: LngLat[];
  properties?: Record<string, string | number | boolean>;
}

function command(id: number, count: number) {
  return (id & 7) | (count << 3);
}

function zigzag(value: number) {
  return value < 0 ? -value * 2 - 1 : value * 2;
}

function writeValue(value: string | number | boolean, pbf: PbfWriter) {
  if (typeof value === 'string') {
    pbf.writeTag(1, 2);
    pbf.writeString(value);
  }
  else if (typeof value === 'number') {
    pbf.writeTag(3, 1);
    pbf.writeDouble(value);
  }
  else {
    pbf.writeTag(7, 0);
    pbf.writeBoolean(value);
  }
}

// A vector tile whose features keep whatever is outside the tile, like the buffer around real
// tiles
function encodeTile(
  layers: Record<string, TestFeature[]>,
  { z, x, y }: { z: number; x: number; y: number },
) {
  const tile = new PbfWriter();
  for (const [name, features] of Object.entries(layers)) {
    const values = features.flatMap(({ properties = {} }) => Object.entries(properties));
    tile.writeMessage(3, (_, layer) => {
      layer.writeTag(15, 0);
      layer.writeVarint(2);
      layer.writeTag(1, 2);
      layer.writeString(name);
      let valueIndex = 0;
      for (const { type, points, properties = {} } of features) {
        const tags = Object.keys(properties).flatMap(() => {
          valueIndex += 1;
          return [valueIndex - 1, valueIndex - 1];
        });
        let cursor = { x: 0, y: 0 };
        const deltas = points.map(point => {
          const world = toWorld(point);
          const next = {
            x: Math.round((world.x * 2 ** z - x) * EXTENT),
            y: Math.round((world.y * 2 ** z - y) * EXTENT),
          };
          const delta = [zigzag(next.x - cursor.x), zigzag(next.y - cursor.y)];
          cursor = next;
          return delta;
        });
        layer.writeMessage(2, (__, feature) => {
          feature.writePackedVarint(2, tags);
          feature.writeTag(3, 0);
          feature.writeVarint(GEOMETRY_TYPES[type]);
          feature.writePackedVarint(4, [
            command(1, 1), ...deltas[0],
            ...(type === 'point' ? [] : [command(2, deltas.length - 1)]),
            ...deltas.slice(1).flat(),
            ...(type === 'polygon' ? [command(7, 1)] : []),
          ]);
        }, null);
      }
      for (const [key] of values) {
        layer.writeTag(3, 2);
        layer.writeString(key);
      }
      for (const [, value] of values) layer.writeMessage(4, writeValue, value);
      layer.writeTag(5, 0);
      layer.writeVarint(EXTENT);
    }, null);
  }
  return tile.finish() as Uint8Array;
}

// Stands in for a PMTiles file that has the same features in every tile
export function tileSource(layers: Record<string, TestFeature[]>, maxZoom = 14) {
  return {
    getHeader: vi.fn(() => Promise.resolve({ maxZoom })),
    getZxy: vi.fn((z: number, x: number, y: number) => (
      Promise.resolve({ data: encodeTile(layers, { z, x, y }).slice().buffer })
    )),
  } satisfies TileSource;
}
