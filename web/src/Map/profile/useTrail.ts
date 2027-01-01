import { useRef } from 'react';

import type { LngLat, Route } from './line';
import type { TileSource } from './tiles';
import { TrailNetwork } from './trails';
import { useLatest } from './useLatest';

// Finds the best way along trails through some points, if there are any, each
// time they change. Returns null if there isn't a way, and undefined
// until it knows.
export function useTrail(
  points: LngLat[] | null,
  getWays: () => TileSource,
): Route | null | undefined {
  const network = useRef<TrailNetwork>();
  return useLatest(points, async newPoints => {
    const source = getWays();
    // It keeps what it's read, so dragging a point only reads new tiles
    if (network.current?.source !== source) network.current = new TrailNetwork(source);
    return await network.current.route(newPoints) ?? null;
  }, 'trails');
}
