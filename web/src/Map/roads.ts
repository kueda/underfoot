import type { ExpressionFilterSpecification, StyleSpecification } from 'maplibre-gl';
import { mapValues } from 'lodash';

import type { RoadGroup } from '../useAppStore';

// Values of OSM's highway tag
export const MAJOR_HIGHWAYS = ['motorway', 'primary', 'trunk'];
// Ramps, mostly. These are drawn like small roads but show with the highways
// they're for.
export const HIGHWAY_LINKS = MAJOR_HIGHWAYS.map(highway => `${highway}_link`);
// Ways for walking, which are dashed
export const TRAILS = ['footway', 'path', 'steps', 'track'];

// Layers that draw each group's lines. The first is the one its legend shows.
export const ROAD_GROUP_LAYERS: Record<RoadGroup, string[]> = {
  highways: ['highways', 'highway-links'],
  roads: ['roads', 'ways'],
  trails: ['trails'],
};
export const ROAD_LABELS_LAYER_ID = 'ways-labels';

// Which roads to name. Every group shares a layer for names, so this hides the
// ones of hidden roads. That layer itself always has to stay visible: past a
// source's maxzoom, MapLibre makes tiles with only the source layers that are
// visible at the time and caches them, so roads shown later would be missing
// from those tiles.
export function roadLabelsFilter(
  visible: Record<RoadGroup, boolean>,
): ExpressionFilterSpecification {
  return [
    'match',
    ['get', 'highway'],
    [...MAJOR_HIGHWAYS, ...HIGHWAY_LINKS], visible.highways,
    TRAILS, visible.trails,
    visible.roads,
  ];
}

// Whether to show each layer that draws roads
export function roadLayerVisibility(
  visible: Record<RoadGroup, boolean>,
): Record<string, 'visible' | 'none'> {
  const shown: Record<string, boolean> = {};
  for (const group of Object.keys(ROAD_GROUP_LAYERS) as RoadGroup[]) {
    for (const id of ROAD_GROUP_LAYERS[group]) shown[id] = visible[group];
  }
  return mapValues(shown, isShown => (isShown ? 'visible' : 'none'));
}

// A style with only some of its roads showing
export function withRoadVisibility(
  style: StyleSpecification,
  visible: Record<RoadGroup, boolean>,
): StyleSpecification {
  const visibilities = roadLayerVisibility(visible);
  return {
    ...style,
    layers: style.layers.map(layer => {
      if (layer.id === ROAD_LABELS_LAYER_ID && layer.type === 'symbol') {
        return { ...layer, filter: roadLabelsFilter(visible) };
      }
      if (!(layer.id in visibilities) || layer.type !== 'line') return layer;
      return { ...layer, layout: { ...layer.layout, visibility: visibilities[layer.id] } };
    }),
  };
}
