import { featureFilter, validateStyleMin } from '@maplibre/maplibre-gl-style-spec';
import type { FilterSpecification, StyleSpecification } from 'maplibre-gl';
import { describe, expect, it } from 'vitest';

import type { RoadGroup } from '../useAppStore';
import { ROCK_STYLE, WATER_STYLE } from './mapStyles';
import { ROAD_LABELS_LAYER_ID, withRoadVisibility } from './roads';

const ALL = { highways: true, roads: true, trails: true };
const NONE = { highways: false, roads: false, trails: false };
const STYLES: [string, StyleSpecification][] = [['rocks', ROCK_STYLE], ['water', WATER_STYLE]];

function matches(filter: FilterSpecification | undefined, highway: string) {
  return featureFilter(filter, 'filter')
    .filter({ zoom: 14 }, { type: 'LineString', properties: { highway } });
}

// Layers that draw a kind of road, leaving out hidden ones
function layersShowing(
  highway: string,
  style: StyleSpecification,
  visible: Record<RoadGroup, boolean>,
) {
  return withRoadVisibility(style, visible).layers
    .filter(l => 'source' in l && l.source === 'ways' && l.layout?.visibility !== 'none'
      && 'filter' in l && matches(l.filter, highway))
    .map(({ id }) => id);
}

describe.each(STYLES)('roads on the %s map', (_name, style) => {
  it('makes a valid style', () => {
    expect(validateStyleMin(withRoadVisibility(style, NONE))).toEqual([]);
    expect(validateStyleMin(withRoadVisibility(style, ALL))).toEqual([]);
  });

  it.each([
    ['motorway', 'highways'],
    ['primary', 'highways'],
    // Ramps would look strange without their highways
    ['motorway_link', 'highways'],
    ['secondary', 'roads'],
    ['residential', 'roads'],
    ['cycleway', 'roads'],
    ['path', 'trails'],
    ['track', 'trails'],
  ])('shows a %s and its name only with %s', (highway, group) => {
    expect(layersShowing(highway, style, { ...NONE, [group]: true })).toHaveLength(2);
    expect(layersShowing(highway, style, { ...NONE, [group]: true }))
      .toContain(ROAD_LABELS_LAYER_ID);
    expect(layersShowing(highway, style, { ...ALL, [group]: false })).toEqual([]);
  });

  // MapLibre leaves source layers without a visible layer out of tiles past the maxzoom, and caches
  // those tiles, so showing roads later wouldn't work
  it('always has a visible layer for roads', () => {
    expect(withRoadVisibility(style, NONE).layers.some(l => 'source' in l
      && l.source === 'ways' && l.layout?.visibility !== 'none')).toBe(true);
  });
});
