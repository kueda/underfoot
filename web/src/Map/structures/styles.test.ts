import { expression, validateStyleMin } from '@maplibre/maplibre-gl-style-spec';
import { describe, expect, it } from 'vitest';

import { PATTERNS, ROCK_STYLE } from '../mapStyles';
import { patternSvg } from '../pattern';
import {
  CONTACTS_LAYER_ID,
  DIPS_LAYER_ID,
  STRUCTURE_LAYERS,
  UNIT_LINES_LAYER_ID,
  FAULTS_LAYER_ID,
  addStructures,
  dipImage,
  lineStyle,
  structureGroups,
} from './styles';

const ALL_TILE_LAYERS = ['faults', 'folds', 'dips'];

function rocksWith(tileLayers = ALL_TILE_LAYERS, visible = { faults: true, dips: false }) {
  return addStructures(ROCK_STYLE, { tileLayers, maxZoom: 12, visible });
}

function evaluate(layerId: string, property: string, properties: Record<string, unknown>) {
  const layer = Object.values(STRUCTURE_LAYERS).flat().find(({ id }) => id === layerId);
  const value = ({ ...layer?.layout, ...layer?.paint } as Record<string, unknown>)[property];
  const spec = property === 'text-offset'
    ? { 'type': 'array', 'value': 'number', 'length': 2, 'property-type': 'data-driven', 'expression': { interpolated: true, parameters: ['zoom', 'feature'] } }
    : undefined;
  // eslint-disable-next-line @typescript-eslint/no-explicit-any, @typescript-eslint/no-unsafe-argument
  const parsed = expression.createExpression(value, 'style-property', spec as any);
  if (parsed.result !== 'success') throw new Error(JSON.stringify(parsed.value));
  return parsed.value.evaluate({ zoom: 14 }, { type: 'Point', properties }) as unknown;
}

describe('addStructures', () => {
  it('makes a valid style', () => {
    expect(validateStyleMin(rocksWith())).toEqual([]);
  });

  it('draws structures over the units and under the roads', () => {
    const { layers } = rocksWith();
    const structures = layers.flatMap(
      (layer, i) => ('source' in layer && layer.source === 'structures' ? [i] : []));
    expect(structures).toHaveLength(
      Object.values(STRUCTURE_LAYERS).flat().length + ALL_TILE_LAYERS.length);
    expect(Math.min(...structures)).toBeGreaterThan(layers.findIndex(l => l.id === 'units'));
    expect(Math.max(...structures)).toBeLessThan(layers.findIndex(l => l.id === 'ways'));
  });

  it('leaves out layers the tiles do not have', () => {
    const { layers } = rocksWith(['faults']);
    expect(layers.some(l => 'source-layer' in l && l['source-layer'] === 'faults')).toBe(true);
    expect(layers.some(l => 'source-layer' in l && l['source-layer'] === 'folds')).toBe(false);
    expect(layers.some(l => l.id === DIPS_LAYER_ID)).toBe(false);
  });

  // MapLibre leaves source layers without a visible layer out of tiles past the maxzoom, and caches
  // those tiles, so showing the layer later wouldn't work
  it.each(ALL_TILE_LAYERS)('always has a visible layer for %s', tileLayer => {
    const { layers } = rocksWith(ALL_TILE_LAYERS, { faults: false, dips: false });
    expect(layers.some(layer => 'source-layer' in layer
      && layer['source-layer'] === tileLayer
      && layer.layout?.visibility !== 'none')).toBe(true);
  });

  it('starts with only the visible groups showing', () => {
    const ids = Object.values(STRUCTURE_LAYERS).flat().map(({ id }) => id);
    for (const layer of rocksWith().layers) {
      if (!('source-layer' in layer) || !ids.includes(layer.id)) continue;
      expect(layer.layout?.visibility, layer.id)
        .toBe(layer['source-layer'] === 'dips' ? 'none' : 'visible');
    }
  });

  it('leaves the shared rock style alone', () => {
    rocksWith();
    expect(ROCK_STYLE.sources.structures).toBeUndefined();
  });
});

describe('unit outlines', () => {
  function outlines(tileLayers: string[], visible: { faults: boolean; dips: boolean }) {
    return rocksWith(tileLayers, visible).layers
      .filter(({ id }) => [UNIT_LINES_LAYER_ID, CONTACTS_LAYER_ID].includes(id));
  }

  function shownOutlines(tileLayers: string[], visible: { faults: boolean; dips: boolean }) {
    return outlines(tileLayers, visible)
      .filter(({ layout }) => layout?.visibility !== 'none')
      .map(({ id }) => id);
  }

  const WITH_CONTACTS = [...ALL_TILE_LAYERS, 'contacts'];

  it('leaves out edges along faults while faults are showing', () => {
    expect(shownOutlines(WITH_CONTACTS, { faults: true, dips: false })).toEqual([CONTACTS_LAYER_ID]);
  });

  it('has every edge while faults are hidden', () => {
    expect(shownOutlines(WITH_CONTACTS, { faults: false, dips: true }))
      .toEqual([UNIT_LINES_LAYER_ID]);
  });

  it('has every edge if the tiles have no contacts', () => {
    expect(shownOutlines(ALL_TILE_LAYERS, { faults: true, dips: false }))
      .toEqual([UNIT_LINES_LAYER_ID]);
  });

  it('looks the same either way', () => {
    const [unitLines, contacts] = outlines(WITH_CONTACTS, { faults: true, dips: false });
    expect(contacts.paint).toEqual(unitLines.paint);
    expect(contacts.minzoom).toBe(unitLines.minzoom);
  });

  it('makes a valid style with contacts', () => {
    expect(validateStyleMin(rocksWith(WITH_CONTACTS))).toEqual([]);
  });
});

describe('structureGroups', () => {
  it('only has groups with something to show', () => {
    expect(structureGroups([])).toEqual([]);
    expect(structureGroups(['faults', 'contacts'])).toEqual(['faults']);
    expect(structureGroups(['dips'])).toEqual(['dips']);
    expect(structureGroups(ALL_TILE_LAYERS)).toEqual(['faults', 'dips']);
  });
});

describe('strike and dip symbols', () => {
  it.each([
    [{ dip: 0 }, 'dip-horizontal'],
    [{ dip: 45 }, 'dip'],
    [{ dip: 45, overturned: true }, 'dip-overturned'],
    [{ dip: 90, overturned: false }, 'dip-vertical'],
  ])('uses the symbol for %o', (properties, image) => {
    expect(evaluate(DIPS_LAYER_ID, 'icon-image', properties)).toBe(image);
    expect(dipImage(properties)).toBe(image);
  });

  // y goes down the screen
  it.each([
    [0, [1, 0]], [90, [0, 1]], [180, [-1, 0]], [270, [0, -1]],
  ])('puts the number down the dip for a strike of %d', (strike, [x, y]) => {
    const offset = evaluate(DIPS_LAYER_ID, 'text-offset', { strike, dip: 45 }) as number[];
    expect(offset[0] / 1.1).toBeCloseTo(x);
    expect(offset[1] / 1.1).toBeCloseTo(y);
  });
});

describe('lineStyle', () => {
  it.each(['certain', 'approximate', 'inferred', 'concealed', undefined])(
    'is what the map uses for %s lines',
    certainty => {
      const { dash, cap } = lineStyle(certainty);
      expect(evaluate(FAULTS_LAYER_ID, 'line-dasharray', { certainty })).toEqual(dash);
      expect(evaluate(FAULTS_LAYER_ID, 'line-cap', { certainty })).toBe(cap);
    },
  );
});

describe('fault triangles', () => {
  it('turns them around for faults that dip to the left', () => {
    expect(evaluate('structures-fault-teeth', 'icon-rotate', { dip_side: 'right' })).toBe(0);
    expect(evaluate('structures-fault-teeth', 'icon-rotate', { dip_side: 'left' })).toBe(180);
  });
});

it('has an image for every symbol', () => {
  for (const id of ['fault-tooth', 'anticline', 'syncline', 'dip', 'dip-vertical', 'dip-horizontal', 'dip-overturned']) {
    const { shape, color } = PATTERNS[id];
    expect(patternSvg(shape, color)).toContain(color);
  }
});
