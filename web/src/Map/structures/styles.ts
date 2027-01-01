import { mapValues } from 'lodash';
import type {
  DataDrivenPropertyValueSpecification,
  ExpressionSpecification,
  LayerSpecification,
  StyleSpecification,
} from 'maplibre-gl';

import type { StructureGroup } from '../../useAppStore';
import type { PatternShape } from '../pattern';

// Black like on USGS maps
export const FAULT_COLOR = '#000000';
// USGS maps don't agree on a color for folds, but a different one from faults
// keeps them from looking like another kind of fault
export const FOLD_COLOR = '#C00000';
// There can be a lot of these, so they're lighter than faults
const DIP_COLOR = '#555555';

// Images Map.tsx draws for structures when the map asks for them
export const STRUCTURE_SYMBOLS: Record<string, { shape: PatternShape; color: string }> = {
  'fault-tooth': { shape: 'fault-tooth', color: FAULT_COLOR },
  'anticline': { shape: 'anticline', color: FOLD_COLOR },
  'syncline': { shape: 'syncline', color: FOLD_COLOR },
  'dip': { shape: 'dip', color: DIP_COLOR },
  'dip-vertical': { shape: 'dip-vertical', color: DIP_COLOR },
  'dip-horizontal': { shape: 'dip-horizontal', color: DIP_COLOR },
  'dip-overturned': { shape: 'dip-overturned', color: DIP_COLOR },
};

// Solid where the mapper was sure of the location, dashed where they weren't,
// and dotted where something younger covers it. Zero-length dashes with round
// caps draw dots. Lengths are in multiples of the line's width, and a match
// expression needs all its arrays to be the same length.
const SOLID = [1, 0];
const DASHED = [4, 2];
const DOTTED = [0, 2];

const DASHARRAY_EXP: DataDrivenPropertyValueSpecification<number[]> = [
  'match',
  ['get', 'certainty'],
  ['approximate', 'inferred'], ['literal', DASHED],
  'concealed', ['literal', DOTTED],
  ['literal', SOLID],
];

const CAP_EXP: DataDrivenPropertyValueSpecification<'butt' | 'round' | 'square'> = [
  'match',
  ['get', 'certainty'],
  'concealed', 'round',
  'butt',
];

// The same as the expressions above, for drawing lines outside the map
export function lineStyle(certainty: unknown): { dash: number[]; cap: 'butt' | 'round' } {
  if (certainty === 'concealed') return { dash: DOTTED, cap: 'round' };
  if (certainty === 'approximate' || certainty === 'inferred') return { dash: DASHED, cap: 'butt' };
  return { dash: SOLID, cap: 'butt' };
}

const FAULT_WIDTH_EXP: ExpressionSpecification
  = ['interpolate', ['linear'], ['zoom'], 9, 1, 13, 2.5];

const DIP_IMAGE_EXP: ExpressionSpecification = [
  'case',
  ['==', ['get', 'dip'], 0], 'dip-horizontal',
  ['==', ['get', 'dip'], 90], 'dip-vertical',
  ['==', ['get', 'overturned'], true], 'dip-overturned',
  'dip',
];

// The same as the expression above, for drawing symbols outside the map
export function dipImage({ dip, overturned }: Record<string, unknown>): string {
  if (dip === 0) return 'dip-horizontal';
  if (dip === 90) return 'dip-vertical';
  return overturned === true ? 'dip-overturned' : 'dip';
}

// Puts a measurement's number at the end of its tick. The tick points down the
// dip, which is 90 degrees clockwise from strike, so east for layers that
// strike north.
const DIP_LABEL_DISTANCE = 1.1;
const DIP_LABEL_OFFSET_EXP: DataDrivenPropertyValueSpecification<[number, number]> = [
  'interpolate',
  ['linear'],
  ['get', 'strike'],
  ...[0, 45, 90, 135, 180, 225, 270, 315, 360].flatMap(strike => {
    const radians = strike * Math.PI / 180;
    return [
      strike,
      ['literal', [
        DIP_LABEL_DISTANCE * Math.cos(radians),
        DIP_LABEL_DISTANCE * Math.sin(radians),
      ]],
    ];
  }),
] as unknown as DataDrivenPropertyValueSpecification<[number, number]>;

export const FAULTS_LAYER_ID = 'structures-faults';
export const FOLDS_LAYER_ID = 'structures-folds';
export const DIPS_LAYER_ID = 'structures-dips';
// Outlines of units on the rocks map
export const UNIT_LINES_LAYER_ID = 'units-lines';
// The same, but without the edges along faults
export const CONTACTS_LAYER_ID = 'structures-contacts';

export const STRUCTURE_LAYERS: Record<StructureGroup, LayerSpecification[]> = {
  faults: [
    {
      'id': FAULTS_LAYER_ID,
      'source': 'structures',
      'source-layer': 'faults',
      'type': 'line',
      'minzoom': 9,
      'paint': {
        'line-color': FAULT_COLOR,
        'line-width': FAULT_WIDTH_EXP,
        'line-dasharray': DASHARRAY_EXP,
      },
      'layout': {
        'line-cap': CAP_EXP,
      },
    },
    {
      'id': 'structures-fault-teeth',
      'source': 'structures',
      'source-layer': 'faults',
      'type': 'symbol',
      'minzoom': 12,
      'filter': ['has', 'dip_side'],
      'layout': {
        'symbol-placement': 'line',
        'symbol-spacing': 40,
        'icon-image': 'fault-tooth',
        'icon-size': ['interpolate', ['linear'], ['zoom'], 12, 1, 15, 1.6],
        // The image has the triangle on the right-hand side of the line
        'icon-rotate': ['match', ['get', 'dip_side'], 'left', 180, 0],
        'icon-allow-overlap': true,
        'icon-ignore-placement': true,
      },
    },
    {
      'id': FOLDS_LAYER_ID,
      'source': 'structures',
      'source-layer': 'folds',
      'type': 'line',
      'minzoom': 10,
      'paint': {
        'line-color': FOLD_COLOR,
        'line-width': 1.5,
        'line-dasharray': DASHARRAY_EXP,
      },
      'layout': {
        'line-cap': CAP_EXP,
      },
    },
    {
      'id': 'structures-fold-arrows',
      'source': 'structures',
      'source-layer': 'folds',
      'type': 'symbol',
      'minzoom': 12,
      'layout': {
        'symbol-placement': 'line',
        'symbol-spacing': 150,
        'icon-image': ['get', 'type'],
        'icon-allow-overlap': true,
        'icon-ignore-placement': true,
      },
    },
  ],
  dips: [
    {
      'id': DIPS_LAYER_ID,
      'source': 'structures',
      'source-layer': 'dips',
      'type': 'symbol',
      'minzoom': 11,
      'layout': {
        'icon-image': DIP_IMAGE_EXP,
        'icon-size': 0.75,
        'icon-rotate': ['get', 'strike'],
        'icon-rotation-alignment': 'map',
        'icon-padding': 0,
        // The symbol already says so if layers are horizontal or vertical
        'text-field': [
          'step',
          ['zoom'],
          '',
          13, ['match', ['get', 'dip'], [0, 90], '', ['to-string', ['get', 'dip']]],
        ],
        'text-font': ['Noto Sans Bold'],
        'text-size': 10,
        'text-offset': DIP_LABEL_OFFSET_EXP,
        'text-optional': true,
        'text-padding': 0,
      },
      'paint': {
        'text-color': DIP_COLOR,
        'text-halo-color': 'white',
        'text-halo-width': 1.25,
      },
    },
  ],
};

// Draws nothing, but keeps a layer's data in the tiles while everything that draws it is hidden.
// Past a source's maxzoom, MapLibre makes tiles with only the source layers that are visible at the
// time and caches them, so without this, structures shown later would be missing from those tiles.
function keepInTiles(tileLayer: string): LayerSpecification {
  return {
    'id': `structures-keep-${tileLayer}`,
    'type': 'circle',
    'source': 'structures',
    'source-layer': tileLayer,
    'filter': ['boolean', false],
  };
}

// Whether to show each layer that depends on which structures are visible. While faults are,
// contacts replace the usual unit outlines, which would show between the dashes of faults.
export function layerVisibility(
  visible: Record<StructureGroup, boolean>,
  hasContacts: boolean,
): Record<string, 'visible' | 'none'> {
  const shown: Record<string, boolean> = {};
  if (hasContacts) {
    shown[UNIT_LINES_LAYER_ID] = !visible.faults;
    shown[CONTACTS_LAYER_ID] = visible.faults;
  }
  for (const group of Object.keys(STRUCTURE_LAYERS) as StructureGroup[]) {
    for (const { id } of STRUCTURE_LAYERS[group]) shown[id] = visible[group];
  }
  return mapValues(shown, isShown => (isShown ? 'visible' : 'none'));
}

// Adds the structures a pack has to a style, under its roads and labels.
// tileLayers are the layers in the pack's structure tiles.
export function addStructures(
  style: StyleSpecification,
  { tileLayers, maxZoom, visible }: {
    tileLayers: string[];
    maxZoom: number;
    visible: Record<StructureGroup, boolean>;
  },
): StyleSpecification {
  const hasContacts = tileLayers.includes('contacts');
  const visibility = layerVisibility(visible, hasContacts);
  function withVisibility(layer: LayerSpecification): LayerSpecification {
    return {
      ...layer,
      layout: { ...layer.layout, visibility: visibility[layer.id] },
    };
  }
  const structureLayers = Object.values(STRUCTURE_LAYERS).flat()
    .filter(layer => 'source-layer' in layer && tileLayers.includes(layer['source-layer'] ?? ''))
    .map(withVisibility);
  const layers = style.layers.flatMap(layer => {
    if (layer.id !== UNIT_LINES_LAYER_ID || !hasContacts) return [layer];
    const contacts = {
      ...layer,
      'id': CONTACTS_LAYER_ID,
      'source': 'structures',
      'source-layer': 'contacts',
    } as LayerSpecification;
    return [withVisibility(layer), withVisibility(contacts)];
  });
  const waysIndex = layers.findIndex(l => 'source' in l && l.source === 'ways');
  const index = waysIndex === -1 ? layers.length : waysIndex;
  return {
    ...style,
    sources: {
      ...style.sources,
      structures: {
        type: 'vector',
        tiles: ['pmtiles://structures/{z}/{x}/{y}'],
        maxzoom: maxZoom,
      },
    },
    layers: [
      ...layers.slice(0, index),
      ...tileLayers.map(keepInTiles),
      ...structureLayers,
      ...layers.slice(index),
    ],
  };
}

// Groups with anything to show, for tiles with these layers
export function structureGroups(tileLayers: string[]): StructureGroup[] {
  const groups: StructureGroup[] = [];
  if (tileLayers.includes('faults') || tileLayers.includes('folds')) groups.push('faults');
  if (tileLayers.includes('dips')) groups.push('dips');
  return groups;
}
