import type {
  DataDrivenPropertyValueSpecification,
  ExpressionFilterSpecification,
  FillLayerSpecification,
  LayerSpecification,
  LineLayerSpecification,
  SourceSpecification,
  StyleSpecification,
  SymbolLayerSpecification,
} from 'maplibre-gl';

import type { RoadGroup } from '../useAppStore';
import {
  NO_TRACE_FILTER,
  TRACE_COLORS,
  TRACE_LAYER_IDS,
  TraceDirection,
} from './flowTrace';
import type { PatternShape } from './pattern';
import {
  HIGHWAY_LINKS,
  MAJOR_HIGHWAYS,
  ROAD_GROUP_LAYERS,
  ROAD_LABELS_LAYER_ID,
  TRAILS,
} from './roads';
import { STRUCTURE_SYMBOLS, UNIT_LINES_LAYER_ID } from './structures/styles';

const COLORS = {
  artificialWater: '#FF7F00',
  // Light so that lines on the water map, like waterways and flow traces,
  // contrast with it, including for people with red-green color blindness
  land: '#F4F1EA',
  // Place and mountain range names are translucent dark text with a white
  // halo, so they stay in the background but read on light land and rock
  // units as well as dark ones
  placeLabel: 'rgba(0,0,0,0.55)',
  rangeLabel: 'rgba(0,0,0,0.35)',
  road: '#505050',
  roadLabel: '#000000',
  // Dark enough to see on the land, but not so dark that it looks like the
  // upstream trace with red-green color blindness
  watershedBoundary: '#B8A88A',
  water: '#1F78B4',
};

// How faded the water and roads look while a trace is showing, so traces
// stand out whatever colors someone can see
const FADED_OPACITY = 0.4;

// What a color looks like at an opacity over the land. Fading lines with this
// color instead of with opacity avoids darker spots where the ends of
// translucent lines overlap.
function fadedOverLand(color: string, opacity = FADED_OPACITY) {
  const channels = (hex: string) => [1, 3, 5].map(i => parseInt(hex.slice(i, i + 2), 16));
  const land = channels(COLORS.land);
  const faded = channels(color).map(
    (channel, i) => Math.round(opacity * channel + (1 - opacity) * land[i]),
  );
  return `rgb(${faded.join(',')})`;
}

// Roads on the water map are lighter than on the rocks map so they compete
// less with the water, but not so light that they look like contours
const WATER_MAP_ROAD_OPACITY = 0.65;

const WATER_MAP_COLORS = {
  road: fadedOverLand(COLORS.road, WATER_MAP_ROAD_OPACITY),
  roadLabel: fadedOverLand(COLORS.roadLabel, WATER_MAP_ROAD_OPACITY),
};

// Like the glaciers on the USGS geologic map of Alaska: very light blue with
// blue dots
const ICE_COLOR = 'rgb(238,247,253)';
const ICE_DOT_COLOR = 'rgb(108,186,236)';

const NO_STYLE: StyleSpecification = {
  version: 8,
  sources: {},
  layers: [],
};

const waysLayers: LayerSpecification[] = [
  {
    'id': 'ways',
    'source': 'ways',
    'source-layer': 'underfoot_ways',
    'type': 'line',
    'filter': ['match', ['get', 'highway'], [...MAJOR_HIGHWAYS, ...HIGHWAY_LINKS, 'secondary', 'tertiary', ...TRAILS], false, true],
    'paint': {
      'line-color': COLORS.road,
      'line-width': 1.6,
    },
  },
  {
    'id': 'highway-links',
    'source': 'ways',
    'source-layer': 'underfoot_ways',
    'type': 'line',
    'filter': ['match', ['get', 'highway'], HIGHWAY_LINKS, true, false],
    'paint': {
      'line-color': COLORS.road,
      'line-width': 1.6,
    },
  },
  {
    'id': 'highways',
    'source': 'ways',
    'source-layer': 'underfoot_ways',
    'type': 'line',
    'filter': ['match', ['get', 'highway'], MAJOR_HIGHWAYS, true, false],
    'paint': {
      'line-color': COLORS.road,
      'line-width': 3,
    },
  },
  {
    'id': 'roads',
    'source': 'ways',
    'source-layer': 'underfoot_ways',
    'type': 'line',
    'filter': ['match', ['get', 'highway'], ['secondary', 'tertiary'], true, false],
    'paint': {
      'line-color': COLORS.road,
      'line-width': 1.6,
    },
  },
  {
    'id': 'trails',
    'source': 'ways',
    'source-layer': 'underfoot_ways',
    'type': 'line',
    'filter': ['match', ['get', 'highway'], TRAILS, true, false],
    'paint': {
      'line-color': COLORS.road,
      'line-width': 1.6,
      'line-dasharray': [2, 1],
    },
  },
  {
    'id': ROAD_LABELS_LAYER_ID,
    'source': 'ways',
    'source-layer': 'underfoot_ways',
    'type': 'symbol',
    'paint': {
      'text-color': COLORS.roadLabel,
      'text-halo-color': 'white',
      'text-halo-width': 1,
    },
    'layout': {
      'symbol-placement': 'line',
      'text-size': 10,
      'text-field': ['get', 'name'],
      'text-font': ['Noto Sans Bold'],
    },
  },
];

const waterMapWaysLayers: LayerSpecification[] = waysLayers.map(layer => {
  if (layer.type === 'line') {
    return { ...layer, paint: { ...layer.paint, 'line-color': WATER_MAP_COLORS.road } };
  }
  if (layer.type === 'symbol') {
    return { ...layer, paint: { ...layer.paint, 'text-color': WATER_MAP_COLORS.roadLabel } };
  }
  return layer;
});

const contours100Filter: ExpressionFilterSpecification = [
  '==',
  ['%', ['get', 'elevation'], 100],
  0,
];

const contourLayers: LayerSpecification[] = [
  {
    'id': 'contours100',
    'source': 'contours',
    'source-layer': 'contours',
    'type': 'line',
    'minzoom': 10,
    'paint': {
      'line-color': 'rgba(0,0,0,0.2)',
      'line-width': 1,
    },
    'filter': contours100Filter,
  },
  {
    'id': 'contours100-labels',
    'source': 'contours',
    'source-layer': 'contours',
    'type': 'symbol',
    'minzoom': 10,
    'paint': {
      'text-color': 'rgba(0,0,0,0.2)',
    },
    'layout': {
      'symbol-placement': 'line',
      'text-size': 8,
      'text-field': ['concat', ['get', 'elevation'], ' m'],
      'text-offset': [0, 0.8],
      'text-font': ['Noto Sans Bold'],
    },
    'filter': contours100Filter,
  },
  {
    'id': 'contours',
    'source': 'contours',
    'source-layer': 'contours',
    'type': 'line',
    'minzoom': 12,
    'paint': {
      'line-color': 'rgba(0,0,0,0.08)',
      'line-width': 1,
    },
    'filter': [
      '!=',
      ['%', ['get', 'elevation'], 100],
      0,
    ],
  },
];

const placeNodeSymbolSortKey: DataDrivenPropertyValueSpecification<number> = [
  '*', ['get', 'population'], -1,
];
const contextLayers: LayerSpecification[] = [
  {
    'id': 'villages',
    'source': 'context',
    'source-layer': 'underfoot_place_nodes',
    'type': 'symbol',
    'paint': {
      'text-color': COLORS.placeLabel,
      'text-halo-color': 'white',
      'text-halo-width': 1.5,
    },
    'layout': {
      'text-size': 12,
      'text-field': ['get', 'name'],
      'text-font': ['Noto Sans Bold'],
      'symbol-sort-key': placeNodeSymbolSortKey,
    },
    'filter': ['match', ['get', 'place'], ['village', 'hamlet'], true, false],
    'minzoom': 10,
    'maxzoom': 13,
  },
  {
    'id': 'towns',
    'source': 'context',
    'source-layer': 'underfoot_place_nodes',
    'type': 'symbol',
    'paint': {
      'text-color': COLORS.placeLabel,
      'text-halo-color': 'white',
      'text-halo-width': 1.5,
    },
    'layout': {
      'text-size': 13,
      'text-field': ['get', 'name'],
      'text-font': ['Noto Sans Bold'],
      'symbol-sort-key': placeNodeSymbolSortKey,
    },
    'filter': ['match', ['get', 'place'], 'town', true, false],
    'minzoom': 10,
    'maxzoom': 12,
  },
  {
    'id': 'cities',
    'source': 'context',
    'source-layer': 'underfoot_place_nodes',
    'type': 'symbol',
    'paint': {
      'text-color': COLORS.placeLabel,
      'text-halo-color': 'white',
      'text-halo-width': 1.5,
    },
    'layout': {
      'text-size': 14,
      'text-field': ['get', 'name'],
      'text-font': ['Noto Sans Bold'],
      'symbol-sort-key': placeNodeSymbolSortKey,
    },
    'filter': ['match', ['get', 'place'], 'city', true, false],
    'maxzoom': 11,
  },
  {
    'id': 'peaks',
    'source': 'context',
    'source-layer': 'underfoot_natural_nodes',
    'type': 'symbol',
    'minzoom': 10,
    'filter': [
      'all',
      ['match', ['get', 'natural'], 'peak', true, false],
      [
        'any',
        ['>', ['length', ['get', 'name']], 0],
        ['>', ['to-number', ['get', 'elevation_m'], -1], 0],
      ],
    ],
    'layout': {
      'text-size': 12,
      'text-field': '▲',
      'text-font': ['Noto Sans Bold'],
      'text-padding': 0,
      'text-line-height': 0,
    },
    'paint': {
      'text-color': 'rgba(31.4%, 31.4%, 31.4%, 1.00)',
      'text-halo-color': 'white',
      'text-halo-width': 1,
    },
  },
  {
    'id': 'peaks-labels',
    'source': 'context',
    'source-layer': 'underfoot_natural_nodes',
    'type': 'symbol',
    'minzoom': 10,
    'filter': [
      'all',
      ['match', ['get', 'natural'], 'peak', true, false],
      [
        'any',
        ['>', ['length', ['get', 'name']], 0],
        ['>', ['to-number', ['get', 'elevation_m'], -1], 0],
      ],
    ],
    'layout': {
      'text-size': 10,
      'text-field': [
        'case',
        [
          'all',
          ['>', ['length', ['get', 'name']], 0],
          ['>', ['to-number', ['get', 'elevation_m'], -1], 0],
        ],
        [
          'concat',
          ['get', 'name'],
          '\n',
          ['round', ['to-number', ['get', 'elevation_m']]],
          ' m',
        ],
        [
          'coalesce',
          ['get', 'name'],
          ['to-string', ['round', ['to-number', ['get', 'elevation_m']]]],
        ],
      ],
      'text-font': ['Noto Sans Bold'],
      'text-offset': [0, 1.8],
      'text-max-width': 20,
    },
    'paint': {
      'text-color': 'rgba(31.4%, 31.4%, 31.4%, 1.00)',
      'text-halo-color': 'white',
      'text-halo-width': 1,
    },
  },
  {
    'id': 'springs',
    'source': 'context',
    'source-layer': 'underfoot_natural_nodes',
    'type': 'symbol',
    'minzoom': 12,
    'filter': ['match', ['get', 'natural'], 'spring', true, false],
    'layout': {
      'text-size': 12,
      'text-field': '⌇',
      'text-font': ['Noto Sans Bold'],
    },
    'paint': {
      'text-color': COLORS.water,
      'text-halo-color': 'white',
      'text-halo-width': 1,
    },
  },
  {
    'id': 'springs-labels',
    'source': 'context',
    'source-layer': 'underfoot_natural_nodes',
    'type': 'symbol',
    'minzoom': 12,
    'filter': ['match', ['get', 'natural'], 'spring', true, false],
    'layout': {
      'text-size': 10,
      'text-field': ['get', 'name'],
      'text-font': ['Noto Sans Bold'],
      'text-offset': [0, 2],
      'text-max-width': 20,
    },
    'paint': {
      'text-color': COLORS.water,
      'text-halo-color': 'white',
      'text-halo-width': 1,
    },
  },
  {
    'id': 'mountain-range-labels',
    'source': 'context',
    'source-layer': 'underfoot_natural_ways',
    'type': 'symbol',
    'layout': {
      'symbol-placement': 'line',
      'text-field': ['get', 'name'],
      'text-font': ['Noto Sans Bold'],
      'text-size': 16,
      'text-transform': 'uppercase',
      'text-letter-spacing': 0.9,
      'text-allow-overlap': true,
    },
    'paint': {
      'text-color': COLORS.rangeLabel,
      'text-halo-color': 'white',
      'text-halo-width': 1,
    },
  },
];

const COMMON_STYLE: StyleSpecification = {
  version: 8,
  glyphs: 'fonts/{fontstack}/{range}.pbf',
  sources: {},
  layers: [],
};

// Wording and link per https://osmfoundation.org/wiki/Licence/Attribution_Guidelines
const OSM_ATTRIBUTION
  = 'Other data © <a href="https://www.openstreetmap.org/copyright">OpenStreetMap</a> contributors';

const WAYS_SOURCE: SourceSpecification = {
  type: 'vector',
  tiles: ['pmtiles://ways/{z}/{x}/{y}'],
  attribution: OSM_ATTRIBUTION,
  maxzoom: 13,
};

const CONTOURS_SOURCE: SourceSpecification = {
  type: 'vector',
  tiles: ['pmtiles://contours/{z}/{x}/{y}'],
  attribution: 'Contours: <a href="https://registry.opendata.aws/terrain-tiles">Mapzen Terrain Tiles</a>',
  maxzoom: 14,
};

const CONTEXT_SOURCE: SourceSpecification = {
  type: 'vector',
  tiles: ['pmtiles://context/{z}/{x}/{y}'],
  attribution: OSM_ATTRIBUTION,
  maxzoom: 14,
};

const COMMON_SOURCES = {
  ways: WAYS_SOURCE,
  contours: CONTOURS_SOURCE,
  context: CONTEXT_SOURCE,
};

const WATER_SOURCE: SourceSpecification = {
  type: 'vector',
  // this is pmtiles://[[protocol key]]/{z}/{x}/{y}, so the file name we declared earlier gets used here
  tiles: ['pmtiles://water/{z}/{x}/{y}'],
  attribution: 'See details water source attribution',
  maxzoom: 14,
};

// Geologic sources usually stop at the shore, so the rocks map draws the sea
// from the water tiles under the units instead of leaving it blank
const SEA_LAYER_ID = 'sea';

const ROCK_STYLE: StyleSpecification = {
  ...COMMON_STYLE,
  sources: {
    rocks: {
      type: 'vector',
      // this is pmtiles://[[protocol key]]/{z}/{x}/{y}, so the file name we declared earlier gets used here
      tiles: ['pmtiles://rocks/{z}/{x}/{y}'],
      attribution: 'See details for rock source attribution',
      maxzoom: 14,
    },
    water: WATER_SOURCE,
    ...COMMON_SOURCES,
  },
  layers: [
    {
      'id': SEA_LAYER_ID,
      'source': 'water',
      'source-layer': 'waterbodies',
      'type': 'fill',
      'filter': ['==', ['get', 'type'], 'ocean/sea'],
      'paint': {
        'fill-color': COLORS.water,
      },
    },
    {
      'id': 'units',
      // Here we're using the key delcared in sources
      'source': 'rocks',
      // layername is embedded in the pmtiles
      'source-layer': 'rock_units',
      'type': 'fill',
      'paint': {
        // Every lithology but water has a contrast ratio of at least 3:1 with
        // roads and faults, the WCAG minimum for graphics, so lines show up on it
        'fill-color': [
          // https://maplibre.org/maplibre-style-spec/expressions/#match
          'match',

          // input
          ['get', 'lithology'],

          // mappings
          ['agglomerate', 'volcanic breccia', 'volcanoclastic breccia'], 'rgb(255,213,157)',
          ['alaskite', 'alkali-feldspar granite'], 'rgb(255,209,220)',
          ['alkali-feldspar rhyolite'], 'rgb(254,220,126)',
          ['alkali-feldspar syenite'], 'rgb(255,162,169)',
          ['alkali-feldspar trachyte'], 'rgb(254,183,134)',
          ['alkalic intrusive rock'], 'rgb(255,111,145)',
          ['alkalic volcanic rock'], 'rgb(250,165,122)',
          ['alkaline basalt'], 'rgb(233,165,99)',
          ['alluvial fan'], 'rgb(255,255,183)',
          ['alluvial terrace'], 'rgb(250,238,122)',
          ['alluvium', 'spring mound', 'surficial deposits'], 'rgb(255,255,137)',
          ['amphibole schist'], 'rgb(159,158,158)',
          ['amphibolite'], 'rgb(210,129,213)',
          ['andesite'], 'rgb(226,135,88)',
          ['ankaramite', 'basanite', 'benmoreite', 'tephrite', 'tephrite (basanite)'], 'rgb(196,148,129)',
          ['anorthosite'], 'rgb(255,149,174)',
          ['aplite'], 'rgb(255,193,183)',
          ['arenite'], 'rgb(166,252,170)',
          ['argillite'], 'rgb(225,240,216)',
          ['arkose'], 'rgb(105,207,156)',
          ['artificial'], 'pink',
          ['ash-flow tuff'], 'rgb(255,239,217)',
          ['augen gneiss', 'cataclasite'], 'rgb(181,182,143)',
          ['basalt', 'icelandite', 'mugearite', 'picrite'], 'rgb(221,179,151)',
          ['beach sand'], 'rgb(228,216,190)',
          ['bentonite'], 'rgb(192,208,192)',
          ['bimodal suite'], 'rgb(255,193,111)',
          ['biogenic material'], 'rgb(247,243,161)',
          ['biotite gneiss'], 'rgb(200,134,254)',
          ['black shale'], 'rgb(219,254,188)',
          ['blueschist'], 'rgb(192,192,192)',
          ['calc-silicate rock', 'silica-carbonate'], 'rgb(177,137,255)',
          ['calc-silicate schist'], 'rgb(182,182,206)',
          ['calcarenite'], 'rgb(154,206,254)',
          ['carbonate rock'], 'rgb(86,224,252)',
          ['chemical sedimentary rock'], 'rgb(205,222,255)',
          ['chert'], 'rgb(154,191,192)',
          ['clastic rock'], 'rgb(217,253,211)',
          ['clay or mud', 'clay'], 'rgb(255,219,103)',
          ['claystone'], 'rgb(213,230,204)',
          ['coal'], 'rgb(255,133,182)',
          ['coarse-grained mixed clastic rock'], 'rgb(165,170,173)',
          ['colluvium'], 'rgb(225,227,195)',
          ['conglomerate'], 'rgb(183,217,204)',
          ['coral'], 'rgb(255,204,153)',
          ['dacite'], 'rgb(254,205,172)',
          ['debris flow'], 'rgb(211,202,159)',
          ['delta'], 'rgb(255,250,200)',
          ['diabase'], 'rgb(255,156,137)',
          ['diorite'], 'rgb(243,163,139)',
          ['dolomite', 'dolostone', 'dolostone (dolomite)'], 'rgb(107,195,255)',
          ['dune sand'], 'rgb(224,210,180)',
          ['dunite'], 'rgb(255,151,147)',
          ['eclogite'], 'rgb(206,157,255)',
          ['eolian material'], 'rgb(224,197,158)',
          ['evaporite'], 'rgb(59,185,235)',
          ['exhalite'], 'rgb(217,194,163)',
          ['felsic gneiss'], 'rgb(224,188,254)',
          ['felsic metavolcanic rock'], 'rgb(255,141,255)',
          ['felsic volcanic rock'], 'rgb(244,139,0)',
          ['fine-grained mixed clastic rock'], 'rgb(149,255,202)',
          ['flaser gneiss'], 'rgb(212,140,128)',
          ['flood plain'], 'rgb(255,255,213)',
          ['gabbro'], 'rgb(233,147,190)',
          ['gabbroid'], 'rgb(242,148,115)',
          ['glacial drift'], 'rgb(191,167,67)',
          ['glacial outwash sediment'], 'rgb(255,223,133)',
          ['glacial-marine sediment'], 'rgb(254,219,46)',
          ['glaciolacustrine sediment'], 'rgb(254,226,88)',
          ['glassy volcanic rock'], 'rgb(255,195,228)',
          ['gneiss', 'phanerite', 'plutonic rock (phaneritic)'], 'rgb(236,214,254)',
          ['granite'], 'rgb(249,181,187)',
          ['granitic gneiss'], 'rgb(213,164,254)',
          ['granitoid', 'monzogranite'], 'rgb(235,144,159)',
          ['granodiorite'], 'rgb(244,116,185)',
          ['granofel', 'charnockite'], 'rgb(173,145,222)',
          ['granulite'], 'rgb(239,109,215)',
          ['gravel'], 'rgb(236,180,0)',
          ['graywacke'], 'rgb(184,234,195)',
          ['greenschist'], 'rgb(237,237,243)',
          ['greenstone'], 'rgb(30,199,52)',
          ['greisen'], 'rgb(182,156,230)',
          ['hawaiite'], 'rgb(255,192,131)',
          ['hornblendite'], 'rgb(255,148,113)',
          ['hornfels'], 'rgb(234,175,255)',
          ['ice'], ICE_COLOR,
          ['ignimbrite'], 'rgb(255,229,195)',
          ['intermediate metavolcanic rock'], 'rgb(255,173,146)',
          ['intermediate volcanic rock'], 'rgb(255,146,92)',
          ['intrusive carbonatite'], 'rgb(226,133,117)',
          ['iron formation'], 'rgb(185,149,152)',
          ['keratophyre'], 'rgb(227,150,97)',
          ['kimberlite'], 'rgb(238,146,125)',
          ['komatiite', 'ultramafitite'], 'rgb(255,117,68)',
          ['lahar'], 'rgb(220,213,180)',
          ['lake or marine sediment'], 'rgb(244,239,228)',
          ['lamprophyre'], 'rgb(255,146,204)',
          ['landslide'], 'rgb(201,190,137)',
          ['latite'], 'rgb(254,119,0)',
          ['lava flow'], 'rgb(255,162,39)',
          ['levee'], 'rgb(255,250,233)',
          ['limestone'], 'rgb(67,175,249)',
          ['loess'], 'rgb(245,225,189)',
          ['mafic gneiss'], 'rgb(204,183,255)',
          ['mafic metavolcanic rock'], 'rgb(255,159,197)',
          ['mafic volcanic rock'], 'rgb(228,135,63)',
          ['marble'], 'rgb(115,159,255)',
          ['mass wasting material'], 'rgb(207,187,143)',
          ['medium-grained mixed clastic rock'], 'rgb(146,168,103)',
          ['meta-argillite'], 'rgb(201,255,201)',
          ['metabasalt', 'meta-basalt'], 'rgb(211,138,150)',
          ['metaconglomerate', 'meta-conglomerate'], 'rgb(233,255,233)',
          ['metaluminous granite'], 'rgb(255,179,197)',
          ['metamorphic rock'], 'rgb(167,167,255)',
          ['metarhyolite', 'meta-rhyolite'], 'rgb(255,167,255)',
          ['metasedimentary rock'], 'rgb(125,255,125)',
          ['metavolcanic rock'], 'rgb(255,87,255)',
          ['mica schist'], 'rgb(177,177,177)',
          ['migmatite'], 'rgb(249,116,255)',
          ['mixed carbonate/clastic rock'], 'rgb(56,180,177)',
          ['mixed coal/clastic rock'], 'rgb(194,155,93)',
          ['mixed volcanic/clastic rock'], 'rgb(96,204,191)',
          ['monzodiorite'], 'rgb(255,169,157)',
          ['monzogabbro'], 'rgb(228,123,186)',
          ['monzonite'], 'rgb(228,129,146)',
          ['moraine'], 'rgb(255,238,191)',
          ['mud flat', 'mud'], 'rgb(228,208,190)',
          ['mudflow'], 'rgb(229,219,179)',
          ['mudstone'], 'rgb(207,239,223)',
          ['mylonite'], 'rgb(182,160,131)',
          ['mélange', 'melange'], 'rgb(187,192,197)',
          ['nepheline syenite'], 'rgb(232,127,141)',
          ['norite'], 'rgb(255,214,209)',
          ['novaculite'], 'rgb(192,174,182)',
          ['obsidian'], 'rgb(255,209,234)',
          ['oil shale'], 'rgb(187,255,221)',
          ['olistostrome'], 'rgb(141,190,205)',
          ['orthogneiss'], 'rgb(179,149,255)',
          ['orthoquartzite', 'quartz arenite'], 'rgb(203,239,206)',
          ['paragneiss'], 'rgb(184,184,255)',
          ['peat'], 'rgb(255,207,129)',
          ['pegmatite'], 'rgb(255,239,243)',
          ['pelitic schist', 'pelite'], 'rgb(202,202,220)',
          ['peralkaline granite'], 'rgb(230,149,152)',
          ['peraluminous granite'], 'rgb(248,190,174)',
          ['peridotite'], 'rgb(224,133,132)',
          ['phonolite'], 'rgb(191,158,136)',
          ['phosphorite'], 'rgb(191,227,220)',
          ['phyllite'], 'rgb(180,207,228)',
          ['phyllonite'], 'rgb(213,169,120)',
          ['playa'], 'rgb(241,229,223)',
          ['plutonic rock'], 'rgb(255,112,119)',
          ['porphyry'], 'rgb(255,225,232)',
          ['pumice'], 'rgb(255,229,243)',
          ['pyroclastic rock'], 'rgb(255,224,222)',
          ['pyroxenite'], 'rgb(255,136,128)',
          ['quartz diorite'], 'rgb(237,128,94)',
          ['quartz gabbro'], 'rgb(237,167,202)',
          ['quartz latite'], 'rgb(254,135,54)',
          ['quartz monzodiorite'], 'rgb(255,129,159)',
          ['quartz monzogabbro'], 'rgb(254,115,96)',
          ['quartz monzonite'], 'rgb(255,111,136)',
          ['quartz syenite'], 'rgb(255,133,108)',
          ['quartz-feldspar schist'], 'rgb(162,162,192)',
          ['quartzite'], 'rgb(159,255,159)',
          ['residuum'], 'rgb(255,227,137)',
          ['rhyodacite'], 'rgb(254,198,42)',
          ['rhyolite'], 'rgb(254,204,104)',
          ['sand sheet'], 'rgb(219,204,169)',
          ['sand'], 'rgb(255,203,35)',
          ['sandstone'], 'rgb(205,255,217)',
          ['schist'], 'rgb(219,219,231)',
          ['sedimentary breccia', 'breccia'], 'rgb(167,186,134)',
          ['sedimentary rock', 'diatomite'], 'rgb(146,220,183)',
          ['serpentinite'], 'rgb(105,178,101)',
          ['shale'], 'rgb(172,228,200)',
          ['silt'], 'rgb(255,211,69)',
          ['siltstone'], 'rgb(214,254,154)',
          ['skarn'], 'rgb(153,148,241)',
          ['slate'], 'rgb(230,205,255)',
          ['spilite'], 'rgb(217,133,165)',
          ['stratified glacial sediment'], 'rgb(255,229,157)',
          ['sub/supra-glacial sediment'], 'rgb(254,230,112)',
          ['subaluminous granite'], 'rgb(254,114,108)',
          ['syenite'], 'rgb(252,110,164)',
          ['talus'], 'rgb(188,175,108)',
          ['tectonic breccia'], 'rgb(176,167,120)',
          ['tectonic mélange'], 'rgb(208,203,176)',
          ['tectonite'], 'rgb(190,152,113)',
          ['terrace'], 'rgb(255,246,217)',
          ['tholeiite'], 'rgb(211,157,121)',
          ['till'], 'rgb(210,194,124)',
          ['tonalite'], 'rgb(252,182,182)',
          ['trachyandesite'], 'rgb(245,124,62)',
          ['trachybasalt'], 'rgb(236,213,198)',
          ['trachyte'], 'rgb(254,160,96)',
          ['troctolite'], 'rgb(255,191,206)',
          ['trondhjemite'], 'rgb(255,167,188)',
          ['tuff'], 'rgb(249,211,211)',
          ['ultramafic intrusive rock'], 'rgb(255,137,146)',
          ['unconsolidated material'], 'rgb(253,244,63)',
          ['vitrophyre'], 'rgb(255,195,248)',
          ['volcanic ash'], 'rgb(224,176,158)',
          ['volcanic carbonatite'], 'rgb(212,142,112)',
          ['volcanic rock'], 'rgb(255,183,222)',
          ['wacke'], 'rgb(189,219,241)',
          ['water'], COLORS.water,
          ['welded tuff'], 'rgb(255,243,201)',

          // default
          '#000000',
        ],
      },
    },
    {
      'id': 'units-ice',
      'source': 'rocks',
      'source-layer': 'rock_units',
      'type': 'fill',
      'filter': ['==', ['get', 'lithology'], 'ice'],
      'paint': {
        'fill-pattern': 'ice-dots',
      },
    },
    {
      'id': UNIT_LINES_LAYER_ID,
      'source': 'rocks',
      'minzoom': 12,
      'source-layer': 'rock_units',
      'type': 'line',
      'paint': {
        'line-color': 'rgba(255,255,255,0.9)',
        'line-width': 1.5,
      },
    },
    ...contourLayers,
    ...waysLayers,
    ...contextLayers,
  ],
};

// One value for natural waterways and another for man-made ones, like canals
// and culverts. NHD's "artificial" waterways aren't man-made in that sense:
// they're paths the map makers drew to carry flow through a lake or wide
// river, so they get the natural value and don't show up as orange lines
// across the water.
function byWaterwayNaturalness(
  natural: string,
  artificial: string,
): DataDrivenPropertyValueSpecification<string> {
  return [
    // https://maplibre.org/maplibre-style-spec/expressions/#case
    'case',

    // condition
    ['all',
      ['==', ['get', 'is_natural'], 0],
      ['!=', ['get', 'type'], 'artificial'],
    ],

    // output when the condition is true
    artificial,

    // fallback
    natural,
  ];
}

// How strong the water color is in swamps and marshes, so they look wet but
// not like open water. A lighter blue instead of a green, which could look
// like the upstream trace. Pale enough for the marsh tufts on top to read.
const SWAMP_OPACITY = 0.2;

// Floodplains, like the flood pools behind dams, are dry most of the time
// and often full of roads and houses, so they get just a hint of water (#83)
const FLOODPLAIN_OPACITY = 0.1;

function byWaterbodyType(
  openWater: string,
  swamp: string,
  floodplain: string,
): DataDrivenPropertyValueSpecification<string> {
  return [
    'match',
    ['get', 'type'],
    'swamp/marsh', swamp,
    'floodplain', floodplain,
    openWater,
  ];
}

const WATERBODIES_COLOR_EXP = byWaterbodyType(
  COLORS.water,
  fadedOverLand(COLORS.water, SWAMP_OPACITY),
  fadedOverLand(COLORS.water, FLOODPLAIN_OPACITY),
);

const FADED_WATERBODIES_COLOR_EXP = byWaterbodyType(
  fadedOverLand(COLORS.water),
  fadedOverLand(COLORS.water, SWAMP_OPACITY * FADED_OPACITY),
  fadedOverLand(COLORS.water, FLOODPLAIN_OPACITY * FADED_OPACITY),
);

const FLOODPLAIN_LAYER_ID = 'waterbodies-floodplain';
const FLOODPLAIN_OUTLINE_LAYER_ID = 'waterbodies-floodplain-outline';
const FLOODPLAIN_FILTER: ExpressionFilterSpecification = ['==', ['get', 'type'], 'floodplain'];

const MARSH_FILL_LAYER_ID = 'waterbodies-marsh-fill';
const MARSH_LAYER_ID = 'waterbodies-marsh';
const MARSH_FILTER: ExpressionFilterSpecification = ['==', ['get', 'type'], 'swamp/marsh'];

// How strong the water color is in marsh tufts, so they mark the marsh
// without competing with the waterways drawn over it
const MARSH_TUFT_OPACITY = 0.55;

// Images Map.tsx draws for patterns when the map asks for them, like the
// tufts in marshes on USGS topo maps
const PATTERNS: Record<string, { shape: PatternShape; color: string }> = {
  'ice-dots': { shape: 'ice-dots', color: ICE_DOT_COLOR },
  'marsh-tufts': {
    shape: 'marsh-tufts',
    color: fadedOverLand(COLORS.water, MARSH_TUFT_OPACITY),
  },
  'marsh-tufts-faded': {
    shape: 'marsh-tufts',
    color: fadedOverLand(COLORS.water, MARSH_TUFT_OPACITY * FADED_OPACITY),
  },
  ...STRUCTURE_SYMBOLS,
};

const WATERWAYS_COLOR_EXP = byWaterwayNaturalness(COLORS.water, COLORS.artificialWater);

const FADED_WATERWAYS_COLOR_EXP = byWaterwayNaturalness(
  fadedOverLand(COLORS.water),
  fadedOverLand(COLORS.artificialWater),
);

// NHD says how often water flows in a waterway or fills a waterbody:
// perennial ones have water all year, intermittent ones for part of the year,
// and ephemeral ones only right after rain or snowmelt. Features that don't
// say, like TIGER's, are drawn like perennial ones.
//
// Zero-length dashes with round caps draw dots, so intermittent waterways get
// a dash-dot pattern and ephemeral ones get dots, both of which look less like
// the evenly dashed trails than plain dashes do. Round caps also add half the
// line width to each end of a dash and take it from the gaps around it.
//
// A match expression needs all its arrays to be the same length, so the
// shorter patterns repeat themselves.
const INTERMITTENT_DASHES = [3, 2.5, 0, 2.5];
const EPHEMERAL_DASHES = [0, 3, 0, 3];
// A pattern with no gap, since a match expression needs a value for every case
const SOLID_DASHES = [1, 0, 1, 0];

const WATERWAYS_DASHARRAY_EXP: DataDrivenPropertyValueSpecification<number[]> = [
  'match',
  ['get', 'permanence'],
  'intermittent', ['literal', INTERMITTENT_DASHES],
  'ephemeral', ['literal', EPHEMERAL_DASHES],
  ['literal', SOLID_DASHES],
];

// Ephemeral washes cover arid places so densely that they'd otherwise
// overwhelm the few waterways that actually have water in them
const WATERWAYS_WIDTH_EXP: DataDrivenPropertyValueSpecification<number> = [
  'match',
  ['get', 'permanence'],
  'ephemeral', 1.5,
  2,
];

// Round caps draw the dots in the intermittent and ephemeral patterns
const WATERWAYS_CAP_EXP: DataDrivenPropertyValueSpecification<'butt' | 'round' | 'square'> = [
  'match',
  ['get', 'permanence'],
  ['intermittent', 'ephemeral'], 'round',
  'butt',
];

const WATERBODIES_OPACITY_EXP: DataDrivenPropertyValueSpecification<number> = [
  'match',
  ['get', 'permanence'],
  'intermittent', 0.5,
  'ephemeral', 0.25,
  1,
];

const WATERBODIES_NONPERENNIAL_OUTLINE_LAYER_ID = 'waterbodies-nonperennial-outline';

// Floodplains only have water in floods, like ephemeral waterways after rain
const FLOODPLAIN_OUTLINE_OPACITY = 0.6;
const FLOODPLAIN_OUTLINE_COLOR = fadedOverLand(COLORS.water, FLOODPLAIN_OUTLINE_OPACITY);

const WATERWAY_ARROWS_LAYER_ID = 'waterways-arrows';

// The map font has these triangles but not the Unicode arrows
const FLOW_ARROW = '▶';
const ARTIFICIAL_FLOW_ARROW = '►';

// Layout for arrows along waterways that point in the direction of flow,
// since waterways with flow labels are drawn from upstream to downstream.
// padding is how much room each arrow needs around it.
function flowArrowLayout(
  size: number,
  padding: number,
  text: DataDrivenPropertyValueSpecification<string> = FLOW_ARROW,
): SymbolLayerSpecification['layout'] {
  return {
    'symbol-placement': 'line',
    'symbol-spacing': 100,
    'text-field': text,
    'text-font': ['Noto Sans Bold'],
    'text-size': size,
    // MapLibre would otherwise turn arrows on westward waterways around so
    // they read upright
    'text-keep-upright': false,
    // A single character can't distort around a bend, so place arrows on
    // wiggly waterways too
    'text-max-angle': 180,
    'text-padding': padding,
    // Arrows never hide labels
    'text-ignore-placement': true,
  };
}

interface FadingPaint {
  layer: string;
  property: 'fill-color' | 'fill-pattern' | 'line-color' | 'text-color';
  color: DataDrivenPropertyValueSpecification<string>;
  faded: DataDrivenPropertyValueSpecification<string>;
}

// Colors that fade while a trace is showing, so traces stand out whatever
// colors someone can see. Map.tsx swaps in the faded colors while tracing and
// swaps the colors back after.
const TRACE_FADING_PAINT: FadingPaint[] = [
  {
    layer: 'waterbodies',
    property: 'fill-color',
    color: WATERBODIES_COLOR_EXP,
    faded: FADED_WATERBODIES_COLOR_EXP,
  },
  {
    layer: FLOODPLAIN_LAYER_ID,
    property: 'fill-color',
    color: WATERBODIES_COLOR_EXP,
    faded: FADED_WATERBODIES_COLOR_EXP,
  },
  {
    layer: FLOODPLAIN_OUTLINE_LAYER_ID,
    property: 'line-color',
    color: FLOODPLAIN_OUTLINE_COLOR,
    faded: fadedOverLand(COLORS.water, FLOODPLAIN_OUTLINE_OPACITY * FADED_OPACITY),
  },
  {
    layer: MARSH_FILL_LAYER_ID,
    property: 'fill-color',
    color: WATERBODIES_COLOR_EXP,
    faded: FADED_WATERBODIES_COLOR_EXP,
  },
  {
    layer: MARSH_LAYER_ID,
    property: 'fill-pattern',
    color: 'marsh-tufts',
    faded: 'marsh-tufts-faded',
  },
  {
    layer: WATERBODIES_NONPERENNIAL_OUTLINE_LAYER_ID,
    property: 'line-color',
    color: COLORS.water,
    faded: fadedOverLand(COLORS.water),
  },
  {
    layer: 'waterways',
    property: 'line-color',
    color: WATERWAYS_COLOR_EXP,
    faded: FADED_WATERWAYS_COLOR_EXP,
  },
  {
    layer: WATERWAY_ARROWS_LAYER_ID,
    property: 'text-color',
    color: WATERWAYS_COLOR_EXP,
    faded: FADED_WATERWAYS_COLOR_EXP,
  },
  ...waterMapWaysLayers.filter(l => l.type === 'line').map(l => ({
    layer: l.id,
    property: 'line-color' as const,
    color: WATER_MAP_COLORS.road,
    faded: fadedOverLand(COLORS.road),
  })),
  {
    layer: ROAD_LABELS_LAYER_ID,
    property: 'text-color',
    color: WATER_MAP_COLORS.roadLabel,
    faded: fadedOverLand(COLORS.roadLabel),
  },
];

// Upstream traces can cover whole basins, where thick lines would run together
const TRACE_WIDTHS: Record<TraceDirection, number> = {
  downstream: 5,
  upstream: 3,
};

// Arrows bigger than each trace's line, so they read as arrowheads on it
// instead of gaps in it
const TRACE_ARROW_SIZES: Record<TraceDirection, number> = {
  downstream: 14,
  upstream: 11,
};

// Map.tsx sets the filter on a trace's line and arrows to show the trace
function traceLineLayer(direction: TraceDirection): LayerSpecification {
  return {
    'id': TRACE_LAYER_IDS[direction].line,
    'source': 'water',
    'source-layer': 'waterways',
    'type': 'line',
    'filter': NO_TRACE_FILTER,
    'layout': {
      'line-cap': 'round',
      'line-join': 'round',
    },
    'paint': {
      'line-width': TRACE_WIDTHS[direction],
      'line-color': TRACE_COLORS[direction],
    },
  };
}

function traceArrowsLayer(direction: TraceDirection): LayerSpecification {
  return {
    'id': TRACE_LAYER_IDS[direction].arrows,
    'source': 'water',
    'source-layer': 'waterways',
    'type': 'symbol',
    'filter': NO_TRACE_FILTER,
    // Enough room around each arrow that ones on short waterways don't crowd
    // each other
    'layout': flowArrowLayout(TRACE_ARROW_SIZES[direction], 20),
    'paint': {
      'text-color': TRACE_COLORS[direction],
      'text-halo-color': 'white',
      'text-halo-width': 1,
    },
  };
}

const WATER_STYLE: StyleSpecification = {
  ...COMMON_STYLE,
  sources: {
    water: WATER_SOURCE,
    ...COMMON_SOURCES,
  },
  layers: [
    {
      'id': 'watersheds',
      'source': 'water',
      // minzoom: 12,
      'source-layer': 'watersheds',
      'type': 'fill',
      'paint': {
        'fill-color': COLORS.land,
      },
    },
    {
      'id': 'watersheds-lines',
      'source': 'water',
      // minzoom: 12,
      'source-layer': 'watersheds',
      'type': 'line',
      'paint': {
        'line-color': COLORS.watershedBoundary,
        // Thick enough to tell apart from contours, which are about as light
        'line-width': 3,
      },
    },
    {
      // Under everything else in the waterbodies layer, since floodplains
      // cover the lakes and marshes in them
      'id': FLOODPLAIN_LAYER_ID,
      'source': 'water',
      'source-layer': 'waterbodies',
      'type': 'fill',
      'filter': FLOODPLAIN_FILTER,
      'paint': {
        'fill-color': WATERBODIES_COLOR_EXP,
      },
    },
    {
      // A fill this faint could look like a trace fading the map
      'id': FLOODPLAIN_OUTLINE_LAYER_ID,
      'source': 'water',
      'source-layer': 'waterbodies',
      'type': 'line',
      'filter': FLOODPLAIN_FILTER,
      'layout': {
        'line-cap': 'round',
      },
      'paint': {
        'line-color': FLOODPLAIN_OUTLINE_COLOR,
        'line-width': 1.5,
        'line-dasharray': EPHEMERAL_DASHES,
      },
    },
    {
      'id': MARSH_FILL_LAYER_ID,
      'source': 'water',
      'source-layer': 'waterbodies',
      'type': 'fill',
      'filter': MARSH_FILTER,
      'paint': {
        'fill-color': WATERBODIES_COLOR_EXP,
        'fill-opacity': WATERBODIES_OPACITY_EXP,
      },
    },
    {
      'id': MARSH_LAYER_ID,
      'source': 'water',
      'source-layer': 'waterbodies',
      'type': 'fill',
      // Zoomed out, tufts crowd in among all the other lines in big marshes
      'minzoom': 12,
      'filter': MARSH_FILTER,
      'paint': {
        'fill-pattern': 'marsh-tufts',
      },
    },
    {
      // Open water draws over marshes and their tufts, since big marshes can
      // cover the rivers and ponds in them, like OSM's marshes along the Napa
      // River
      'id': 'waterbodies',
      'source': 'water',
      'source-layer': 'waterbodies',
      'type': 'fill',
      'filter': ['all', ['!', MARSH_FILTER], ['!', FLOODPLAIN_FILTER]],
      'paint': {
        'fill-color': WATERBODIES_COLOR_EXP,
        'fill-opacity': WATERBODIES_OPACITY_EXP,
      },
    },
    {
      // Lighter fill alone could look like a trace fading the map. Dashed
      // like waterways that flow as often.
      'id': WATERBODIES_NONPERENNIAL_OUTLINE_LAYER_ID,
      'source': 'water',
      'source-layer': 'waterbodies',
      'type': 'line',
      'filter': ['in', ['get', 'permanence'], ['literal', ['intermittent', 'ephemeral']]],
      'layout': {
        'line-cap': 'round',
      },
      'paint': {
        'line-color': COLORS.water,
        'line-width': 1,
        'line-dasharray': WATERWAYS_DASHARRAY_EXP,
      },
    },
    {
      'id': 'waterways',
      'source': 'water',
      'source-layer': 'waterways',
      'type': 'line',
      'layout': {
        'line-cap': WATERWAYS_CAP_EXP,
      },
      'paint': {
        // 'line-color': '#1F78B4',
        'line-width': WATERWAYS_WIDTH_EXP,
        'line-color': WATERWAYS_COLOR_EXP,
        'line-dasharray': WATERWAYS_DASHARRAY_EXP,
      },
    },
    {
      'id': WATERWAY_ARROWS_LAYER_ID,
      'source': 'water',
      'source-layer': 'waterways',
      'type': 'symbol',
      // Zoomed out there are too many waterways for arrows to help
      'minzoom': 13,
      // Waterways from sources without flow data aren't drawn in the direction
      // of flow
      'filter': ['has', 'flow_pre'],
      // MapLibre's default padding, so arrows fit between street names.
      // MapLibre joins connected lines with the same text into one line that
      // keeps only one of their colors, so man-made waterways get a
      // different arrow to keep a culvert's color from spreading to the
      // natural creek it's part of.
      'layout': flowArrowLayout(
        10,
        2,
        byWaterwayNaturalness(FLOW_ARROW, ARTIFICIAL_FLOW_ARROW),
      ),
      'paint': {
        'text-color': WATERWAYS_COLOR_EXP,
      },
    },
    // Downstream traces draw on top of upstream ones, which can cover whole
    // basins
    traceLineLayer('upstream'),
    traceLineLayer('downstream'),
    ...contourLayers,
    ...waterMapWaysLayers,
    ...contextLayers,
    {
      'id': 'waterways-labels',
      'source': 'water',
      'source-layer': 'waterways',
      'type': 'symbol',
      'paint': {
        'text-halo-color': 'white',
        'text-halo-width': 1,
        'text-color': WATERWAYS_COLOR_EXP,
      },
      'layout': {
        'symbol-placement': 'line',
        'text-size': 10,
        'text-field': ['get', 'name'],
        'text-font': ['Noto Sans Bold'],
      },
    },
    // On top so MapLibre places them before labels, which would otherwise
    // crowd them out. They don't hide labels, so labels still show.
    traceArrowsLayer('upstream'),
    traceArrowsLayer('downstream'),
  ],
};

// The color the rocks map gives a lithology, for drawing units elsewhere
function lithologyColor(lithology: string) {
  const layer = ROCK_STYLE.layers.find(({ id }) => id === 'units') as FillLayerSpecification;
  // ['match', input, lithologies, color, lithologies, color, ..., default]
  const cases = (layer.paint?.['fill-color'] as unknown[]).slice(2);
  const index = cases.findIndex((labels, i) => (
    i % 2 === 0 && Array.isArray(labels) && labels.includes(lithology)
  ));
  return cases[index === -1 ? cases.length - 1 : index + 1] as string;
}

// How a map draws a group of roads, for drawing them elsewhere. Dashes are in
// multiples of the width.
function roadLine(group: RoadGroup, mapType: string) {
  const style = mapType === 'water' ? WATER_STYLE : ROCK_STYLE;
  const [layerId] = ROAD_GROUP_LAYERS[group];
  const { paint } = style.layers.find(({ id }) => id === layerId) as LineLayerSpecification;
  return {
    color: paint?.['line-color'] as string,
    width: paint?.['line-width'] as number,
    dash: paint?.['line-dasharray'] as number[] | undefined,
  };
}

export {
  NO_STYLE,
  PATTERNS,
  ROCK_STYLE,
  SEA_LAYER_ID,
  TRACE_FADING_PAINT,
  WATER_STYLE,
  WATERWAY_ARROWS_LAYER_ID,
  lithologyColor,
  roadLine,
};
