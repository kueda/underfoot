import { capitalize } from 'lodash';

type Properties = Record<string, unknown>;

export interface Structure {
  // Name of its layer in the tiles
  layer: string;
  properties: Properties;
}

const COMPASS_POINTS = [
  { short: 'N', long: 'north' },
  { short: 'NE', long: 'northeast' },
  { short: 'E', long: 'east' },
  { short: 'SE', long: 'southeast' },
  { short: 'S', long: 'south' },
  { short: 'SW', long: 'southwest' },
  { short: 'W', long: 'west' },
  { short: 'NW', long: 'northwest' },
];

function compassPoint(degrees: number) {
  return COMPASS_POINTS[Math.round((((degrees % 360) + 360) % 360) / 45) % 8];
}

// Which way the layers at a measurement dip, which is 90 degrees clockwise from
// strike
function dipDirection({ strike }: Properties) {
  return compassPoint(Number(strike) + 90);
}

// Short enough for the header of the bottom sheet
export function structureTitle({ layer, properties }: Structure) {
  if (layer === 'faults') {
    const kind = [properties.slip, properties.type].filter(Boolean).join(' ');
    return capitalize(`${kind} fault`.trim());
  }
  if (layer === 'folds') {
    return capitalize(`${properties.overturned ? 'overturned ' : ''}${String(properties.type)}`);
  }
  if (properties.dip === 0) return 'Horizontal layers';
  if (properties.dip === 90) return 'Vertical layers';
  return `Dips ${Number(properties.dip)}° ${dipDirection(properties).short}`;
}

const CERTAINTY: Record<string, string> = {
  approximate: 'Its location is approximate.',
  inferred: 'Its location is inferred.',
  concealed: 'It\'s hidden here beneath younger rocks, sediment, or water.',
};

const FAULT_TYPES: Record<string, string> = {
  'thrust': 'One side was pushed up and over the other at a low angle.',
  'reverse': 'One side was pushed up and over the other at a steep angle.',
  'normal': 'One side dropped down along the other as they were pulled apart.',
  'strike-slip': 'The two sides slid past each other sideways.',
};

const SLIPS: Record<string, string> = {
  'left-lateral': 'From either side, the other side moved to the left.',
  'right-lateral': 'From either side, the other side moved to the right.',
};

function faultSentences({ type, slip, dip_side: dipSide }: Properties) {
  return [
    FAULT_TYPES[String(type)]
    ?? 'A break where rocks moved past each other. The source doesn\'t say how they moved.',
    SLIPS[String(slip)],
    dipSide && 'The triangles are on the side that was pushed up, and the fault slopes down in that direction.',
  ];
}

function foldSentences({ type, overturned }: Properties) {
  const [bend, slope] = type === 'anticline'
    ? ['arch up', 'down and away from this line on both sides']
    : ['sag down', 'down toward this line from both sides'];
  if (overturned) {
    return [`Layers of rock ${bend} here, and one side was bent so far that its layers are upside down.`];
  }
  return [`Layers of rock ${bend} here, sloping ${slope}.`];
}

function dipSentences({ type, strike, dip, overturned, approximate }: Properties) {
  const degrees = Number(strike);
  const line = `${compassPoint(degrees).long}–${compassPoint(degrees + 180).long} (strike ${degrees}°)`;
  const isBedding = !type || type === 'bedding';
  const subject = isBedding ? 'The layers of rock here' : `The ${type as string} here`;
  let slope: string;
  if (dip === 0) slope = `${subject} ${isBedding ? 'are' : 'is'} horizontal.`;
  else if (dip === 90) slope = `${subject} ${isBedding ? 'are' : 'is'} vertical and ${isBedding ? 'run' : 'runs'} ${line}.`;
  else {
    slope = `${subject} ${isBedding ? 'slope' : 'slopes'} down to the ${dipDirection({ strike }).long} at ${Number(dip)}° from horizontal and ${isBedding ? 'run' : 'runs'} ${line}.`;
  }
  return [
    slope,
    overturned && 'They\'ve been tilted so far that they\'re upside down.',
    approximate && 'This measurement is approximate.',
  ];
}

// A few sentences explaining what a structure is
export function structureDescription({ layer, properties }: Structure) {
  let sentences: unknown[];
  if (layer === 'faults') sentences = faultSentences(properties);
  else if (layer === 'folds') sentences = foldSentences(properties);
  else return dipSentences(properties).filter(Boolean).join(' ');
  return [
    ...sentences,
    CERTAINTY[String(properties.certainty)],
    properties.queried && 'The source marks it as questionable.',
  ].filter(Boolean).join(' ');
}
