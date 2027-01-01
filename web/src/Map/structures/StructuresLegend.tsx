import type { Structure } from './describe';
import StructureSymbol from './StructureSymbol';

interface Entry {
  // An example of what the symbol is for
  properties: Structure['properties'];
  text: string;
}

// What the symbols on the map mean, by layer in the tiles. This only has what
// looks different on the map, so it doesn't have every type of fault.
const ENTRIES: Record<string, Entry[]> = {
  faults: [
    { properties: { certainty: 'certain' }, text: 'Fault' },
    { properties: { certainty: 'approximate' }, text: 'Location approximate or inferred' },
    {
      properties: { certainty: 'concealed' },
      text: 'Hidden beneath younger rocks, sediment, or water',
    },
    {
      properties: { type: 'thrust', dip_side: 'right' },
      text: 'Thrust or reverse fault, with triangles on the side that was pushed up',
    },
  ],
  folds: [
    { properties: { type: 'anticline' }, text: 'Anticline, where layers arch up' },
    { properties: { type: 'syncline' }, text: 'Syncline, where layers sag down' },
  ],
  dips: [
    // StrikeAndDipInfo explains the parts of these symbols
    { properties: { strike: 0, dip: 45 }, text: 'Sloping layers' },
    {
      properties: { strike: 0, dip: 45, overturned: true },
      text: 'Layers tilted so far that they\'re upside down',
    },
    { properties: { strike: 0, dip: 90 }, text: 'Vertical layers' },
    { properties: { strike: 0, dip: 0 }, text: 'Horizontal layers' },
  ],
};

// Explains the symbols for one layer of structures
export default function StructuresLegend({ layer }: { layer: string }) {
  return (
    <ul className="StructuresLegend">
      {ENTRIES[layer].map(({ properties, text }) => (
        <li key={text}>
          <StructureSymbol structure={{ layer, properties }} />
          <span>{text}</span>
        </li>
      ))}
    </ul>
  );
}
