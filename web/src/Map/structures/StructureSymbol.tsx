import { type PatternShape, patternUrl } from '../pattern';
import type { Structure } from './describe';
import { FAULT_COLOR, FOLD_COLOR, STRUCTURE_SYMBOLS, dipImage, lineStyle } from './styles';

// Images for the map are drawn in squares of these sizes
const ARROWS_SIZE = 24;
const DIP_SIZE = 24;
const TOOTH_SIZE = 16;

const WIDTH = 36;
const HEIGHT = 24;

function SymbolImage({ name, size, x, transform }: {
  name: string;
  size: number;
  // Of its center
  x: number;
  transform?: string;
}) {
  const { shape, color }: { shape: PatternShape; color: string } = STRUCTURE_SYMBOLS[name];
  return (
    <image
      href={patternUrl(shape, color)}
      x={x - size / 2}
      y={(HEIGHT - size) / 2}
      width={size}
      height={size}
      transform={transform}
    />
  );
}

// What a structure looks like on the map when north is up, except that faults
// and folds always run left to right. It's for showing next to text that says
// what the structure is.
export default function StructureSymbol({ structure: { layer, properties } }: {
  structure: Structure;
}) {
  if (layer === 'dips') {
    return (
      <svg className="StructureSymbol" width={DIP_SIZE} height={HEIGHT} aria-hidden>
        <SymbolImage
          name={dipImage(properties)}
          size={DIP_SIZE}
          x={DIP_SIZE / 2}
          transform={`rotate(${Number(properties.strike)} ${DIP_SIZE / 2} ${HEIGHT / 2})`}
        />
      </svg>
    );
  }
  const center = WIDTH / 2;
  const isFault = layer === 'faults';
  const lineWidth = isFault ? 2 : 1.5;
  const { dash, cap } = lineStyle(properties.certainty);
  const isSolid = dash[1] === 0;
  return (
    <svg className="StructureSymbol" width={WIDTH} height={HEIGHT} aria-hidden>
      {/* Under the line, so their outlines don't cut into its dashes */}
      { isFault && Boolean(properties.dip_side) && [center - 8, center + 8].map(x => (
        <SymbolImage key={x} name="fault-tooth" size={TOOTH_SIZE} x={x} />
      )) }
      <line
        x1={2}
        x2={WIDTH - 2}
        y1={HEIGHT / 2}
        y2={HEIGHT / 2}
        stroke={isFault ? FAULT_COLOR : FOLD_COLOR}
        strokeWidth={lineWidth}
        strokeLinecap={cap}
        strokeDasharray={isSolid ? undefined : dash.map(length => length * lineWidth).join(' ')}
      />
      { !isFault && <SymbolImage name={String(properties.type)} size={ARROWS_SIZE} x={center} /> }
    </svg>
  );
}
