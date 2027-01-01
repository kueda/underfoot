import type { RoadGroup, useMapType } from '../useAppStore';
import { roadLine } from './mapStyles';

const WIDTH = 36;
const HEIGHT = 24;

// What a group of roads looks like on a map, for its legend
export default function RoadSymbol({ group, mapType }: {
  group: RoadGroup;
  mapType: ReturnType<typeof useMapType>;
}) {
  const { color, width, dash } = roadLine(group, mapType);
  return (
    <svg className="LegendSymbol" width={WIDTH} height={HEIGHT} aria-hidden>
      <line
        x1={2}
        x2={WIDTH - 2}
        y1={HEIGHT / 2}
        y2={HEIGHT / 2}
        stroke={color}
        strokeWidth={width}
        strokeDasharray={dash?.map(length => length * width).join(' ')}
      />
    </svg>
  );
}
