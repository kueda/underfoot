import { sortBy } from 'lodash';
import { type ReactNode, useLayoutEffect, useRef, useState } from 'react';

import { lithologyColor } from '../mapStyles';
import { CALLOUT_HEIGHT, CALLOUT_RADIUS, placeCallouts } from './callouts';
import type { ProfileDip } from './dips';
import { type Profile, distinctUnits, elevationAt, unitAt } from './profile';
import { formatDistance } from './format';

interface Props {
  profile: Profile;
  // The spot to mark, as a fraction of the way along the profile
  position: number;
  onPositionChange: (position: number) => void;
  // Shown next to the legend
  children?: ReactNode;
}

const SURFACE_COLOR = '#222222';
const FAULT_COLOR = '#d32f2f';
const TEXT_COLOR = '#222222';
const SCALE_COLOR = '#666666';

// In pixels. Room on the sides for the labels of the ends, above for the
// numbers of units, and below for the scale.
const SIDE_ROOM = 20;
const TOP_ROOM = CALLOUT_HEIGHT + CALLOUT_RADIUS + 2;
const BOTTOM_ROOM = 34;
const MAX_RELIEF_HEIGHT = 160;
const UNIT_BAND_HEIGHT = 14;
// Long enough to stick out of the band of units
const DIP_LENGTH = 20;
const DIP_SPACING = 12;

const KEYBOARD_STEP = 0.01;

function clamp(position: number) {
  return Math.min(Math.max(position, 0), 1);
}

// The longest round number of meters up to a maximum, like 500 for 730
function roundLength(max: number) {
  const power = 10 ** Math.floor(Math.log10(max));
  const multiple = [5, 2, 1].find(n => n * power <= max) ?? 1;
  return multiple * power;
}

function FaultSymbol({ x, y, concealed }: { x: number; y: number; concealed: boolean }) {
  return (
    <path
      className={`fault ${concealed ? 'concealed' : ''}`}
      d={`M${x} ${y - 2}l-6 -11h12z`}
      fill={concealed ? 'white' : FAULT_COLOR}
      stroke={FAULT_COLOR}
      strokeWidth={1.5}
      strokeLinejoin="round"
    />
  );
}

function DipSymbol({ x, y, right, down }: { x: number; y: number; right: number; down: number }) {
  return (
    <line
      className="dip"
      x1={x}
      y1={y}
      x2={x + right}
      y2={y + down}
      stroke={SURFACE_COLOR}
      strokeWidth={1.5}
    />
  );
}

// Draws the terrain along a line at true scale, with the units at the surface,
// numbered like they are in ProfileUnits, the faults that cross it, and the
// slopes of layers that were measured near it
export default function ProfileChart({
  profile, position, onPositionChange, children,
}: Props) {
  const containerRef = useRef<HTMLDivElement>(null);
  const [width, setWidth] = useState(0);
  const dragging = useRef(false);

  useLayoutEffect(() => {
    const container = containerRef.current;
    if (!container) return;
    const updateWidth = () => setWidth(container.clientWidth);
    updateWidth();
    const observer = new ResizeObserver(updateWidth);
    observer.observe(container);
    return () => observer.disconnect();
  }, []);

  const { length, units, faults } = profile;
  const elevations = profile.elevations ?? [0, 0];
  const highest = Math.max(...elevations);
  const relief = highest - Math.min(...elevations);
  // Pixels per meter, the same up as across, so narrower if it's too steep to
  // fit
  const scale = Math.max(
    Math.min((width - 2 * SIDE_ROOM) / length, MAX_RELIEF_HEIGHT / Math.max(relief, 1)),
    0,
  );
  const left = (width - length * scale) / 2;
  const height = TOP_ROOM + relief * scale + UNIT_BAND_HEIGHT + BOTTOM_ROOM;
  const xOf = (distance: number) => left + distance * scale;
  const yOf = (elevation: number) => TOP_ROOM + (highest - elevation) * scale;
  const surfaceY = (distance: number) => yOf(elevationAt(profile, distance) ?? 0);

  const surface = elevations.map((elevation, i) => ({
    distance: length * i / (elevations.length - 1),
    y: yOf(elevation),
  }));

  const distanceOf = (x: number) => clamp((x - left) / (length * scale)) * length;
  const middleOf = ({ start, end }: { start: number; end: number }) => xOf((start + end) / 2);
  const callouts = scale > 0
    ? placeCallouts(
      units.map(unit => ({ x: middleOf(unit), width: (unit.end - unit.start) * scale })),
      left,
      xOf(length),
      (from, to) => Math.min(
        surfaceY(distanceOf(from)),
        surfaceY(distanceOf(to)),
        ...surface.filter(({ distance }) => xOf(distance) > from && xOf(distance) < to)
          .map(({ y }) => y),
      ),
    )
    : [];
  const numbers = new Map(distinctUnits(profile).map(({ id }, i) => [id, i + 1]));
  const markedId = unitAt(profile, position * length)?.id;

  // A strip of color just under the surface
  function unitBand({ start, end }: { start: number; end: number }) {
    const top = [
      { distance: start, y: surfaceY(start) },
      ...surface.filter(({ distance }) => distance > start && distance < end),
      { distance: end, y: surfaceY(end) },
    ];
    return [
      ...top.map(({ distance, y }) => `${xOf(distance)},${y}`),
      ...top.reverse().map(({ distance, y }) => `${xOf(distance)},${y + UNIT_BAND_HEIGHT}`),
    ].join(' ');
  }

  // The ones closest to the line, if there isn't room for all of them
  const shownDips: ProfileDip[] = [];
  for (const dip of sortBy(profile.dips, 'offset')) {
    if (shownDips.every(({ distance }) => (
      Math.abs(distance - dip.distance) * scale >= DIP_SPACING
    ))) shownDips.push(dip);
  }

  // From the surface into the ground
  function dipLine({ distance, angle }: ProfileDip) {
    const x = xOf(distance);
    const y = surfaceY(distance);
    const right = Math.cos(angle) * DIP_LENGTH;
    const down = -Math.sin(angle) * DIP_LENGTH;
    const isUnderground = (sign: number) => (
      y + sign * down > surfaceY(distance + sign * right / scale)
    );
    const downhill = down < 0 ? -1 : 1;
    // Layers that aren't as steep as a hill go into it on the way up
    const sign = !isUnderground(downhill) && isUnderground(-downhill) ? -downhill : downhill;
    return { x, y, right: sign * right, down: sign * down };
  }

  function moveTo(event: React.PointerEvent<SVGSVGElement>) {
    const x = event.clientX - event.currentTarget.getBoundingClientRect().left;
    onPositionChange(distanceOf(x) / length);
  }

  function handleKeyDown(event: React.KeyboardEvent) {
    const newPosition = {
      ArrowLeft: position - KEYBOARD_STEP,
      ArrowDown: position - KEYBOARD_STEP,
      ArrowRight: position + KEYBOARD_STEP,
      ArrowUp: position + KEYBOARD_STEP,
      Home: 0,
      End: 1,
    }[event.key];
    if (newPosition === undefined) return;
    event.preventDefault();
    onPositionChange(clamp(newPosition));
  }

  const isConcealed = (fault: Profile['faults'][number]) => (
    fault.properties.certainty === 'concealed'
  );
  const hasFaults = faults.some(fault => !isConcealed(fault));
  const hasConcealedFaults = faults.some(isConcealed);
  const scaleBarLength = roundLength(length / 3);
  const scaleBarY = height - 12;

  return (
    <div className="ProfileChart" ref={containerRef}>
      { scale > 0 && (
        <svg
          width={width}
          height={height}
          role="slider"
          tabIndex={0}
          aria-label="Position along the profile"
          aria-valuemin={0}
          aria-valuemax={Math.round(length)}
          aria-valuenow={Math.round(position * length)}
          aria-valuetext={formatDistance(position * length)}
          // Otherwise dragging along the profile would drag the bottom sheet
          data-vaul-no-drag
          onKeyDown={handleKeyDown}
          onPointerDown={event => {
            dragging.current = true;
            // Keeps a drag going when it leaves the chart
            event.currentTarget.setPointerCapture?.(event.pointerId);
            moveTo(event);
          }}
          onPointerMove={event => {
            if (dragging.current) moveTo(event);
          }}
          onPointerUp={() => {
            dragging.current = false;
          }}
          onPointerCancel={() => {
            dragging.current = false;
          }}
        >
          { units.map(unit => (
            <polygon
              key={unit.start}
              points={unitBand(unit)}
              fill={lithologyColor(unit.lithology)}
            />
          ))}
          { units.filter(({ start }) => start > 0).map(({ start }) => (
            // Neighboring units can be the same color
            <line
              key={start}
              className="contact"
              x1={xOf(start)}
              x2={xOf(start)}
              y1={surfaceY(start)}
              y2={surfaceY(start) + UNIT_BAND_HEIGHT}
              stroke="white"
              strokeWidth={1.5}
            />
          ))}
          { sortBy(shownDips, 'distance').map(dip => (
            <DipSymbol key={`${dip.distance}/${dip.offset}`} {...dipLine(dip)} />
          ))}
          <polyline
            className="surface"
            points={surface.map(({ distance, y }) => `${xOf(distance)},${y}`).join(' ')}
            fill="none"
            stroke={SURFACE_COLOR}
            strokeWidth={2}
            strokeLinejoin="round"
          />
          { callouts.map((callout, i) => callout && (
            <line
              key={units[i].start}
              x1={middleOf(units[i])}
              x2={callout.x}
              y1={surfaceY((units[i].start + units[i].end) / 2)}
              y2={callout.y + CALLOUT_RADIUS}
              stroke={SCALE_COLOR}
            />
          ))}
          { faults.map((fault, i) => (
            <FaultSymbol
              key={i}
              x={xOf(fault.distance)}
              y={surfaceY(fault.distance)}
              concealed={isConcealed(fault)}
            />
          ))}
          { [{ label: 'A', distance: 0, x: left - 10 }, { label: 'B', distance: length, x: xOf(length) + 10 }]
            .map(({ label, distance, x }) => (
              <text
                key={label}
                x={x}
                y={surfaceY(distance) + 5}
                fill={TEXT_COLOR}
                fontSize={14}
                fontWeight="bold"
                textAnchor="middle"
              >
                {label}
              </text>
            ))}
          <line
            x1={xOf(position * length)}
            x2={xOf(position * length)}
            y1={4}
            y2={scaleBarY - 12}
            stroke={SURFACE_COLOR}
            strokeOpacity={0.4}
          />
          <circle
            cx={xOf(position * length)}
            cy={surfaceY(position * length)}
            r={6}
            fill={SURFACE_COLOR}
            stroke="white"
            strokeWidth={2}
          />
          { callouts.map((callout, i) => callout && (
            <g
              key={units[i].start}
              className={`callout ${units[i].id === markedId ? 'marked' : ''}`}
            >
              <circle cx={callout.x} cy={callout.y} r={CALLOUT_RADIUS} />
              <text x={callout.x} y={callout.y} dy="0.35em" textAnchor="middle">
                {numbers.get(units[i].id)}
              </text>
            </g>
          ))}
          <path
            d={`M${left} ${scaleBarY - 4}v8m0 -4h${scaleBarLength * scale}m0 -4v8`}
            stroke={SCALE_COLOR}
            fill="none"
          />
          <text
            x={left + scaleBarLength * scale + 8}
            y={scaleBarY + 4}
            fill={SCALE_COLOR}
            fontSize={12}
          >
            {formatDistance(scaleBarLength)}, same scale up and down
          </text>
        </svg>
      )}
      <div className="ProfileChartLegend">
        { hasFaults && (
          <div>
            <svg width={16} height={16}><FaultSymbol x={8} y={16} concealed={false} /></svg>
            <span>Fault</span>
          </div>
        )}
        { hasConcealedFaults && (
          <div>
            <svg width={16} height={16}><FaultSymbol x={8} y={16} concealed /></svg>
            <span>Concealed fault</span>
          </div>
        )}
        { shownDips.length > 0 && (
          <div>
            <svg width={16} height={16}><DipSymbol x={3} y={3} right={10} down={10} /></svg>
            <span>Slope of layers, measured nearby</span>
          </div>
        )}
        {children}
      </div>
    </div>
  );
}
