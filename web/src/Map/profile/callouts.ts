import { sortBy } from 'lodash';

// In pixels
export const CALLOUT_RADIUS = 8;
export const CALLOUT_SPACING = 2 * CALLOUT_RADIUS + 2;
// From the ground to the middle of a callout, clear of any fault symbols
export const CALLOUT_HEIGHT = 26;

interface Spot {
  x: number;
  width: number;
}

// Moves positions as little as possible to have room between them. They need
// to be in order.
function spread(positions: number[], min: number, max: number) {
  // Without the room they need, positions that are too close are out of order.
  // Those get grouped and centered on where they'd all like to be.
  const groups: { sum: number; count: number }[] = [];
  positions.forEach((position, i) => {
    let group = { sum: position - i * CALLOUT_SPACING, count: 1 };
    let last = groups[groups.length - 1];
    while (last && last.sum / last.count > group.sum / group.count) {
      group = { sum: last.sum + group.sum, count: last.count + group.count };
      groups.pop();
      last = groups[groups.length - 1];
    }
    groups.push(group);
  });
  const maxWithoutRoom = max - (positions.length - 1) * CALLOUT_SPACING;
  return groups
    .flatMap(({ sum, count }) => Array<number>(count).fill(sum / count))
    .map((position, i) => (
      Math.min(Math.max(position, min), maxWithoutRoom) + i * CALLOUT_SPACING
    ));
}

// Places a callout above each spot, which need to be in order, so that none of
// them overlap. Narrow spots don't get one if there isn't enough room.
// highestY returns the y of the highest ground between two x positions.
export function placeCallouts(
  spots: Spot[],
  min: number,
  max: number,
  highestY: (from: number, to: number) => number,
) {
  const count = Math.max(Math.floor((max - min) / CALLOUT_SPACING) + 1, 0);
  const shown = new Set(sortBy(spots, ({ width }) => -width).slice(0, count));
  const xs = spread(spots.filter(spot => shown.has(spot)).map(({ x }) => x), min, max);

  // Callouts that are next to each other go at the same height, so the lines
  // to them don't cross
  const rows: number[][] = [];
  for (const x of xs) {
    const row = rows[rows.length - 1];
    if (row && x - row[row.length - 1] < CALLOUT_SPACING + 1) row.push(x);
    else rows.push([x]);
  }
  const callouts = rows.flatMap(row => {
    const y = highestY(row[0] - CALLOUT_RADIUS, row[row.length - 1] + CALLOUT_RADIUS)
      - CALLOUT_HEIGHT;
    return row.map(x => ({ x, y }));
  });
  return spots.map(spot => (shown.has(spot) ? callouts.shift() : undefined));
}
