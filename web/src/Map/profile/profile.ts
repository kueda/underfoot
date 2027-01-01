import { minBy, uniqBy } from 'lodash';

import { type ProfileDip, readDips } from './dips';
import { type ProfileLine, lineLength, segmentsOf } from './line';
import { readElevations } from './terrain';
import { type TileAlongLine, type TileSource, crossings, readAlong } from './tiles';

// A unit at the surface along part of a profile. Distances are all in meters
// from the start of the line.
export interface ProfileUnit {
  id: number;
  lithology: string;
  start: number;
  end: number;
}

export interface ProfileFault {
  distance: number;
  properties: Record<string, unknown>;
}

export interface Profile {
  length: number;
  // Evenly spaced from one end to the other, or missing if the pack doesn't
  // have any contours there
  elevations?: number[];
  // In order. There are gaps where nothing's mapped, like the sea.
  units: ProfileUnit[];
  faults: ProfileFault[];
  // None for lines with bends, since how steep layers look would change at each
  // one
  dips: ProfileDip[];
}

export interface ProfileSources {
  contours: TileSource;
  rocks: TileSource;
  // Only some packs have faults or dips
  structures?: TileSource;
}

// About one for each pixel of the chart on a wide screen
const ELEVATION_COUNT = 1001;

// Gaps smaller than this between parts of a unit are from rounding in the
// tiles, in meters
const MAX_ROUNDING_GAP = 2;

function unitsFrom(tiles: TileAlongLine[]) {
  const parts = tiles.flatMap(({
    segment, distanceAt, start, end, features,
  }) => features.flatMap(feature => {
    // The line goes in or out of the unit each time it crosses an edge,
    // including the edges of holes
    const edges = crossings(feature, segment).sort((a, b) => a - b);
    const { id, lithology } = feature.properties;
    const inside: ProfileUnit[] = [];
    for (let i = 1; i < edges.length; i += 2) {
      const from = Math.max(edges[i - 1], start);
      const to = Math.min(edges[i], end);
      if (from < to) {
        inside.push({
          id: Number(id),
          lithology: String(lithology),
          start: distanceAt(from),
          end: distanceAt(to),
        });
      }
    }
    return inside;
  })).sort((a, b) => a.start - b.start);

  const units: ProfileUnit[] = [];
  for (const part of parts) {
    const last = units[units.length - 1];
    if (last?.id === part.id && part.start - last.end < MAX_ROUNDING_GAP) {
      last.end = Math.max(last.end, part.end);
    }
    else units.push(part);
  }
  return units;
}

function faultsFrom(tiles: TileAlongLine[]): ProfileFault[] {
  return tiles.flatMap(({
    segment, distanceAt, start, end, features,
  }) => features.flatMap(feature => (
    crossings(feature, segment)
      .filter(fraction => fraction >= start && fraction < end)
      .map(fraction => ({ distance: distanceAt(fraction), properties: feature.properties }))
  ))).sort((a, b) => a.distance - b.distance);
}

// Reads what's at the surface along a line from a pack's tiles
export async function readProfile(
  { contours, rocks, structures }: ProfileSources,
  line: ProfileLine,
): Promise<Profile> {
  const segments = segmentsOf(line);
  const [elevationOf, unitTiles, faultTiles, dips] = await Promise.all([
    readElevations(contours, line),
    readAlong(rocks, 'rock_units', line),
    structures ? readAlong(structures, 'faults', line) : [],
    structures && segments.length === 1 ? readDips(structures, segments[0]) : [],
  ]);
  const length = lineLength(line);
  return {
    length,
    elevations: elevationOf && Array.from(
      { length: ELEVATION_COUNT },
      (_, i) => elevationOf(length * i / (ELEVATION_COUNT - 1)),
    ),
    units: unitsFrom(unitTiles),
    faults: faultsFrom(faultTiles),
    dips,
  };
}

export function elevationAt({ elevations, length }: Profile, distance: number) {
  if (!elevations) return undefined;
  const last = elevations.length - 1;
  const index = Math.min(Math.max(distance / length, 0), 1) * last;
  const before = Math.floor(index);
  const after = Math.min(before + 1, last);
  return elevations[before] + (elevations[after] - elevations[before]) * (index - before);
}

export function unitAt({ units }: Profile, distance: number) {
  return units.find(({ start, end }) => distance >= start && distance <= end);
}

// Each unit along a profile once, in the order they first appear. They're
// numbered in this order.
export function distinctUnits({ units }: Profile) {
  return uniqBy(units, 'id');
}

// The closest fault to a spot along a profile, if there's one within a distance
export function faultNear({ faults }: Profile, distance: number, within: number) {
  const offBy = (fault: ProfileFault) => Math.abs(fault.distance - distance);
  const nearest = minBy(faults, offBy);
  return nearest && offBy(nearest) <= within ? nearest : undefined;
}
