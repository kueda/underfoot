import TinyQueue from 'tinyqueue';

import {
  type LngLat,
  type Route,
  type WorldPoint,
  closestOnSegment,
  toLngLat,
  toWorld,
} from './line';
import { type TileFeature, type TileSource, readTile } from './tiles';

const LAYER_NAME = 'underfoot_ways';

// How much longer a trail can be than each kind of road and still be preferred.
// Anything that isn't here is a smaller road.
const TRAILS = ['bridleway', 'cycleway', 'footway', 'path', 'pedestrian', 'steps', 'track'];
const BUSY_ROADS = ['primary', 'secondary', 'trunk'].flatMap(road => [road, `${road}_link`]);
const SMALL_ROAD_COST = 1.5;
const BUSY_ROAD_COST = 3;
const NOT_WALKABLE = ['construction', 'elevator', 'motorway', 'motorway_link', 'platform'];

// How many units across a tile is. Points are rounded to these.
const TILE_UNITS = 4096;

// How far apart the two parts of a way can be at the edge between tiles, in
// tile units, since the tiles round it differently
const MAX_SEAM_GAP = 3;

// How many tiles past the ends of a route to look for a way around
const EXTRA_TILES = 1;

// Enough for about 50 km across, without reading a whole state
const MAX_TILES = 200;

interface Node extends WorldPoint {
  links: { to: Node; cost: number }[];
}

// Part of a way between two nodes
interface Link {
  from: Node;
  to: Node;
  // For each unit of distance
  cost: number;
}

// The closest spot to a point that's on a way
interface Spot {
  link: Link;
  point: WorldPoint;
}

interface Visit {
  node: Node;
  cost: number;
  // Cost of a whole route through the node, if the rest of it was a straight
  // trail
  estimate: number;
}

function distanceBetween(a: WorldPoint, b: WorldPoint) {
  return Math.hypot(b.x - a.x, b.y - a.y);
}

function costOf(highway: string) {
  if (TRAILS.includes(highway)) return 1;
  return BUSY_ROADS.includes(highway) ? BUSY_ROAD_COST : SMALL_ROAD_COST;
}

// The part of a segment that's between 0 and 1 in both directions, as fractions
// of the way along it
function clip(a: WorldPoint, b: WorldPoint) {
  let start = 0;
  let end = 1;
  for (const axis of ['x', 'y'] as const) {
    const change = b[axis] - a[axis];
    if (change === 0) {
      if (a[axis] < 0 || a[axis] > 1) return undefined;
    }
    else {
      const edges = [-a[axis] / change, (1 - a[axis]) / change];
      start = Math.max(start, Math.min(...edges));
      end = Math.min(end, Math.max(...edges));
    }
  }
  return start < end ? { start, end } : undefined;
}

// Trails and roads in a pack, and how they connect. Tiles don't say which ways
// connect, but ones that do have a point in common.
export class TrailNetwork {
  readonly source: TileSource;

  private nodes = new Map<number, Node>();

  private links: Link[] = [];

  // Where ways cross the edge between two tiles
  private seams = new Map<string, { wayId: unknown; node: Node }[]>();

  private tiles = new Map<string, Promise<void>>();

  constructor(source: TileSource) {
    this.source = source;
  }

  // The best route along trails and roads from the closest spot to the first
  // point to the closest spot to the last, by way of any in between
  async route(points: LngLat[]): Promise<Route | undefined> {
    if (!await this.readAround(points)) return undefined;
    const { maxZoom } = await this.source.getHeader();
    const unit = 1 / TILE_UNITS / 2 ** maxZoom;
    const spots = points.map(point => this.closestSpot(toWorld(point)));
    const line: WorldPoint[] = [];
    const stops = [0];
    for (let i = 1; i < spots.length; i += 1) {
      const [start, end] = [spots[i - 1], spots[i]];
      const leg = start && end && this.findRoute(start, end);
      if (!leg) return undefined;
      for (const point of leg) {
        const last = line[line.length - 1];
        if (!last || distanceBetween(last, point) > unit) line.push(point);
      }
      stops.push(line.length - 1);
    }
    return line.length > 1 ? { line: line.map(toLngLat), stops } : undefined;
  }

  // Returns whether the area is small enough to read
  private async readAround(points: LngLat[]) {
    const { maxZoom } = await this.source.getHeader();
    const worldPoints = points.map(toWorld);
    const [xs, ys] = (['x', 'y'] as const).map(axis => (
      worldPoints.map(point => Math.floor(point[axis] * 2 ** maxZoom))
    ));
    const minX = Math.min(...xs) - EXTRA_TILES;
    const maxX = Math.max(...xs) + EXTRA_TILES;
    const minY = Math.min(...ys) - EXTRA_TILES;
    const maxY = Math.max(...ys) + EXTRA_TILES;
    if ((maxX - minX + 1) * (maxY - minY + 1) > MAX_TILES) return false;
    const reads: Promise<void>[] = [];
    for (let x = minX; x <= maxX; x += 1) {
      for (let y = minY; y <= maxY; y += 1) reads.push(this.readTileOnce(maxZoom, x, y));
    }
    await Promise.all(reads);
    return true;
  }

  private readTileOnce(z: number, x: number, y: number) {
    const key = `${x}/${y}`;
    let read = this.tiles.get(key);
    if (!read) {
      read = readTile(this.source, LAYER_NAME, z, x, y).then(features => {
        for (const feature of features) this.addWay(feature, z, x, y);
      });
      this.tiles.set(key, read);
    }
    return read;
  }

  private addWay({ lines, properties }: TileFeature, z: number, x: number, y: number) {
    const highway = String(properties.highway);
    if (NOT_WALKABLE.includes(highway)) return;
    const cost = costOf(highway);
    for (const line of lines) {
      const points = line.map(point => ({ x: point.x * 2 ** z - x, y: point.y * 2 ** z - y }));
      for (let i = 1; i < points.length; i += 1) {
        const a = points[i - 1];
        const b = points[i];
        // Tiles also have what's just past their edges, which their neighbors
        // have too
        const inside = clip(a, b);
        if (inside) {
          const [from, to] = [inside.start, inside.end].map(fraction => {
            const point = {
              x: a.x + (b.x - a.x) * fraction,
              y: a.y + (b.y - a.y) * fraction,
            };
            const node = this.nodeAt({ x: (x + point.x) / 2 ** z, y: (y + point.y) / 2 ** z }, z);
            if (fraction > 0 && fraction < 1) {
              this.addToSeam(seamAt(point, x, y), node, properties.id, z);
            }
            return node;
          });
          if (from !== to) this.addLink({ from, to, cost });
        }
      }
    }
  }

  private nodeAt(point: WorldPoint, z: number) {
    const [column, row] = [point.x, point.y].map(value => Math.round(value * 2 ** z * TILE_UNITS));
    const key = column * 2 ** 26 + row;
    let node = this.nodes.get(key);
    if (!node) {
      node = { ...point, links: [] };
      this.nodes.set(key, node);
    }
    return node;
  }

  private addLink(link: Link) {
    const { from, to } = link;
    const cost = distanceBetween(from, to) * link.cost;
    from.links.push({ to, cost });
    to.links.push({ to: from, cost });
    this.links.push(link);
  }

  // Connects a way to the rest of it on the other side of the edge of a tile
  private addToSeam(seamKey: string, node: Node, wayId: unknown, z: number) {
    const seam = this.seams.get(seamKey) ?? [];
    this.seams.set(seamKey, seam);
    const maxGap = MAX_SEAM_GAP / TILE_UNITS / 2 ** z;
    for (const other of seam) {
      if (
        other.node !== node && other.wayId === wayId
        && distanceBetween(other.node, node) <= maxGap
      ) this.addLink({ from: other.node, to: node, cost: 1 });
    }
    seam.push({ wayId, node });
  }

  private closestSpot(point: WorldPoint): Spot | undefined {
    let closest: Spot | undefined;
    let closestDistance = Infinity;
    for (const link of this.links) {
      const spot = closestOnSegment(link.from, link.to, point);
      const distance = distanceBetween(point, spot);
      if (distance < closestDistance) {
        closestDistance = distance;
        closest = { link, point: spot };
      }
    }
    return closest;
  }

  // A* search
  private findRoute(start: Spot, end: Spot): WorldPoint[] | undefined {
    const costs = new Map<Node, number>();
    const previous = new Map<Node, Node>();
    const queue = new TinyQueue<Visit>([], (a, b) => a.estimate - b.estimate);
    const visit = (node: Node, cost: number, from?: Node) => {
      if (cost >= (costs.get(node) ?? Infinity)) return;
      costs.set(node, cost);
      if (from) previous.set(node, from);
      queue.push({ node, cost, estimate: cost + distanceBetween(node, end.point) });
    };
    const costToSpot = (node: Node, { link, point }: Spot) => (
      distanceBetween(node, point) * link.cost
    );
    for (const node of [start.link.from, start.link.to]) visit(node, costToSpot(node, start));

    // Going straight between spots on the same link isn't always the best way,
    // like if there's a trail next to a road
    let bestCost = start.link === end.link
      ? distanceBetween(start.point, end.point) * start.link.cost
      : Infinity;
    let lastNode: Node | undefined;
    for (let next = queue.pop(); next && next.estimate < bestCost; next = queue.pop()) {
      const { node, cost } = next;
      // Otherwise there was a better way to get here
      if (cost === costs.get(node)) {
        if (node === end.link.from || node === end.link.to) {
          const totalCost = cost + costToSpot(node, end);
          if (totalCost < bestCost) {
            bestCost = totalCost;
            lastNode = node;
          }
        }
        for (const { to, cost: linkCost } of node.links) visit(to, cost + linkCost, node);
      }
    }
    if (bestCost === Infinity) return undefined;
    const route: WorldPoint[] = [end.point];
    for (let node: Node | undefined = lastNode; node; node = previous.get(node)) route.push(node);
    route.push(start.point);
    return route.reverse();
  }
}

// Which edge a point on the edge of a tile is on, named the same for both of
// the tiles it's between
function seamAt(point: WorldPoint, x: number, y: number) {
  const distances = [point.x, 1 - point.x, point.y, 1 - point.y].map(Math.abs);
  const closest = distances.indexOf(Math.min(...distances));
  return [
    `x/${x}/${y}`,
    `x/${x + 1}/${y}`,
    `y/${x}/${y}`,
    `y/${x}/${y + 1}`,
  ][closest];
}
