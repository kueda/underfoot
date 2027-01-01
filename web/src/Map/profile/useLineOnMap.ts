import { type GeoJSONSource, type Map, type MapMouseEvent, Marker } from 'maplibre-gl';
import { useEffect, useRef } from 'react';

import {
  type LngLat,
  type ProfileLine,
  type Route,
  addPoint,
  closestOnLine,
  movePoint,
  pointAlong,
  removePoint,
} from './line';

const SOURCE_ID = 'profile-line';
const CASING_LAYER_ID = 'profile-line-casing';
const LAYER_ID = 'profile-line';

// How many pixels from the line a tap can be and still be on it
const TAP_DISTANCE = 15;

// How many pixels from one end of the line the other can be dropped to make a
// loop
const LOOP_DISTANCE = 25;

// MapLibre's world is this many pixels wide at zoom 0
const WORLD_SIZE = 512;

function lineData(line: ProfileLine): GeoJSON.Feature {
  return {
    type: 'Feature',
    properties: {},
    geometry: { type: 'LineString', coordinates: line },
  };
}

// Something to drag a point of the line with. It's labeled if it's an end.
function handleElement(className: string, label = '') {
  const element = document.createElement('div');
  element.className = className;
  const handle = document.createElement('div');
  handle.textContent = label;
  element.append(handle);
  // Tapping the map pans to that spot, which isn't what tapping this is for
  element.addEventListener('click', event => event.stopPropagation());
  return element;
}

// Shows a route on the map, if there is one, with points that can be dragged
// and a dot at a fraction of the way along it. The route might not go quite
// where the points were put, like if it follows trails. Returns a function that
// adds a point to the route if a tap on the map was on it, and returns whether
// it was.
export function useLineOnMap(
  map: Map | undefined,
  route: Route | null,
  points: LngLat[] | null,
  position: number,
  onPointsChange: (points: LngLat[]) => void,
) {
  const spot = useRef<Marker | null>(null);
  const handles = useRef<Marker[]>([]);
  const draggedHandle = useRef<Marker | null>(null);
  const latest = useRef({ points, onPointsChange });
  latest.current = { points, onPointsChange };
  const hasLine = route !== null;
  const line = route?.line;

  useEffect(() => {
    if (!map || !hasLine) return;
    map.addSource(SOURCE_ID, { type: 'geojson', data: { type: 'FeatureCollection', features: [] } });
    map.addLayer({
      id: CASING_LAYER_ID,
      type: 'line',
      source: SOURCE_ID,
      paint: { 'line-color': 'white', 'line-width': 6 },
    });
    map.addLayer({
      id: LAYER_ID,
      type: 'line',
      source: SOURCE_ID,
      paint: { 'line-color': '#222222', 'line-width': 3 },
    });
    const spotElement = document.createElement('div');
    spotElement.className = 'ProfileSpot';
    spot.current = new Marker({ element: spotElement }).setLngLat([0, 0]).addTo(map);

    return () => {
      [...handles.current, spot.current].forEach(marker => marker?.remove());
      handles.current = [];
      spot.current = null;
      draggedHandle.current = null;
      // Changing the map's style already removes these
      for (const id of [LAYER_ID, CASING_LAYER_ID]) {
        if (map.getLayer(id)) map.removeLayer(id);
      }
      if (map.getSource(SOURCE_ID)) map.removeSource(SOURCE_ID);
    };
  }, [map, hasLine]);

  useEffect(() => {
    if (!map || !line) return;
    void map.getSource<GeoJSONSource>(SOURCE_ID)?.setData(lineData(line));
  }, [map, line]);

  useEffect(() => {
    if (line) spot.current?.setLngLat(pointAlong(line, position));
  }, [map, line, position]);

  useEffect(() => {
    if (!map || !route || !points) return;

    function change(newPoints: LngLat[]) {
      // There can be another event before this renders again
      latest.current.points = newPoints;
      latest.current.onPointsChange(newPoints);
    }

    function addHandle(element: HTMLElement, at: number, lngLat: LngLat) {
      const handle = new Marker({ element, draggable: true }).setLngLat(lngLat).addTo(map!);
      handles.current.splice(at, 0, handle);
      handle.on('dragstart', () => {
        draggedHandle.current = handle;
      });
      handle.on('drag', () => {
        const { points: current } = latest.current;
        if (!current) return;
        const index = handles.current.indexOf(handle);
        const { lng, lat } = handle.getLngLat();
        const lastIndex = current.length - 1;
        const isEnd = index === 0 || index === lastIndex;
        const oppositeIndex = lastIndex - index;
        const opposite = handles.current[oppositeIndex];
        if (
          isEnd && current.length > 2
          && map!.project([lng, lat]).dist(map!.project(opposite.getLngLat())) < LOOP_DISTANCE
        ) {
          // The same point, so they end up at the same spot on the same trail
          handle.setLngLat(opposite.getLngLat());
          change(movePoint(current, index, current[oppositeIndex]));
          return;
        }
        const moved = movePoint(current, index, [lng, lat]);
        // It can't be dragged onto the one next to it
        handle.setLngLat(moved[index]);
        if (moved !== current) change(moved);
      });
      handle.on('dragend', () => {
        draggedHandle.current = null;
        // Puts it on the line if it isn't there already
        const { points: current } = latest.current;
        if (current) change([...current]);
      });
      return handle;
    }

    if (handles.current.length === 0) {
      addHandle(handleElement('ProfileLineEnd', 'A'), 0, points[0]);
      addHandle(handleElement('ProfileLineEnd', 'B'), 1, points[points.length - 1]);
    }
    while (handles.current.length < points.length) {
      const element = handleElement('ProfileLinePoint');
      element.setAttribute('role', 'button');
      element.setAttribute('aria-label', 'Remove this point');
      const handle = addHandle(element, handles.current.length - 1, points[0]);
      // Letting go after dragging counts as a click too
      let dragged = false;
      element.addEventListener('pointerdown', () => {
        dragged = false;
      });
      handle.on('dragstart', () => {
        dragged = true;
      });
      element.addEventListener('click', () => {
        const { points: current } = latest.current;
        if (dragged || !current) return;
        change(removePoint(current, handles.current.indexOf(handle)));
      });
    }
    // Any of the ones in between will do, since they all get moved
    while (handles.current.length > points.length) handles.current.splice(1, 1)[0].remove();

    // The route could be for points from before the last change
    const isCurrent = route.stops.length === points.length;
    handles.current.forEach((handle, i) => {
      if (handle === draggedHandle.current) return;
      handle.setLngLat(isCurrent ? route.line[route.stops[i]] : points[i]);
    });
  }, [map, route, points]);

  return ({ lngLat }: MapMouseEvent) => {
    if (!map || !route || !points || route.stops.length !== points.length) return false;
    const closest = closestOnLine(route.line, [lngLat.lng, lngLat.lat]);
    if (closest.distance * WORLD_SIZE * 2 ** map.getZoom() > TAP_DISTANCE) return false;
    onPointsChange(addPoint(points, route, closest));
    return true;
  };
}
