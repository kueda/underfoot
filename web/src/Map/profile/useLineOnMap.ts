import { type GeoJSONSource, type Map, Marker } from 'maplibre-gl';
import { useEffect, useRef } from 'react';

import { type LngLat, type ProfileLine, moveEnd, pointAlong } from './line';

const SOURCE_ID = 'profile-line';
const CASING_LAYER_ID = 'profile-line-casing';
const LAYER_ID = 'profile-line';

interface LineOnMap {
  ends: [Marker, Marker];
  spot: Marker;
}

function lineData(line: ProfileLine): GeoJSON.Feature {
  return {
    type: 'Feature',
    properties: {},
    geometry: { type: 'LineString', coordinates: line },
  };
}

function endElement(label: string) {
  const element = document.createElement('div');
  element.className = 'ProfileLineEnd';
  const handle = document.createElement('div');
  handle.textContent = label;
  element.append(handle);
  // Tapping the map pans to that spot, which isn't what tapping this is for
  element.addEventListener('click', event => event.stopPropagation());
  return element;
}

// Shows a line on the map, if there is one, with ends that can be dragged and
// a dot at a fraction of the way along it
export function useLineOnMap(
  map: Map | undefined,
  line: ProfileLine | null,
  position: number,
  onLineChange: (line: ProfileLine) => void,
) {
  const shown = useRef<LineOnMap | null>(null);
  const latest = useRef({ line, onLineChange });
  latest.current = { line, onLineChange };
  const hasLine = line !== null;

  useEffect(() => {
    if (!map || !hasLine || !latest.current.line) return;
    const startingLine = latest.current.line;
    map.addSource(SOURCE_ID, { type: 'geojson', data: lineData(startingLine) });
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

    const ends = startingLine.map((lngLat, i) => {
      const marker = new Marker({ element: endElement(i === 0 ? 'A' : 'B'), draggable: true })
        .setLngLat(lngLat)
        .addTo(map);
      marker.on('drag', () => {
        const { line: current, onLineChange: onChange } = latest.current;
        if (!current) return;
        const { lng, lat } = marker.getLngLat();
        const moved = moveEnd(current, i as 0 | 1, [lng, lat]);
        // It might not be able to go as far as it was dragged
        marker.setLngLat(moved[i]);
        if (moved !== current) onChange(moved);
      });
      return marker;
    }) as [Marker, Marker];

    const spotElement = document.createElement('div');
    spotElement.className = 'ProfileSpot';
    const spot = new Marker({ element: spotElement })
      .setLngLat(startingLine[0])
      .addTo(map);
    shown.current = { ends, spot };

    return () => {
      shown.current = null;
      [...ends, spot].forEach(marker => marker.remove());
      // Changing the map's style already removes these
      for (const id of [LAYER_ID, CASING_LAYER_ID]) {
        if (map.getLayer(id)) map.removeLayer(id);
      }
      if (map.getSource(SOURCE_ID)) map.removeSource(SOURCE_ID);
    };
  }, [map, hasLine]);

  useEffect(() => {
    if (!map || !line || !shown.current) return;
    void map.getSource<GeoJSONSource>(SOURCE_ID)?.setData(lineData(line));
    line.forEach((lngLat: LngLat, i) => shown.current?.ends[i].setLngLat(lngLat));
    shown.current.spot.setLngLat(pointAlong(line, position));
  }, [map, line, position]);
}
