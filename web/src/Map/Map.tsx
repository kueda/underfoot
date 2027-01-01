import { useCallback, useEffect, useMemo, useRef, useState } from 'react';
import {
  addProtocol,
  AttributionControl,
  Map,
  type MapGeoJSONFeature,
  type MapMouseEvent,
  ScaleControl,
  setWorkerUrl,
} from 'maplibre-gl';
import maplibreWorkerUrl from 'maplibre-gl/dist/maplibre-gl-worker.mjs?worker&url';
import 'maplibre-gl/dist/maplibre-gl.css';
import * as pmtiles from 'pmtiles';
import Modal from '@mui/material/Modal';
import CircularProgress from '@mui/material/CircularProgress';
import Button from '@mui/material/Button';
import AddIcon from '@mui/icons-material/Add';

import InstallButton from '../InstallDialog/InstallButton';
import { holdPackFiles } from '../packs/packFiles';
import { usePackStore } from '../packs/usePackStore';
import { UnderfootFeature, WaterFeature } from '../packs/types';
import { type HashMapLocation, initialHashParams, readHashParams } from '../urlHash';
import {
  addLog,
  useCurrentPackId,
  useMapType,
  useSetCurrentPackId,
  useShowPacksModal,
  useRoadVisibility,
  useStructureVisibility,
  useLogging,
} from '../useAppStore';
import MapBottomSheet from './MapBottomSheet/MapBottomSheet';
import { profileSheetHeight } from './MapBottomSheet/profileSheetHeight';
import CurrentLocationButton from './CurrentLocationButton';
import LayersButton from './LayersButton';
import TraceButton from './TraceButton';
import {
  FlowLabels,
  NO_TRACE_FILTER,
  TRACE_DIRECTIONS,
  TRACE_FILTERS,
  TRACE_LAYER_IDS,
  TraceDirection,
  flowLabels,
} from './flowTrace';
import { nearestLineFeature, nearestPointFeature } from './nearestLineFeature';
import {
  DEFAULT_LENGTH,
  type LngLat,
  lineAround,
  lineLength,
  straightRoute,
} from './profile/line';
import ProfileButton from './profile/ProfileButton';
import type { ProfileSources } from './profile/profile';
import { useLineOnMap } from './profile/useLineOnMap';
import { useProfile } from './profile/useProfile';
import { useTrail } from './profile/useTrail';
import type { Structure } from './structures/describe';
import {
  CONTACTS_LAYER_ID,
  DIPS_LAYER_ID,
  FAULTS_LAYER_ID,
  FOLDS_LAYER_ID,
  layerVisibility,
} from './structures/styles';
import { Citations, UnderfootFeatures } from './types';
import { NO_STYLE, PATTERNS, SEA_LAYER_ID, TRACE_FADING_PAINT } from './mapStyles';
import { ROAD_LABELS_LAYER_ID, roadLabelsFilter, roadLayerVisibility } from './roads';
import { loadPattern, PATTERN_PIXEL_RATIO } from './pattern';
import { loadMapFromPackData, packStartView } from './util';

// Wrap native fetch to monitor all network requests and log failures
const originalFetch = window.fetch.bind(window);
window.fetch = async (...args) => {
  const [resource] = args;
  const url = typeof resource === 'string'
    ? resource
    : resource instanceof Request
      ? resource.url
      : resource.href;
  const startTime = performance.now();

  try {
    const response = await originalFetch(...args);
    const elapsed = (performance.now() - startTime).toFixed(0);

    if (!response.ok) {
      const resourceType = url.includes('/font/')
        ? 'font'
        : url.includes('.pbf')
          ? 'tile'
          : url.includes('.json')
            ? 'metadata'
            : 'resource';
      addLog(`[Fetch] Failed to load ${resourceType}: ${url} (${response.status} ${response.statusText}, ${elapsed}ms)`);
    }

    return response;
  }
  catch (error) {
    const elapsed = (performance.now() - startTime).toFixed(0);
    const errorMessage = error instanceof Error ? error.message : 'Unknown error';
    const resourceType = url.includes('/font/')
      ? 'font'
      : url.includes('.pbf')
        ? 'tile'
        : url.includes('.json')
          ? 'metadata'
          : 'resource';
    addLog(`[Fetch] Network error loading ${resourceType}: ${url} (${errorMessage}, ${elapsed}ms)`);
    throw error;
  }
};

type Traces = Record<TraceDirection, FlowLabels | null>;

const NO_TRACES: Traces = { downstream: null, upstream: null };

interface PendingHashLocation {
  packId: string | null;
  location: HashMapLocation;
}

// How many pixels from the crosshairs a waterway can be and still count as
// under them. The Android app used the same radius.
const CROSSHAIRS_WATERWAY_RADIUS = 10;

// The same for faults, folds, and strike and dip symbols
const CROSSHAIRS_STRUCTURE_RADIUS = 12;

// MapLibre 6 can't find its worker script from inside a bundle, so point it at
// the worker chunk Vite builds from the ?worker&url import above.
setWorkerUrl(maplibreWorkerUrl);

// add the PMTiles plugin to MapLibre's global protocol registry.
const protocol = new pmtiles.Protocol();
addProtocol('pmtiles', request => {
  // Log tile requests for debugging
  const tileMatch = request.url.match(/pmtiles:\/\/(\w+)\/(\d+)\/(\d+)\/(\d+)/);
  const requestStart = performance.now();
  if (tileMatch) {
    const [, source, z, x, y] = tileMatch;
    addLog(`[PMTiles] Requesting tile ${source} ${z}/${x}/${y}`);
  }

  return new Promise((resolve, reject) => {
    // eslint-disable-next-line @typescript-eslint/no-explicit-any
    const callback = (err: Error | undefined, data: any) => {
      const elapsed = (performance.now() - requestStart).toFixed(0);
      if (err) {
        addLog(`[PMTiles] Tile fetch failed after ${elapsed}ms: ${err.message}`);
        reject(err);
      }
      else {
        if (tileMatch) {
          const [, source] = tileMatch;
          // eslint-disable-next-line @typescript-eslint/no-unsafe-member-access, @typescript-eslint/no-unsafe-assignment
          const dataSize = data?.byteLength || data?.length || 0;
          addLog(`[PMTiles] Tile fetch succeeded for ${source} (${dataSize} bytes, ${elapsed}ms)`);
        }
        // eslint-disable-next-line @typescript-eslint/no-unsafe-assignment
        resolve({ data });
      }
    };
    protocol.tile(request, callback);
  });
});

// How much of the width of the map a new profile line can take up
const PROFILE_LINE_WIDTH = 0.6;
// Pixels to leave around a new profile line, including for the app bar on top
// and the buttons on the right. Phones on their side don't have room for much
// more.
const PROFILE_LINE_MARGINS = { top: 90, bottom: 30, left: 60, right: 100 };

export default function UnderfootMap() {
  const mapContainer = useRef<HTMLDivElement>(null);
  const map = useRef<Map>();
  const mapType = useMapType();
  const currentPackId = useCurrentPackId();
  const setCurrentPackId = useSetCurrentPackId();
  const showPacksModal = useShowPacksModal();
  const packStore = usePackStore();
  const [loadedPackId, setLoadedPackId] = useState<string | null>(null);
  const [loadedMapType, setLoadedMapType] = useState<string | null>(null);
  const [mapLoaded, setMapLoaded] = useState(false);
  const [packLoading, setPackLoading] = useState(false);
  // Synchronous guard against changePack running again before an in-flight load
  // finishes. The packLoading state lags a render behind, so effect re-runs
  // triggered while a load is starting (e.g. right after a download) could
  // otherwise kick off a second, concurrent load.
  const packLoadingRef = useRef(false);
  // Lets go of the lock that keeps other tabs from removing the files of the
  // pack the map is showing
  const releaseShownPackFiles = useRef(() => {});
  const [mapFeature, setMapFeature] = useState<MapGeoJSONFeature>();
  const [structures, setStructures] = useState<Structure[]>([]);
  // Layers in the loaded pack's tiles of geologic structures
  const [structureTileLayers, setStructureTileLayers] = useState<string[]>([]);
  const structureVisibility = useStructureVisibility();
  const roadVisibility = useRoadVisibility();
  const [underfootFeature, setUnderfootFeature] = useState<UnderfootFeature>();
  const [underfootFeatures, setUnderfootFeatures] = useState<UnderfootFeatures>({});
  const [citations, setCitations] = useState<Citations>({});
  // Flow labels of the waterway each trace starts from, if it's showing
  const [traces, setTraces] = useState<Traces>(NO_TRACES);
  // Where the points the profile goes through were put
  const [profilePoints, setProfilePoints] = useState<LngLat[] | null>(null);
  const [followTrails, setFollowTrails] = useState(false);
  const trail = useTrail(followTrails ? profilePoints : null, () => {
    const ways = protocol.get('ways');
    if (!ways) throw new Error('No pack loaded');
    return ways;
  });
  // Straight if it can't follow trails
  const profileRoute = useMemo(
    () => profilePoints && (trail ?? straightRoute(profilePoints)),
    [profilePoints, trail],
  );
  // The spot that's marked along the profile, from 0 to 1
  const [profilePosition, setProfilePosition] = useState(0.5);
  const profile = useProfile(profileRoute?.line ?? null, (): ProfileSources => {
    const contours = protocol.get('contours');
    const rocks = protocol.get('rocks');
    if (!contours || !rocks) throw new Error('No pack loaded');
    return {
      contours,
      rocks,
      // Without any, this would still have the last pack's that did
      structures: structureTileLayers.length > 0 ? protocol.get('structures') : undefined,
    };
  });
  const tapLine = useRef<(tap: MapMouseEvent) => boolean>(() => false);
  tapLine.current = useLineOnMap(
    map.current,
    profileRoute,
    profilePoints,
    profilePosition,
    setProfilePoints,
  );
  const { add: log } = useLogging();
  // A location from the URL hash (shared link) that should override the default
  // "recenter on the pack" behavior when the linked pack loads. A null packId
  // means whichever pack loads. Consumed by the next pack load either way.
  const pendingHashLocation = useRef<PendingHashLocation | null>(
    initialHashParams.location && {
      packId: initialHashParams.pack,
      location: initialHashParams.location,
    },
  );

  // MapLibre follows the hash location itself, but the linked pack loading
  // afterward would recenter the map on that pack.
  useEffect(() => {
    function onHashChange() {
      const { pack, location } = readHashParams();
      if (!pack) return;
      pendingHashLocation.current = location && { packId: pack, location };
    }
    window.addEventListener('hashchange', onHashChange);
    return () => window.removeEventListener('hashchange', onHashChange);
  }, []);

  // Update the geologic structures under or near the crosshairs, at most one of
  // each kind. Their layers aren't there on the water map or in packs without
  // them, and hidden ones aren't rendered, so this doesn't find those.
  const refreshStructures = useCallback((mapInstance: Map) => {
    const center = mapInstance.project(mapInstance.getCenter());
    const radius = CROSSHAIRS_STRUCTURE_RADIUS;
    const nearest = [
      { layerId: DIPS_LAYER_ID, nearestFeature: nearestPointFeature },
      { layerId: FAULTS_LAYER_ID, nearestFeature: nearestLineFeature },
      { layerId: FOLDS_LAYER_ID, nearestFeature: nearestLineFeature },
    ].flatMap(({ layerId, nearestFeature }) => {
      if (!mapInstance.getLayer(layerId)) return [];
      const feature = nearestFeature(
        mapInstance.queryRenderedFeatures(
          [[center.x - radius, center.y - radius], [center.x + radius, center.y + radius]],
          { layers: [layerId] },
        ),
        center,
        ([lng, lat]) => mapInstance.project([lng, lat]),
        radius,
      );
      return feature
        ? [{ layer: String(feature.sourceLayer), properties: feature.properties }]
        : [];
    });
    // Don't rerender on every move when there's nothing to show
    setStructures(current => (current.length === 0 && nearest.length === 0 ? current : nearest));
  }, []);

  // Update the "what's under the crosshairs" feature for the map's current
  // center. Called while panning and again once the map settles, since a shared
  // URL can position the map without any user move to trigger the lookup.
  const refreshCenterFeature = useCallback((type: string | null) => {
    const mapInstance = map.current;
    if (!mapInstance) return;
    refreshStructures(mapInstance);
    const center = mapInstance.project(mapInstance.getCenter());
    // Waterways are too thin to put the crosshairs right on, so pick the
    // nearest one within a few pixels. The layer isn't there while the style
    // is switching.
    if (type !== 'rocks' && mapInstance.getLayer('waterways')) {
      const radius = CROSSHAIRS_WATERWAY_RADIUS;
      const nearbyWaterways = mapInstance.queryRenderedFeatures(
        [[center.x - radius, center.y - radius], [center.x + radius, center.y + radius]],
        { layers: ['waterways'] },
      );
      const waterway = nearestLineFeature(
        nearbyWaterways,
        center,
        ([lng, lat]) => mapInstance.project([lng, lat]),
        radius,
      );
      if (waterway) {
        setMapFeature(waterway);
        return;
      }
    }
    const features = mapInstance.queryRenderedFeatures(center);
    if (features.length === 0) {
      setMapFeature(undefined);
      return;
    }
    const feature = type === 'rocks'
      ? features.find(f => f.sourceLayer === 'rock_units')
      || features.find(f => f.layer.id === SEA_LAYER_ID)
      : features.find(f => f.sourceLayer === 'waterbodies')
        || features.find(f => f.sourceLayer === 'watersheds');
    setMapFeature(feature);
  }, [refreshStructures]);

  // The style starts with the right ones showing, so this is for changes after
  // it loads
  useEffect(() => {
    const mapInstance = map.current;
    if (!mapInstance || !loadedPackId || structureTileLayers.length === 0) return;
    const hasContacts = Boolean(mapInstance.getLayer(CONTACTS_LAYER_ID));
    const visibilities = layerVisibility(structureVisibility, hasContacts);
    for (const [id, visibility] of Object.entries(visibilities)) {
      if (mapInstance.getLayer(id)) mapInstance.setLayoutProperty(id, 'visibility', visibility);
    }
  }, [loadedPackId, structureTileLayers, structureVisibility]);

  useEffect(() => {
    const mapInstance = map.current;
    // The layers aren't there until a pack loads
    if (!mapInstance?.getLayer(ROAD_LABELS_LAYER_ID)) return;
    mapInstance.setFilter(ROAD_LABELS_LAYER_ID, roadLabelsFilter(roadVisibility));
    for (const [id, visibility] of Object.entries(roadLayerVisibility(roadVisibility))) {
      mapInstance.setLayoutProperty(id, 'visibility', visibility);
    }
  }, [roadVisibility]);

  useEffect(() => {
    if (!mapContainer.current) return;

    if (!map.current) {
      map.current = new Map({
        container: mapContainer.current,
        center: [-122, 38],
        zoom: 2,
        maxZoom: 22,
        // Added below as a compact control so it never crowds the other controls
        attributionControl: false,
        // No rotation: there's no control to put north back up. With this off,
        // MapLibre also ignores the bearing in shared links.
        dragRotate: false,
        // No tilt either, including from the pitch in shared links
        maxPitch: 0,
        touchPitch: false,
        // Sync zoom/lat/lng to the URL as `#map=<zoom>/<lat>/<lng>`. The named
        // form leaves our other hash params (pack, type) untouched.
        hash: 'map',
      });
      map.current.touchZoomRotate.disableRotation();
      map.current.keyboard.disableRotation();
      map.current.on('load', () => {
        setMapLoaded(true);
        log('Map initial load complete');
      });
      map.current.on('idle', () => {
        log(`Map idle - layers order: ${JSON.stringify(map.current?.getLayersOrder())}`);
      });
      map.current.on('sourcedata', e => {
        if (e.isSourceLoaded) {
          log(`Source ${e.sourceId} finished loading`);
        }
      });
      map.current.on('data', e => {
        // eslint-disable-next-line @typescript-eslint/no-unsafe-member-access, @typescript-eslint/no-explicit-any, @typescript-eslint/no-unsafe-assignment
        const dataType = (e as any).dataType;
        // eslint-disable-next-line @typescript-eslint/no-unsafe-member-access, @typescript-eslint/no-explicit-any, @typescript-eslint/no-unsafe-assignment
        const sourceId = (e as any).sourceId;
        if (dataType === 'style') {
          log('[MapLibre] Style data loaded');
        }
        else if (dataType === 'source' && sourceId) {
          log(`[MapLibre] Source metadata loaded: ${sourceId}`);
        }
      });
      map.current.on('dataloading', e => {
        // eslint-disable-next-line @typescript-eslint/no-unsafe-member-access, @typescript-eslint/no-explicit-any, @typescript-eslint/no-unsafe-assignment
        const dataType = (e as any).dataType;
        // eslint-disable-next-line @typescript-eslint/no-unsafe-member-access, @typescript-eslint/no-explicit-any, @typescript-eslint/no-unsafe-assignment
        const sourceId = (e as any).sourceId;
        if (dataType === 'style') {
          log('[MapLibre] Loading style data...');
        }
        else if (dataType === 'source' && sourceId) {
          log(`[MapLibre] Loading source metadata: ${sourceId}`);
        }
      });
      // Patterns are drawn when the map first needs them, including after a
      // style change clears them
      map.current.setMissingStyleImageResolver(async id => {
        const pattern = PATTERNS[id];
        if (!pattern) return;
        const image = await loadPattern(pattern.shape, pattern.color);
        if (map.current?.hasImage(id)) return;
        map.current?.addImage(id, image, { pixelRatio: PATTERN_PIXEL_RATIO });
      });
      map.current.on('styleimagemissing', e => {
        log(`[MapLibre] Missing style image: ${e.id}`);
      });
      map.current.on('error', e => {
        // eslint-disable-next-line @typescript-eslint/no-explicit-any, @typescript-eslint/no-unsafe-assignment
        const errorEvent = e as any;
        const error = e.error as Error | undefined;
        const errorMessage = error?.message || 'Unknown error';
        const errorType = error?.name || 'Error';
        // eslint-disable-next-line @typescript-eslint/no-unsafe-assignment, @typescript-eslint/no-unsafe-member-access
        const sourceId = errorEvent.sourceId || 'unknown source';

        let detailedMessage = `Map error [${errorType}]: ${errorMessage}`;
        if (sourceId !== 'unknown source') detailedMessage += ` (source: ${sourceId})`;

        // Try to extract tile info if available
        // eslint-disable-next-line @typescript-eslint/no-unsafe-member-access
        if (errorEvent.tile?.tileID?.canonical) {
          // eslint-disable-next-line @typescript-eslint/no-unsafe-member-access, @typescript-eslint/no-unsafe-assignment
          const canonical = errorEvent.tile.tileID.canonical;
          // eslint-disable-next-line @typescript-eslint/no-unsafe-member-access
          detailedMessage += ` (tile ${canonical.z}/${canonical.x}/${canonical.y})`;
        }

        log(detailedMessage);
        console.error('[Map] Error event:', e);
      });
      map.current.on('click', clickEvent => {
        if (!tapLine.current(clickEvent)) map.current?.panTo(clickEvent.lngLat);
      });
      const scale = new ScaleControl({
        maxWidth: 80,
        unit: 'metric',
      });
      map.current.addControl(scale, 'bottom-left');
      // Always collapsed behind a button, showing the attribution of the style's
      // sources, including OpenStreetMap's
      map.current.addControl(new AttributionControl({ compact: true }), 'top-right');
    }

    map.current.on('move', () => {
      refreshCenterFeature(loadedMapType);
    });
  }, [loadedMapType, log, map, mapContainer, refreshCenterFeature]);

  // The map is often stationary right after a pack or map-type load (especially
  // when a shared URL positioned it), so "move" never fires to populate the
  // bottom sheet. Re-query the crosshairs feature each time the map settles.
  useEffect(() => {
    const mapInstance = map.current;
    if (!mapInstance || !loadedMapType) return;
    const handleIdle = () => refreshCenterFeature(loadedMapType);
    mapInstance.on('idle', handleIdle);
    return () => {
      mapInstance.off('idle', handleIdle);
    };
  }, [loadedPackId, loadedMapType, refreshCenterFeature]);

  useEffect(() => {
    if (!loadedMapType) return;
    if (!mapFeature) {
      setUnderfootFeature(undefined);
      return;
    }
    // The sea on the rocks map comes from the water tiles, so it's described
    // like it is on the water map
    if (loadedMapType === 'rocks' && mapFeature.sourceLayer === 'rock_units') {
      if (underfootFeatures && mapFeature.properties.id) {
        const feature = underfootFeatures[parseInt(String(mapFeature.properties.id), 10)];
        if (citations && feature?.source && !feature.citation) {
          feature.citation = citations[feature.source];
        }
        setUnderfootFeature(feature);
      }
      else {
        setUnderfootFeature(undefined);
      }
    }
    else {
      const newUnderfootFeature: WaterFeature = {
        source: String(mapFeature.properties.source),
        layer: String(mapFeature.sourceLayer),
      };
      if (mapFeature.properties.name) newUnderfootFeature.title = mapFeature.properties.name as string;
      if (mapFeature.properties.permanence) {
        newUnderfootFeature.permanence = String(mapFeature.properties.permanence);
      }
      if (mapFeature.properties.type) {
        newUnderfootFeature.type = String(mapFeature.properties.type);
      }
      if (citations && newUnderfootFeature.source) {
        newUnderfootFeature.citation = citations[newUnderfootFeature.source];
      }
      setUnderfootFeature(newUnderfootFeature);
    }
  }, [
    citations,
    loadedMapType,
    mapFeature,
    underfootFeatures,
  ]);

  useEffect(() => {
    async function changePack() {
      log('changePack');
      if (currentPackId === loadedPackId && mapType === loadedMapType) return;
      if (!map.current) return;
      if (packLoadingRef.current) return;
      packLoadingRef.current = true;
      setPackLoading(true);
      // A new style resets the trace layers' filters and the faded colors, and
      // a trace from another pack's labels wouldn't mean anything anyway
      setTraces(NO_TRACES);
      setProfilePoints(null);
      // If there's no pack, ensure style gets reset so map is blank
      if (!currentPackId) {
        releaseShownPackFiles.current();
        releaseShownPackFiles.current = () => {};
        setLoadedPackId(null);
        map.current.setStyle(NO_STYLE);
        packLoadingRef.current = false;
        setPackLoading(false);
        return;
      }
      const currentPack = await packStore.get(currentPackId);
      if (!currentPack?.isDownloaded()) throw new Error(`Pack not downloaded: ${currentPackId}`);
      const releasePreviousPackFiles = releaseShownPackFiles.current;
      releaseShownPackFiles.current = currentPack.filesDir
        ? await holdPackFiles(currentPack.filesDir)
        : () => {};
      releasePreviousPackFiles();
      let packData;
      try {
        packData = await currentPack.unzippedData();
      }
      catch (e) {
        const unzipError = e as Error;
        log(`changePack failed to unzip: ${unzipError.message}`);
        throw unzipError;
      }

      // Load ways
      if (!packData.ways_pmtiles) throw new Error(`Pack ${currentPackId} did not have ways data`);
      let waysPmtiles;
      try {
        waysPmtiles = new pmtiles.PMTiles(
          new pmtiles.FileSource(
            // The filename is important b/c it's a key that we use to refer to
            // this "protocol" in the sources
            new File([packData.ways_pmtiles], 'ways'),
          ),
        );
        protocol.add(waysPmtiles);
        // Validate that PMTiles is actually accessible
        await waysPmtiles.getHeader();
        log(`Successfully loaded ways PMTiles for pack ${currentPackId}`);
      }
      catch (waysError) {
        const error = waysError as Error;
        log(`Failed to load ways PMTiles: ${error.message}`);
        throw new Error(`Failed to load ways data for pack ${currentPackId}: ${error.message}`);
      }

      // Load contours
      if (!packData.contours_pmtiles) throw new Error(`Pack ${currentPackId} did not have contours data`);
      let contoursPmtiles;
      let contoursHeader;
      try {
        contoursPmtiles = new pmtiles.PMTiles(
          new pmtiles.FileSource(
            // The filename is important b/c it's a key that we use to refer to
            // this "protocol" in the sources
            new File([packData.contours_pmtiles], 'contours'),
          ),
        );
        protocol.add(contoursPmtiles);
        // Validate that PMTiles is actually accessible
        contoursHeader = await contoursPmtiles.getHeader();
        log(`Successfully loaded contours PMTiles for pack ${currentPackId}`);
      }
      catch (contoursError) {
        const error = contoursError as Error;
        log(`Failed to load contours PMTiles: ${error.message}`);
        throw new Error(`Failed to load contours data for pack ${currentPackId}: ${error.message}`);
      }

      // Load context
      if (!packData.context_pmtiles) throw new Error(`Pack ${currentPackId} did not have context data`);
      let contextPmtiles;
      try {
        contextPmtiles = new pmtiles.PMTiles(
          new pmtiles.FileSource(
            // The filename is important b/c it's a key that we use to refer to
            // this "protocol" in the sources
            new File([packData.context_pmtiles], 'context'),
          ),
        );
        protocol.add(contextPmtiles);
        // Validate that PMTiles is actually accessible
        await contextPmtiles.getHeader();
        log(`Successfully loaded context PMTiles for pack ${currentPackId}`);
      }
      catch (contextError) {
        const error = contextError as Error;
        log(`Failed to load context PMTiles: ${error.message}`);
        throw new Error(`Failed to load context data for pack ${currentPackId}: ${error.message}`);
      }

      log(`Calling loadMapFromPackData for ${mapType}`);
      const loadedStructureTileLayers = await loadMapFromPackData(
        packData,
        protocol,
        map.current,
        mapType,
        setUnderfootFeatures,
        setCitations,
        contoursHeader.maxZoom,
      );
      setStructureTileLayers(loadedStructureTileLayers);

      // Track style loading completion
      void map.current.once('styledata', () => {
        log(`Map styledata event fired for pack ${currentPackId}`);
      });

      void map.current.once('style.load', () => {
        log(`Map style.load event fired for pack ${currentPackId}`);
      });

      // Only reset the camera when switching to a different pack. Switching
      // mapType (e.g. rocks <-> water) on the same pack should preserve the
      // user's current view.
      if (currentPackId !== loadedPackId) {
        const pending = pendingHashLocation.current;
        pendingHashLocation.current = null;
        if (pending && (pending.packId === null || pending.packId === currentPackId)) {
          // A shared link specified a location; honor it instead of recentering
          // on the pack.
          const { zoom, lat, lng } = pending.location;
          map.current.jumpTo({ center: [lng, lat], zoom });
        }
        else {
          const waysHeader = await waysPmtiles.getHeader();
          map.current.jumpTo(packStartView(currentPack, waysHeader));
        }
      }
      setLoadedPackId(currentPackId);
      setLoadedMapType(mapType);
      packLoadingRef.current = false;
      setPackLoading(false);
    }
    if (
      packStore
      && (currentPackId !== loadedPackId || mapType !== loadedMapType)
      && map.current
    ) {
      changePack().catch(e => {
        const error = e as Error;
        // Reset loading state and the pack selection so a failed load falls
        // back to the "no pack selected" screen instead of retrying forever
        // with the same broken pack (and re-throwing on every retry).
        packLoadingRef.current = false;
        setPackLoading(false);
        setCurrentPackId(null);
        packStore.setCurrent(null);
        alert(`Failed to change to pack ${currentPackId}: ${error.message}`);
        log(error.message);
        console.error(`Failed to change to pack ${currentPackId}`, error);
      });
    }
  }, [
    log,
    currentPackId,
    loadedMapType,
    loadedPackId,
    mapLoaded,
    mapType,
    packStore,
    setCurrentPackId,
  ]);

  const crosshairFlowLabels = mapFeature ? flowLabels(mapFeature) : undefined;

  // Traces from the waterway under the crosshairs in a direction, or clears
  // the trace in that direction if one is showing
  function toggleTrace(direction: TraceDirection) {
    const mapInstance = map.current;
    if (!mapInstance) return;
    const labels = traces[direction] === null ? crosshairFlowLabels ?? null : null;
    const filter = labels === null ? NO_TRACE_FILTER : TRACE_FILTERS[direction](labels);
    for (const layerId of Object.values(TRACE_LAYER_IDS[direction])) {
      mapInstance.setFilter(layerId, filter);
    }
    const newTraces = { ...traces, [direction]: labels };
    // Fade the rest of the water and the roads while any trace is showing
    const tracing = TRACE_DIRECTIONS.some(d => newTraces[d] !== null);
    for (const { layer, property, color, faded } of TRACE_FADING_PAINT) {
      mapInstance.setPaintProperty(layer, property, tracing ? faded : color);
    }
    setTraces(newTraces);
  }

  function toggleProfile() {
    const mapInstance = map.current;
    if (!mapInstance) return;
    if (profilePoints) {
      setProfilePoints(null);
      return;
    }
    const { lng, lat } = mapInstance.getCenter();
    const bounds = mapInstance.getBounds();
    const mapWidth = lineLength([[bounds.getWest(), lat], [bounds.getEast(), lat]]);
    const line = lineAround([lng, lat], Math.min(DEFAULT_LENGTH, mapWidth * PROFILE_LINE_WIDTH));
    setProfilePoints(line);
    setProfilePosition(0.5);
    // Make the line big enough to see, and keep it out from under the bottom
    // sheet
    mapInstance.fitBounds(line, {
      padding: {
        ...PROFILE_LINE_MARGINS,
        bottom: profileSheetHeight() + PROFILE_LINE_MARGINS.bottom,
      },
    });
  }

  return (
    <div className="map-wrapper">
      <div className={`map ${loadedPackId ? 'loaded' : ''}`} ref={mapContainer} />
      {/* From the bottom up */}
      <div className="MapButtons">
        <CurrentLocationButton map={map.current} />
        { loadedPackId && (
          <>
            <LayersButton mapType={mapType} tileLayers={structureTileLayers} />
            { loadedMapType === 'water' && TRACE_DIRECTIONS.map(direction => (
              <TraceButton
                key={direction}
                direction={direction}
                traceable={crosshairFlowLabels !== undefined}
                active={traces[direction] !== null}
                onClick={() => toggleTrace(direction)}
              />
            ))}
            { loadedMapType === 'rocks' && (
              <ProfileButton active={profilePoints !== null} onClick={toggleProfile} />
            )}
          </>
        ) }
      </div>
      { loadedPackId && (
        <>
          { !profile && (
            <AddIcon fontSize="large" className="add-icon" style={{ pointerEvents: 'none' }} />
          )}
          <MapBottomSheet
            feature={underfootFeature}
            structures={structures}
            citations={citations}
            mapType={mapType}
            map={map.current}
            profileView={profile && {
              profile,
              units: underfootFeatures,
              position: profilePosition,
              onPositionChange: setProfilePosition,
              pointCount: profilePoints?.length ?? 0,
              followTrails,
              // It might still be looking
              trailFound: trail !== null,
              onFollowTrailsChange: setFollowTrails,
              onClose: () => setProfilePoints(null),
            }}
          />
        </>
      ) }
      { !loadedPackId && !packLoading && (
        <div
          style={{
            display: 'flex',
            flexDirection: 'column',
            alignItems: 'center',
            maxWidth: '50%',
            textAlign: 'center',
            gap: '20px',
          }}
        >
          <p>
            Welcome to Underfoot, an offline geologic and hydrologic map!
            <br />
            To get started, download some data to use offline.
          </p>
          <Button onClick={showPacksModal} variant="contained">DOWNLOAD MAP DATA</Button>
          <InstallButton />
        </div>
      )}
      <Modal
        open={packLoading}
        className="loading-modal"
      >
        <div className="inner">
          <CircularProgress />
        </div>
      </Modal>
    </div>
  );
}
