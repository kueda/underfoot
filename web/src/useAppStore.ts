import { create } from 'zustand';

interface CurrentPackState {
  currentPackId: string | null;
  setCurrentPackId: (id: string | null) => void;
}

export const ROCKS = 'rocks';
export const WATER = 'water';

type MapType = typeof ROCKS | typeof WATER;

interface MapTypeState {
  mapType: MapType;
  setMapType: (type: MapType) => void;
}

// Geologic structures that show and hide together. Folds go with faults.
export type StructureGroup = 'faults' | 'dips';

type StructureVisibility = Record<StructureGroup, boolean>;

interface StructuresState {
  // What to show on the rocks map, if the pack has it
  visible: StructureVisibility;
  setVisible: (group: StructureGroup, visible: boolean) => void;
}

const STRUCTURES_STORAGE_KEY = 'underfoot-structures';

// Strike and dip symbols crowd the map, so they start out hidden
const DEFAULT_STRUCTURE_VISIBILITY: StructureVisibility = { faults: true, dips: false };

// Roads that show and hide together, on both maps
export type RoadGroup = 'highways' | 'roads' | 'trails';

type RoadVisibility = Record<RoadGroup, boolean>;

interface RoadsState {
  visible: RoadVisibility;
  setVisible: (group: RoadGroup, visible: boolean) => void;
}

const ROADS_STORAGE_KEY = 'underfoot-roads';

const DEFAULT_ROAD_VISIBILITY: RoadVisibility = { highways: true, roads: true, trails: true };

// localStorage throws when the browser blocks it, and all that loses is what
// was showing last time
function storedVisibility<Group extends string>(
  key: string,
  defaults: Record<Group, boolean>,
): Record<Group, boolean> {
  const visibility = { ...defaults };
  try {
    const stored = JSON.parse(localStorage.getItem(key) ?? '{}') as unknown;
    for (const group of Object.keys(visibility) as Group[]) {
      const value = (stored as Partial<Record<Group, boolean>> | null)?.[group];
      if (typeof value === 'boolean') visibility[group] = value;
    }
  }
  catch {
    return visibility;
  }
  return visibility;
}

function storeVisibility(key: string, visibility: Record<string, boolean>) {
  try {
    localStorage.setItem(key, JSON.stringify(visibility));
  }
  catch {
    // See above
  }
}

interface PacksModalState {
  packsModalShown: boolean;
  // Pack the user should be nudged to download, e.g. when a shared link points
  // to a pack that isn't downloaded yet.
  requestedPackId: string | null;
  showPacksModal: () => void;
  // Opens the packs modal and highlights a specific pack to download.
  requestPack: (packId: string) => void;
  hidePacksModal: () => void;
}

interface LogEntry {
  body: string;
  date: Date;
}

interface LogState {
  log: LogEntry[];
  logModalShown: boolean;
  addLog: (message: string) => void;
  showLogModal: () => void;
  hideLogModal: () => void;
}

interface AboutModalState {
  aboutModalShown: boolean;
  showAboutModal: () => void;
  hideAboutModal: () => void;
}

export interface AppState {
  currentPack: CurrentPackState;
  map: MapTypeState;
  structures: StructuresState;
  roads: RoadsState;
  packsModal: PacksModalState;
  logging: LogState;
  aboutModal: AboutModalState;
}

const useAppStore = create<AppState>(set => ({
  currentPack: {
    currentPackId: null,
    setCurrentPackId: (id: string | null) => set(state => {
      // Directly updating the currentPackId property to avoid unnecessary object creation
      state.currentPack.currentPackId = id;
      return { currentPack: state.currentPack };
    }),
  },
  map: {
    mapType: 'rocks',
    setMapType: (type: MapType) => set(state => {
      // Directly updating the mapType property to avoid unnecessary object creation
      state.map.mapType = type;
      return { map: state.map };
    }),
  },
  structures: {
    visible: storedVisibility(STRUCTURES_STORAGE_KEY, DEFAULT_STRUCTURE_VISIBILITY),
    setVisible: (group: StructureGroup, visible: boolean) => set(state => {
      // Directly updating the visible property to avoid unnecessary object creation
      state.structures.visible = { ...state.structures.visible, [group]: visible };
      storeVisibility(STRUCTURES_STORAGE_KEY, state.structures.visible);
      return { structures: state.structures };
    }),
  },
  roads: {
    visible: storedVisibility(ROADS_STORAGE_KEY, DEFAULT_ROAD_VISIBILITY),
    setVisible: (group: RoadGroup, visible: boolean) => set(state => {
      // Directly updating the visible property to avoid unnecessary object creation
      state.roads.visible = { ...state.roads.visible, [group]: visible };
      storeVisibility(ROADS_STORAGE_KEY, state.roads.visible);
      return { roads: state.roads };
    }),
  },
  packsModal: {
    packsModalShown: false,
    requestedPackId: null,
    showPacksModal: () => set(state => {
      // Directly updating the packsModalShown property to avoid unnecessary object creation
      state.packsModal.packsModalShown = true;
      return { packsModal: state.packsModal };
    }),
    requestPack: (packId: string) => set(state => {
      state.packsModal.packsModalShown = true;
      state.packsModal.requestedPackId = packId;
      return { packsModal: state.packsModal };
    }),
    hidePacksModal: () => set(state => {
      // Directly updating the packsModalShown property to avoid unnecessary object creation
      state.packsModal.packsModalShown = false;
      state.packsModal.requestedPackId = null;
      return { packsModal: state.packsModal };
    }),
  },
  logging: {
    log: [],
    logModalShown: false,
    addLog: (message: string) => {
      console.log(message);
      set(state => {
        state.logging.log.push({ date: new Date(), body: message });
        return { logging: state.logging };
      });
    },
    showLogModal: () => set(state => {
      state.logging.logModalShown = true;
      return { logging: state.logging };
    }),
    hideLogModal: () => set(state => {
      state.logging.logModalShown = false;
      return { logging: state.logging };
    }),
  },
  aboutModal: {
    aboutModalShown: false,
    showAboutModal: () => set(state => {
      state.aboutModal.aboutModalShown = true;
      return { aboutModal: state.aboutModal };
    }),
    hideAboutModal: () => set(state => {
      state.aboutModal.aboutModalShown = false;
      return { aboutModal: state.aboutModal };
    }),
  },
}));

// Selectors
// Since state is divided into sub-objects that don't change, I don't want to
// extract them from state b/c changes to their members will never register.
// Exporting only these selectors ensures I'm only accessing the data that I can
// react to.
export const useCurrentPackId = () => useAppStore(s => s.currentPack.currentPackId);
export const useSetCurrentPackId = () => useAppStore(s => s.currentPack.setCurrentPackId);
export const useMapType = () => useAppStore(s => s.map.mapType);
export const useSetMapType = () => useAppStore(s => s.map.setMapType);
export const useStructureVisibility = () => useAppStore(s => s.structures.visible);
export const useSetStructureVisible = () => useAppStore(s => s.structures.setVisible);
export const useRoadVisibility = () => useAppStore(s => s.roads.visible);
export const useSetRoadVisible = () => useAppStore(s => s.roads.setVisible);
export const usePacksModalShown = () => useAppStore(s => s.packsModal.packsModalShown);
export const useRequestedPackId = () => useAppStore(s => s.packsModal.requestedPackId);
export const useShowPacksModal = () => useAppStore(s => s.packsModal.showPacksModal);
export const useRequestPack = () => useAppStore(s => s.packsModal.requestPack);
export const useHidePacksModal = () => useAppStore(s => s.packsModal.hidePacksModal);
export const useAboutModalShown = () => useAppStore(s => s.aboutModal.aboutModalShown);
export const useShowAboutModal = () => useAppStore(s => s.aboutModal.showAboutModal);
export const useHideAboutModal = () => useAppStore(s => s.aboutModal.hideAboutModal);

// For use outside components
export const structureVisibility = () => useAppStore.getState().structures.visible;
export const roadVisibility = () => useAppStore.getState().roads.visible;

// Export addLog function for use outside components
export const addLog = (message: string) => {
  useAppStore.getState().logging.addLog(message);
};

export const useLogging = () => {
  const log = useAppStore(s => s.logging.log);
  const showLogModal = useAppStore(s => s.logging.showLogModal);
  const hideLogModal = useAppStore(s => s.logging.hideLogModal);
  const logModalShown = useAppStore(s => s.logging.logModalShown);
  const addLogFn = useAppStore(s => s.logging.addLog);
  return {
    add: addLogFn,
    showLogModal,
    hideLogModal,
    log,
    logModalShown,
  };
};
