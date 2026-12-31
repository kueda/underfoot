import { Manifest } from './Manifest';
import { Pack } from './Pack';

export interface PackMetadata {
  admin1: string;
  admin2: string;
  bbox: PackBoundingBox;
  // Where the map starts when the pack loads, for packs where the center of
  // the bbox is somewhere empty, like the ocean
  default_center?: PackCenter;
  default_zoom?: number;
  description: string;
  id: string;
  name: string;
  path?: string;
  pmtiles_path?: string;
  updated_at: string;
}

export interface RemoteManifest {
  packs: PackMetadata[];
  updated_at: string;
}

export interface PackBoundingBox {
  bottom: number;
  left: number;
  right: number;
  top: number;
}

export interface PackCenter {
  lat: number;
  lon: number;
}

export interface UnderfootFeature {
  citation?: string;
  source: string;
  title?: string;
}

export interface RockUnit extends UnderfootFeature {
  code: string;
  // Matches the id property of the unit's features in the rocks tiles
  id: number;
  controlled_span?: string;
  description?: string;
  est_age?: number;
  formation?: string;
  grouping?: string;
  lithology: string;
  max_age?: number;
  min_age?: string;
  rock_type?: string;
  span?: string;
  title?: string;
}

export interface WaterFeature extends UnderfootFeature {
  layer: string;
  // How often it has water, e.g. perennial, intermittent, or ephemeral
  permanence?: string;
  type?: string;
}

export type UnzippedPackData = {
  context_pmtiles?: Blob;
  contours_pmtiles?: Blob;
  rocks_citations_csv?: Blob;
  // Only in packs whose sources have faults, folds, or strike and dip
  rocks_structures_pmtiles?: Blob;
  rocks_units_csv?: Blob;
  rocks_pmtiles?: Blob;
  water_citations_csv?: Blob;
  water_pmtiles?: Blob;
  ways_pmtiles?: Blob;
};

// A pack zip unzipped into the origin private file system
export interface ExtractedPack {
  // Where its files are, relative to the packs folder (see packFiles.ts)
  filesDir: string;
  // The text of the zip's pack.json, if it has one
  packJson?: string;
}

export interface DownloadOptions {
  onProgress?: (value: { loadedBytes: number; totalBytes: number }) => void;
  signal?: AbortSignal;
}

export interface PackStore {
  addFromFile: (file: File) => Promise<string>;
  currentPackId: string | null;
  download: (packId: string, options?: DownloadOptions) => Promise<void>;
  get: (packId: string) => Promise<Pack | undefined>;
  getCurrentPackId: () => Promise<string | null>;
  list: () => Promise<Pack[]>;
  listLocal: () => Promise<Pack[]>;
  manifest: Manifest | undefined;
  remove: (packId: string) => Promise<void>;
  setCurrent: (packId: string | null) => void;
  error: Error | null;
}
