export interface PlaceSearchOptions {
  /**
   * API workers open the existing index with never. Defaults to ifStale. A never open rejects at once with
   * "search index is being built" while a build holds the index directory.
   */
  build?: 'never' | 'ifStale';
  /**
   * Overrides the search directory beside each dataset. Regional indexes go in subdirectories. A stamped dataset
   * (an installed generation) is never written: its index is built only into an indexDir outside it.
   * A build uses the reserved .scratch directory inside its index directory.
   */
  indexDir?: string;
  /** Maximum sort memory in MiB. Defaults to 16. The v2 builder uses smaller runs under a tight memory cap. */
  buildMemoryMb?: number;
  /** Build threads. Defaults to 1. */
  threads?: number;
  /**
   * 'immich' (the default), or 'full': the full index the everything selection downloads into the dataset's
   * full-search directory (or `indexDir`), opened as it is and never built on the device.
   */
  profile?: 'immich' | 'full';
  /** Open and build at background priority (nice 19 on Linux) so a build yields the CPU to lookups. */
  background?: boolean;
}

/**
 * Honoured where the dataset searches with the immich-profile core (a selection that ships it); the format 3
 * index of the other selections rejects every option it is given.
 */
export interface SearchPlacesOptions {
  /** Language preferences in Accept-Language syntax. */
  lang?: string;
  lat?: number;
  lon?: number;
  zoom?: number;
  bbox?: [minLon: number, minLat: number, maxLon: number, maxLat: number];
  /** Comma-separated ISO alpha-2 country codes. */
  countrycodes?: string;
  /** Comma-separated address, poi, railway, natural or manmade layers. */
  layer?: string;
}

export declare class Geocoder {
  private constructor();
  static load(dir: string): Geocoder;
  close(): Promise<void>;
  info(): DatasetInfo;
  credits(): DataCredit[];
  reverse(lat: number, lng: number): Promise<ReverseAnswer>;
  reverseGeocode(lat: number, lng: number): Promise<string>;
  openPlaceSearch(options?: PlaceSearchOptions): Promise<'current' | 'built'>;
  searchPlaces(query: string, limit?: number, options?: SearchPlacesOptions): Promise<string>;
}

export interface TransportFile {
  name: string;
  sha256: string;
}

export declare class TransportDecoder {
  private constructor();
  write(chunk: Buffer): Promise<void>;
  cancel(): Promise<void>;
  finish(): Promise<string[]>;
}

export declare function createTransportDecoder(dir: string, files: TransportFile[]): TransportDecoder;

export interface Selection {
  region: string;
  mode: string;
  quality: string;
  poi_tier: string;
  water: string;
  names: string;
}
export interface Stamp {
  buildDate: string;
  buildVersion: number;
  patchVersion: number;
  preset: string;
  selection: Selection;
}
export interface DatasetInfo {
  buildDate: string | null;
  buildVersion: number | null;
  patchVersion: number | null;
  preset: string | null;
  selection: Selection | null;
  regions: string[];
  searchEngine: 'v2' | 'v3' | 'mixed';
  hasWater: boolean;
}
export interface DataCredit {
  id: string;
  text: string;
  url: string;
  licence: string;
  licence_url?: string;
  notices?: string[];
}
export interface NamedFeature { name: string; class: string; type: string; landmark?: boolean }
export type AddressField = 'landmark' | 'house_number' | 'road' | 'city' | 'town' | 'village' |
  'hamlet' | 'municipality' | 'state' | 'province' | 'region' | 'state_district' | 'county' |
  'district' | 'borough' | 'suburb' | 'quarter' | 'city_district' | 'neighbourhood' | 'city_block' |
  'locality' | 'isolated_dwelling' | 'farm' | 'square' | 'postcode' | 'postal_city' | 'country' | 'country_code';
export interface ReverseAnswer {
  licence?: string;
  display_name?: string;
  address?: Partial<Record<AddressField, string>>;
  places?: Array<{name: string; category: string; distance_m: number}>;
  water?: NamedFeature;
  island?: NamedFeature;
}
export interface LocationLine {
  city: string | null;
  state: string | null;
  country: string | null;
  countryCode: string | null;
  landmark: string | null;
  landmarkSource: 'poi' | 'water' | 'island' | null;
}
export declare function open(directory: string): Promise<Geocoder>;
export declare function immichLine(answer: ReverseAnswer): LocationLine;

export interface UpdateEstimates {
  ssd_seconds?: [number, number];
  hdd_seconds?: [number, number];
}
export interface Manifest {
  presets: Array<{ id: string; label?: string; description?: string; audience?: string | string[]; default?: boolean; update_estimates?: UpdateEstimates; recommended_memory_bytes?: number; selections: Selection }>;
  axes: Record<keyof Selection, { values: Record<string, { [key: string]: unknown; count?: number; count_by_region?: Partial<Record<string, number>> }> }>;
  /** Device footprints keyed by region/mode/quality/poi_tier/names. */
  search_budgets?: Partial<Record<string, { search_bytes?: number; search_scratch?: number }>>;
  patch_raw_sizes?: Record<string, number>;
  /** Peak additional bytes during a verified apply, including its raw patch. */
  patch_scratch_sizes?: Record<string, number>;
  build: { date: string; version: number; patch_version: number; previous?: string | null };
  components: Record<string, {
    files?: string[]; optional_files?: string[]; replaces?: string[]; extends?: string; dir?: string;
    variants?: Array<{ when?: Partial<Selection>; component: string }>;
  }>;
  files: Record<string, { size_raw: number; size_zst?: number; sha256: string; unit?: string }>;
  units?: Record<string, { transport_version: number; size: number; decode_scratch?: number; files: string[] }>;
  constraints?: Array<{ id: string; message: string; when?: Partial<Selection>; requires?: Partial<Selection> }>;
  search_index?: { dir: string; files: string[]; optional_files?: string[]; shipped?: Array<Partial<Selection>> };
}
export interface SelectionFiles {
  files: Record<string, { source: string; size: number; sha256: string }>;
  objects: Array<{path: string; bytes: number; files: string[]; unit: boolean; decodeScratch?: number}>;
}
export interface PlanRequest {
  latest: { latest: string; oldest_patches: string; build_version: number; patch_version: number };
  builds: Record<string, {
    manifest: Manifest;
    /** Contents of the day's checksums.sha256. */
    checksums?: string | null;
    /** Content lengths keyed by relative patch path. */
    patchSizes?: Record<string, number>;
  }>;
  local: Stamp | null;
  wanted: Selection;
  searchBytes: number;
  searchScratch: number;
  /** Old dataset bytes copied into scratch if the first hop cannot use hard links. */
  baseCopyBytes?: number;
  availableBytes?: number;
}
export interface DiskBudget {
  staging: number; intermediate: number; transport: number; searchScratch: number; total: number; shortfall: number | null;
}
export type UpdatePlan = {kind: 'ahead'; disk: DiskBudget} | {kind: 'current'; disk: DiskBudget} |
  {kind: 'fresh'; reason: string; bytes: number; disk: DiskBudget} |
  {kind: 'patch'; dates: string[]; dirs: string[]; bytes: number; disk: DiskBudget;
    patches: Array<{date: string; path: string; bytes: number; sha256: string}>};
export declare function resolveSelection(manifest: Manifest, preset: string, overrides: Partial<Selection>, audience: 'immich' | 'host'): Selection;
/** Compare the preset and all effective axes. Offline, compare the preset and the explicit overrides. */
export declare function stampMatches(stamp: Stamp, manifest: Manifest | null, preset: string, overrides: Partial<Selection>): boolean;
/** Planner inputs for the effective selection, or null when its mirror figures are unavailable. */
export declare function searchBudget(manifest: Manifest, selection: Selection): { searchBytes: number; searchScratch: number } | null;
export declare function resolveFiles(manifest: Manifest, selection: Selection, shippedSearch: boolean): SelectionFiles;
/** Dataset byte counts, including computed totals, are integer JavaScript numbers from zero through 2^53 inclusive. */
export declare function planUpdate(request: PlanRequest): UpdatePlan;
/** Run under the dataset locks in the nightly job. Re-hashes the serving generation at background
 * priority. On fresh reason 'integrity', mark the serving name bad and reinstall under a new name.
 * A rejected audit is retryable. */
export declare function planDailyUpdate(serving: string, request: PlanRequest): Promise<UpdatePlan>;
/** Run once per child with an absent or empty outDir and capture stderr for codec diagnostics.
 * The output becomes visible after success. After killing and reaping a child, sweep its
 * .geocoder-patch-output-* staging and scratch/geocoder-patch-* under the dataset writer lock. */
export declare function applyPatch(oldDir: string, patchFile: string, outDir: string, options: {threads: boolean; scratch: string}): void;
export declare function preparePatchBase(generation: string, destination: string): Promise<void>;
export declare function assemble(source: string, staging: string, files: SelectionFiles): Promise<void>;
export declare function verifyFiles(staging: string, files: SelectionFiles): Promise<Record<string, string>>;
export interface SmokePoints { landLat: number; landLon: number; oceanLat: number; oceanLon: number; query: string }
/** Hold the database dataset lock and root directory flock through publication.
 * Use a unique name for each publication and reuse it only to retry that publication.
 * A mismatched non-current destination is replaced during recovery. Supply the names
 * retained for lagging workers until cleanup has confirmed their release. */
export declare function publish(root: string, staging: string, name: string, stamp: Stamp, manifest: Manifest,
  shippedSearch: boolean, smoke: SmokePoints, retainedNames: string[]): Promise<void>;
