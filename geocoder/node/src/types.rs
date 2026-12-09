//! Type definitions for the serde values crossing the addon boundary.
//! napi emits these in the consuming module when linking the rlib.
#![allow(dead_code)]
use napi_derive::napi;
use serde_json::Value;

macro_rules! interface {
    ($name:ident { $($fields:tt)* }) => {
        #[cfg_attr(feature = "native-core", napi(object, namespace = "geocoder", object_from_js = false, object_to_js = false))]
        #[cfg_attr(not(feature = "native-core"), napi(object, object_from_js = false, object_to_js = false))]
        pub struct $name { $($fields)* }
    };
}

interface! { Selection {
    pub region: String,
    pub mode: String,
    pub quality: String,
    #[napi(js_name = "poi_tier")]
    pub poi_tier: String,
    pub water: String,
    pub names: String,
} }

interface! { Stamp {
    pub build_date: String,
    pub build_version: f64,
    pub patch_version: f64,
    pub preset: String,
    pub selection: Selection,
} }

interface! { DatasetInfo {
    #[napi(ts_type = "string | null")]
    pub build_date: Value,
    #[napi(ts_type = "number | null")]
    pub build_version: Value,
    #[napi(ts_type = "number | null")]
    pub patch_version: Value,
    #[napi(ts_type = "string | null")]
    pub preset: Value,
    #[napi(ts_type = "Selection | null")]
    pub selection: Value,
    pub regions: Vec<String>,
    #[napi(ts_type = "'v2' | 'v3' | 'mixed'")]
    pub search_engine: Value,
    pub has_water: bool,
} }

interface! { DataCredit {
    pub id: String,
    pub text: String,
    pub url: String,
    pub licence: String,
    #[napi(js_name = "licence_url")]
    pub licence_url: Option<String>,
    pub notices: Option<Vec<String>>,
} }

interface! { NamedFeature {
    pub name: String,
    pub class: String,
    pub r#type: String,
    pub landmark: Option<bool>,
} }

interface! { ReverseAnswer {
    pub licence: Option<String>,
    #[napi(js_name = "display_name")]
    pub display_name: Option<String>,
    #[napi(ts_type = "Partial<Record<'landmark' | 'house_number' | 'road' | 'city' | 'town' | 'village' | 'hamlet' | 'municipality' | 'state' | 'province' | 'region' | 'state_district' | 'county' | 'district' | 'borough' | 'suburb' | 'quarter' | 'city_district' | 'neighbourhood' | 'city_block' | 'locality' | 'isolated_dwelling' | 'farm' | 'square' | 'postcode' | 'postal_city' | 'country' | 'country_code', string>>")]
    pub address: Option<Value>,
    #[napi(ts_type = "Array<{name: string; category: string; distance_m: number}>")]
    pub places: Option<Value>,
    pub water: Option<NamedFeature>,
    pub island: Option<NamedFeature>,
} }

interface! { LocationLine {
    #[napi(ts_type = "string | null")]
    pub city: Value,
    #[napi(ts_type = "string | null")]
    pub state: Value,
    #[napi(ts_type = "string | null")]
    pub country: Value,
    #[napi(ts_type = "string | null")]
    pub country_code: Value,
    #[napi(ts_type = "string | null")]
    pub landmark: Value,
    #[napi(ts_type = "'poi' | 'water' | 'island' | null")]
    pub landmark_source: Value,
} }

interface! { UpdateEstimates {
    #[napi(js_name = "ssd_seconds", ts_type = "[number, number]")]
    pub ssd_seconds: Option<Value>,
    #[napi(js_name = "hdd_seconds", ts_type = "[number, number]")]
    pub hdd_seconds: Option<Value>,
} }

interface! { Manifest {
    #[napi(ts_type = "Array<{ id: string; label?: string; description?: string; audience?: string | string[]; default?: boolean; update_estimates?: UpdateEstimates; recommended_memory_bytes?: number; selections: Selection }>")]
    pub presets: Value,
    #[napi(ts_type = "Record<keyof Selection, { values: Record<string, { [key: string]: unknown; count?: number; count_by_region?: Partial<Record<string, number>> }> }>")]
    pub axes: Value,
    #[napi(js_name = "search_budgets", ts_type = "Partial<Record<string, { search_bytes?: number; search_scratch?: number }>>")]
    pub search_budgets: Option<Value>,
    #[napi(js_name = "patch_raw_sizes", ts_type = "Record<string, number>")]
    pub patch_raw_sizes: Option<Value>,
    /// Peak additional bytes during a verified apply, including its raw patch.
    #[napi(js_name = "patch_scratch_sizes", ts_type = "Record<string, number>")]
    pub patch_scratch_sizes: Option<Value>,
    #[napi(ts_type = "{ date: string; version: number; patch_version: number; previous?: string | null }")]
    pub build: Value,
    #[napi(ts_type = "Record<string, { files?: string[]; optional_files?: string[]; replaces?: string[]; extends?: string; dir?: string; variants?: Array<{ when?: Partial<Selection>; component: string }>; }>")]
    pub components: Value,
    #[napi(ts_type = "Record<string, { size_raw: number; size_zst?: number; sha256: string; unit?: string }>")]
    pub files: Value,
    #[napi(ts_type = "Record<string, { transport_version: number; size: number; decode_scratch?: number; files: string[] }>")]
    pub units: Option<Value>,
    #[napi(ts_type = "Array<{ id: string; message: string; when?: Partial<Selection>; requires?: Partial<Selection> }>")]
    pub constraints: Option<Value>,
    #[napi(js_name = "search_index", ts_type = "{ dir: string; files: string[]; optional_files?: string[]; shipped?: Array<Partial<Selection>> }")]
    pub search_index: Option<Value>,
} }

interface! { SelectionFiles {
    #[napi(ts_type = "Record<string, { source: string; size: number; sha256: string }>")]
    pub files: Value,
    #[napi(ts_type = "Array<{path: string; bytes: number; files: string[]; unit: boolean; decodeScratch?: number}>")]
    pub objects: Value,
} }

interface! { PlanRequest {
    #[napi(ts_type = "{ latest: string; oldest_patches: string; build_version: number; patch_version: number }")]
    pub latest: Value,
    #[napi(ts_type = "Record<string, { manifest: Manifest; checksums?: string | null; patchSizes?: Record<string, number>; }>")]
    pub builds: Value,
    #[napi(ts_type = "Stamp | null")]
    pub local: Value,
    pub wanted: Selection,
    pub search_bytes: f64,
    pub search_scratch: f64,
    pub base_copy_bytes: Option<f64>,
    pub available_bytes: Option<f64>,
} }

interface! { DiskBudget {
    pub staging: f64,
    pub intermediate: f64,
    pub transport: f64,
    pub search_scratch: f64,
    pub total: f64,
    #[napi(ts_type = "number | null")]
    pub shortfall: Value,
} }

#[cfg_attr(
    feature = "native-core",
    napi(
        namespace = "geocoder",
        discriminant = "kind",
        discriminant_case = "lowercase",
        object_from_js = false,
        object_to_js = false
    )
)]
#[cfg_attr(
    not(feature = "native-core"),
    napi(
        discriminant = "kind",
        discriminant_case = "lowercase",
        object_from_js = false,
        object_to_js = false
    )
)]
pub enum UpdatePlan {
    Ahead {
        disk: DiskBudget,
    },
    Current {
        disk: DiskBudget,
    },
    Fresh {
        reason: String,
        bytes: f64,
        disk: DiskBudget,
    },
    Patch {
        dates: Vec<String>,
        dirs: Vec<String>,
        bytes: f64,
        disk: DiskBudget,
        #[napi(ts_type = "Array<{date: string; path: string; bytes: number; sha256: string}>")]
        patches: Value,
    },
}
