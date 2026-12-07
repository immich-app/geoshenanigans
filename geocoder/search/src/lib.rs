//! Geocoder-native forward place search over the geocoder's own files. The index is an fst over
//! folded names plus compact postings that point at existing records (place nodes, boundary
//! polygons, POI records); names come from the existing string tiers and context from reverse
//! geocoding. Built from the installed files (or shipped), memory-mapped at query time.
pub mod build;
pub mod constants;
pub mod dataset;
pub mod entities;
pub mod extras;
#[cfg(test)]
mod fixture;
pub mod index;
pub mod keys;
pub mod model;
pub mod multi;
pub mod profile;
pub mod query;
pub mod reader;
pub mod request_params;
pub mod result;
#[cfg(feature = "routed-keys")]
pub mod routed_keys;
pub mod sort;
pub mod tags;
pub mod text;
pub mod varint;
