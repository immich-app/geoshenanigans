//! Presets as published in configurations.json.
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

#[derive(Deserialize, Serialize, Debug, Clone)]
#[serde(untagged)]
pub enum Audiences {
    One(String),
    Many(Vec<String>),
}

#[derive(Deserialize, Debug, Clone)]
pub struct Preset {
    pub id: String,
    pub label: Option<String>,
    pub description: Option<String>,
    pub audience: Option<Audiences>,
    pub selections: BTreeMap<String, String>,
}
