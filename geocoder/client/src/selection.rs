//! Presets as published in configurations.json.
use crate::plan::Stamp;
use crate::resolve::{Constraint, RegionSelection};
use serde::de::value::{Error, MapDeserializer};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Deserializer, Serialize};
use std::collections::BTreeMap;

#[derive(Deserialize, Serialize, Debug, Clone)]
#[serde(untagged)]
pub enum Audiences {
    One(String),
    Many(Vec<String>),
}

// Display metadata is independent of the axes that resolve a preset or identify its stamp.
fn display_field<'de, D: Deserializer<'de>, T: DeserializeOwned>(
    d: D,
) -> Result<Option<T>, D::Error> {
    let value = serde_json::Value::deserialize(d)?;
    Ok(serde_json::from_value(value).ok())
}

fn seconds_range<'de, D: Deserializer<'de>>(d: D) -> Result<[u32; 2], D::Error> {
    let range = <[u32; 2]>::deserialize(d)?;
    if range[0] > range[1] {
        return Err(serde::de::Error::custom("reversed update estimate"));
    }
    Ok(range)
}

#[derive(Deserialize, Debug, Clone)]
pub struct UpdateEstimates {
    #[serde(deserialize_with = "seconds_range")]
    pub ssd_seconds: [u32; 2],
    #[serde(deserialize_with = "seconds_range")]
    pub hdd_seconds: [u32; 2],
}

/// Logical bytes of the installed device index and peak simultaneous temporary files.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize, Serialize)]
pub struct SearchBudget {
    #[serde(rename(serialize = "searchBytes"))]
    pub search_bytes: u64,
    #[serde(rename(serialize = "searchScratch"))]
    pub search_scratch: u64,
}

#[derive(Default, Deserialize, Debug)]
pub struct SearchBudgets {
    #[serde(default, deserialize_with = "display_field")]
    search_budgets: Option<BTreeMap<String, BudgetEntry>>,
}

#[derive(Debug)]
struct BudgetEntry(Option<SearchBudget>);
impl<'de> Deserialize<'de> for BudgetEntry {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        const JS_INTEGER_LIMIT: u64 = 1 << 53;
        // Serde also reads a struct from a sequence: [0, 0] would be a budget of nothing.
        let value = serde_json::Value::deserialize(d)?;
        if !value.is_object() {
            return Ok(Self(None));
        }
        let row: Option<SearchBudget> = serde_json::from_value(value).ok();
        Ok(Self(row.filter(|r| {
            r.search_bytes <= JS_INTEGER_LIMIT && r.search_scratch <= JS_INTEGER_LIMIT
        })))
    }
}

impl SearchBudgets {
    pub fn for_selection(&self, selection: &RegionSelection) -> Option<SearchBudget> {
        // Water is a reverse-only subdirectory, excluded from both search fingerprints.
        let key = [
            &selection.region,
            &selection.mode,
            &selection.quality,
            &selection.poi_tier,
            &selection.names,
        ]
        .map(String::as_str)
        .join("/");
        self.search_budgets.as_ref()?.get(&key)?.0
    }
}

#[derive(Deserialize, Debug, Clone)]
pub struct Preset {
    pub id: String,
    pub label: Option<String>,
    pub description: Option<String>,
    pub audience: Option<Audiences>,
    #[serde(default, deserialize_with = "display_field")]
    pub update_estimates: Option<UpdateEstimates>,
    #[serde(default, deserialize_with = "display_field")]
    pub recommended_memory_bytes: Option<u64>,
    pub selections: BTreeMap<String, String>,
}

#[derive(Clone, Copy, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Audience {
    Immich,
    Host,
}

impl Audience {
    fn name(self) -> &'static str {
        match self {
            Self::Immich => "immich",
            Self::Host => "host",
        }
    }
}

impl Audiences {
    fn includes(&self, audience: Audience) -> bool {
        match self {
            Self::One(name) => name == audience.name(),
            Self::Many(names) => names.iter().any(|name| name == audience.name()),
        }
    }
}

#[derive(Deserialize)]
pub struct AxisValue {
    #[serde(default, deserialize_with = "display_field")]
    pub count: Option<u64>,
    #[serde(default, deserialize_with = "display_field")]
    pub count_by_region: Option<BTreeMap<String, u64>>,
}

#[derive(Deserialize)]
pub struct Axis {
    pub values: BTreeMap<String, Option<AxisValue>>,
}

/// The part of configurations.json needed to choose a dataset.
#[derive(Deserialize)]
pub struct Catalog {
    pub presets: Vec<Preset>,
    pub axes: BTreeMap<String, Axis>,
    #[serde(default)]
    constraints: Vec<Constraint>,
}

impl Catalog {
    pub fn resolve(
        &self,
        id: &str,
        overrides: &BTreeMap<String, String>,
        audience: Audience,
    ) -> Result<RegionSelection, String> {
        let preset = self
            .presets
            .iter()
            .find(|p| p.id == id && p.audience.as_ref().is_some_and(|a| a.includes(audience)))
            .ok_or_else(|| format!("Unavailable geocoder preset: {id} for {}", audience.name()))?;
        self.selection(preset, overrides)
    }

    fn selection(
        &self,
        preset: &Preset,
        overrides: &BTreeMap<String, String>,
    ) -> Result<RegionSelection, String> {
        let mut values = preset.selections.clone();
        values.extend(overrides.clone());
        let fields = values
            .iter()
            .map(|(axis, value)| (axis.as_str(), value.as_str()));
        let selection = RegionSelection::deserialize(MapDeserializer::<_, Error>::new(fields))
            .map_err(|err| format!("Invalid geocoder preset {}: {err}", preset.id))?;
        for (axis, value) in &values {
            if selection.axis(axis).is_none()
                || !self
                    .axes
                    .get(axis)
                    .is_some_and(|a| a.values.contains_key(value))
            {
                return Err(format!("Invalid geocoder {axis}: {value}"));
            }
        }
        if let Some(c) = self.constraints.iter().find(|c| c.rules_out(&selection)) {
            return Err(format!("{}: {}", c.id, c.message));
        }
        Ok(selection)
    }
}

/// The preset id is part of a stamp's identity. With a catalog, compare all
/// effective axes. Offline, only explicit overrides can differ from the stamp.
pub fn stamp_matches(
    stamp: &Stamp,
    catalog: Option<&Catalog>,
    id: &str,
    overrides: &BTreeMap<String, String>,
) -> bool {
    if stamp.preset != id {
        return false;
    }
    match catalog {
        Some(catalog) => catalog
            .presets
            .iter()
            .find(|p| p.id == id)
            .is_some_and(|p| {
                catalog
                    .selection(p, overrides)
                    .is_ok_and(|s| s == stamp.selection)
            }),
        None => stamp.selection.matches(overrides),
    }
}
