use geocoder_client::{
    plan::Stamp,
    selection::{stamp_matches, Audience, Catalog},
};
use serde_json::{json, Value};
use std::collections::BTreeMap;

fn template() -> Value {
    serde_json::from_str(include_str!("../../builder/configurations.template.json")).unwrap()
}

fn overrides(axis: &str, value: &str) -> BTreeMap<String, String> {
    BTreeMap::from([(axis.to_owned(), value.to_owned())])
}

#[test]
fn exposes_the_published_update_ranges_and_tier_counts() {
    let mut manifest = template();
    manifest["axes"]["poi_tier"]["values"]["major"]["count"] = json!(897_123);
    manifest["axes"]["water"]["values"]["all"]["count"] = json!(1_234_567);
    manifest["axes"]["poi_tier"]["values"]["major"]["count_by_region"] = json!({"europe": 134});
    let catalog: Catalog = serde_json::from_value(manifest).unwrap();
    let major = catalog.axes["poi_tier"].values["major"].as_ref().unwrap();
    assert_eq!(major.count_by_region.as_ref().unwrap()["europe"], 134);
    let streets = catalog.presets.iter().find(|p| p.id == "streets").unwrap();
    let times = streets.update_estimates.as_ref().unwrap();
    assert_eq!(times.ssd_seconds, [115, 115]);
    assert_eq!(times.hdd_seconds, [235, 913]);
    let count = |axis: &str, tier: &str| catalog.axes[axis].values[tier].as_ref().unwrap().count;
    assert_eq!(count("poi_tier", "major"), Some(897_123));
    assert_eq!(count("water", "all"), Some(1_234_567));
    assert_eq!(count("region", "planet"), None);
}

#[test]
fn ignores_only_the_malformed_display_field() {
    let mut manifest = template();
    let streets = manifest["presets"]
        .as_array_mut()
        .unwrap()
        .iter_mut()
        .find(|p| p["id"] == "streets")
        .unwrap();
    streets["update_estimates"]["ssd_seconds"] = json!([115]);
    streets["recommended_memory_bytes"] = json!(-1);
    let values = &mut manifest["axes"]["water"]["values"];
    values["all"]["count"] = json!(2.5);
    values["all"]["count_by_region"] = json!({"europe": 7});
    values["major"]["count"] = json!(42);
    values["major"]["count_by_region"] = json!({"europe": "many"});
    let catalog: Catalog = serde_json::from_value(manifest).unwrap();
    let streets = catalog.presets.iter().find(|p| p.id == "streets").unwrap();
    assert!(streets.update_estimates.is_none() && streets.recommended_memory_bytes.is_none());
    let values = &catalog.axes["water"].values;
    let all = values["all"].as_ref().unwrap();
    assert_eq!(all.count, None);
    assert_eq!(all.count_by_region.as_ref().unwrap()["europe"], 7);
    let major = values["major"].as_ref().unwrap();
    assert_eq!(major.count, Some(42));
    assert!(major.count_by_region.is_none());
}

#[test]
fn exposes_optional_free_memory_in_bytes() {
    let catalog: Catalog = serde_json::from_value(template()).unwrap();
    let memory = |id: &str| {
        let preset = catalog.presets.iter().find(|p| p.id == id).unwrap();
        preset.recommended_memory_bytes
    };
    assert_eq!(memory("cities"), None);
    assert_eq!(memory("max"), Some(2 * 1024_u64.pow(3)));
}

#[test]
fn resolves_only_published_audiences_and_axis_values() {
    let mut manifest = template();
    manifest["presets"][2]
        .as_object_mut()
        .unwrap()
        .remove("audience");
    manifest["axes"]["future"] = json!({"values": {"unknown": null}});
    let catalog: Catalog = serde_json::from_value(manifest).unwrap();
    for audience in [Audience::Host, Audience::Immich] {
        let sel = catalog
            .resolve("cities", &overrides("region", "oceania"), audience)
            .unwrap();
        assert_eq!(sel.region, "oceania");
        assert_eq!(sel.names, "en");
    }
    let none = BTreeMap::new();
    assert!(catalog.resolve("standard", &none, Audience::Immich).is_ok());
    assert!(catalog.resolve("everything", &none, Audience::Host).is_ok());
    for (id, audience) in [
        ("standard", Audience::Host),
        ("streets", Audience::Immich),
        ("everything", Audience::Immich),
        ("absent", Audience::Host),
    ] {
        assert!(catalog
            .resolve(id, &none, audience)
            .unwrap_err()
            .contains(id));
    }
    for (axis, value) in [
        ("region", "atlantis"),
        ("future", "unknown"),
        ("unknown", "x"),
    ] {
        let err = catalog
            .resolve("cities", &overrides(axis, value), Audience::Host)
            .unwrap_err();
        assert!(err.contains(axis) && err.contains(value), "{err}");
    }
    let err = catalog
        .resolve("cities", &overrides("quality", "exact"), Audience::Immich)
        .unwrap_err();
    assert!(err.contains("admin-minimal-needs-simplified"), "{err}");
}

#[test]
fn checks_the_publishers_base_selection_and_missing_axes() {
    let mut manifest = template();
    manifest["presets"][0]["selections"]["region"] = json!("atlantis");
    let catalog: Catalog = serde_json::from_value(manifest.clone()).unwrap();
    assert!(catalog
        .resolve("cities", &BTreeMap::new(), Audience::Host)
        .unwrap_err()
        .contains("atlantis"));
    manifest["presets"][0]["selections"]
        .as_object_mut()
        .unwrap()
        .remove("region");
    let catalog: Catalog = serde_json::from_value(manifest).unwrap();
    assert!(catalog
        .resolve("cities", &BTreeMap::new(), Audience::Host)
        .unwrap_err()
        .contains("region"));
}

#[test]
fn compares_every_resolved_axis_with_a_manifest_and_only_recorded_settings_offline() {
    let mut manifest = template();
    let stamp: Stamp = serde_json::from_value(json!({
        "buildDate":"2026-12-03","buildVersion":1,"patchVersion":1,"preset":"cities",
        "selection":manifest["presets"][0]["selections"]
    }))
    .unwrap();
    let none = BTreeMap::new();
    let catalog = serde_json::from_value(manifest.clone()).unwrap();
    assert!(stamp_matches(&stamp, Some(&catalog), "cities", &none));
    assert!(!stamp_matches(
        &stamp,
        Some(&catalog),
        "cities",
        &overrides("region", "atlantis")
    ));
    manifest["presets"][0]["selections"]["names"] = json!("all");
    let changed = serde_json::from_value(manifest).unwrap();
    for publisher in [Some(&changed), None] {
        assert!(!stamp_matches(&stamp, publisher, "standard", &none));
        assert!(!stamp_matches(
            &stamp,
            publisher,
            "cities",
            &overrides("region", "oceania")
        ));
        assert!(stamp_matches(
            &stamp,
            publisher,
            "cities",
            &overrides("names", "en")
        ));
    }
    assert!(!stamp_matches(&stamp, Some(&changed), "cities", &none));
    let withdrawn = serde_json::from_value(json!({"presets": [], "axes": {}})).unwrap();
    assert!(!stamp_matches(&stamp, Some(&withdrawn), "cities", &none));
    assert!(stamp_matches(&stamp, None, "cities", &none));
    assert!(!stamp_matches(
        &stamp,
        None,
        "cities",
        &overrides("unknown", "en")
    ));
}

#[test]
fn search_budget_uses_the_effective_region_and_accepts_legacy_or_damaged_manifests() {
    use geocoder_client::selection::{SearchBudget, SearchBudgets};
    let catalog: Catalog = serde_json::from_value(template()).unwrap();
    let mut sel = catalog
        .resolve("cities", &overrides("region", "europe"), Audience::Immich)
        .unwrap();
    let budgets: SearchBudgets = serde_json::from_value(json!({"search_budgets":{
        "europe/admin-minimal/simplified/landmarks/en":{"search_bytes":11,"search_scratch":13},
        "planet/admin-minimal/simplified/landmarks/en":{"search_bytes":99,"search_scratch":101},
        "europe/no-addresses/simplified/major/all":{"search_bytes":-1,"search_scratch":100}
    }}))
    .unwrap();
    let mut manifest = template();
    manifest["build"]["date"] = json!("2026-10-19");
    manifest["search_budgets"] = json!({
        "europe/admin-minimal/simplified/landmarks/en": {"search_bytes": 11, "search_scratch": 13}
    });
    let parsed: geocoder_client::resolve::Manifest = serde_json::from_value(manifest).unwrap();
    assert_eq!(parsed.search_budget(&sel), budgets.for_selection(&sel));
    sel.water = "all".into();
    assert_eq!(
        budgets.for_selection(&sel),
        Some(SearchBudget {
            search_bytes: 11,
            search_scratch: 13
        })
    );
    sel.names = "all".into();
    assert_eq!(budgets.for_selection(&sel), None);
    let streets = catalog
        .resolve("streets", &overrides("region", "europe"), Audience::Immich)
        .unwrap();
    assert_eq!(budgets.for_selection(&streets), None);
    for damaged in [json!({}), json!({"search_budgets":42})] {
        assert_eq!(
            serde_json::from_value::<SearchBudgets>(damaged)
                .unwrap()
                .for_selection(&sel),
            None
        );
    }
}

#[test]
fn a_search_budget_row_must_be_an_object_with_named_fields() {
    use geocoder_client::selection::{SearchBudget, SearchBudgets};
    let catalog: Catalog = serde_json::from_value(template()).unwrap();
    let europe = catalog
        .resolve("cities", &overrides("region", "europe"), Audience::Immich)
        .unwrap();
    let planet = catalog
        .resolve("cities", &BTreeMap::new(), Audience::Immich)
        .unwrap();
    let budgets: SearchBudgets = serde_json::from_value(json!({"search_budgets":{
        "europe/admin-minimal/simplified/landmarks/en":[0, 0],
        "planet/admin-minimal/simplified/landmarks/en":{"search_bytes":99,"search_scratch":101}
    }}))
    .unwrap();
    assert_eq!(budgets.for_selection(&europe), None);
    assert_eq!(
        budgets.for_selection(&planet),
        Some(SearchBudget {
            search_bytes: 99,
            search_scratch: 101
        })
    );
}
