use geocoder_client::{
    plan::{plan, Request},
    stage::assemble,
    verify::publish,
};
use serde_json::{json, Value};
use std::fs;

fn input() -> Value {
    let selection = json!({"region":"oceania","mode":"admin","quality":"exact","poi_tier":"none","names":"en","water":"none"});
    let hash = "a".repeat(64);
    let build = |date, prev, size| {
        json!({
            "manifest":{"build":{"date":date,"previous":prev,"version":3,"patch_version":4},
            "components":{"mode.admin":{"files":["{region}/admin/a"]},"quality.exact":{},"poi_tier.none":{},"water.none":{},"names.en":{}},
            "files":{"oceania/admin/a":{"size_raw":size,"size_zst":10,"sha256":hash}}},
            "checksums":format!("{hash}  ./oceania/admin/patch.gcpatch\n"),"patchSizes":{"oceania/admin/patch.gcpatch":3}
        })
    };
    json!({"latest":{"latest":"2026-12-03","oldest_patches":"2026-11-30","build_version":3,"patch_version":4},
        "builds":{"2026-12-03":build("2026-12-03","2026-12-01",100),"2026-12-01":build("2026-12-01","2026-11-30",180)},
        "wanted":selection,"local":{"buildDate":"2026-11-30","buildVersion":3,"patchVersion":4,"selection":selection,"preset":"custom"},
        "searchBytes":12,"searchScratch":15})
}
fn result(v: Value) -> Value {
    let input: Request = serde_json::from_value(v).unwrap();
    serde_json::to_value(plan(&input).unwrap()).unwrap()
}
#[test]
fn patches_stop_at_the_pruned_local_manifest_and_apply_in_date_order() {
    let p = result(input());
    assert_eq!(p["kind"], "patch");
    assert_eq!(p["dates"], json!(["2026-12-01", "2026-12-03"]));
    assert_eq!(p["dirs"], json!(["oceania/admin"]));
    assert_eq!(p["bytes"], 6);
    assert_eq!(p["disk"]["staging"], 112);
    assert_eq!(p["disk"]["intermediate"], 180);
    assert_eq!(p["disk"]["transport"], 3);
    assert_eq!(p["disk"]["total"], 310);
}
#[test]
fn current_generation_needs_no_disk_or_chain() {
    let mut i = input();
    i["local"]["buildDate"] = i["latest"]["latest"].clone();
    i["builds"]["2026-12-03"]["checksums"] = Value::Null;
    let p = result(i);
    assert_eq!(p["kind"], "current");
    assert_eq!(p["disk"]["total"], 0);
}
#[test]
fn fresh_target_costs_and_fallback_reasons() {
    for (path, value, reason) in [
        ("/local", Value::Null, "uninstalled"),
        ("/local/buildDate", json!("2026-11-29"), "expired"),
        ("/local/selection/names", json!("all"), "selection"),
        ("/local/buildVersion", json!(1), "version"),
        ("/local/patchVersion", json!(5), "version"),
        (
            "/builds/2026-12-01/manifest/build/patch_version",
            json!(5),
            "version",
        ),
        (
            "/builds/2026-12-03/manifest/build/previous",
            json!("2026-12-02"),
            "chain",
        ),
        (
            "/builds/2026-12-01/manifest/build/previous",
            json!("2026-12-01"),
            "chain",
        ),
        ("/builds/2026-12-01/checksums", Value::Null, "checksum"),
        ("/builds/2026-12-01/checksums", json!("bad"), "checksum"),
        ("/builds/2026-12-01/patchSizes", json!({}), "patch"),
    ] {
        let mut i = input();
        *i.pointer_mut(path).unwrap() = value;
        let p = result(i);
        assert_eq!(p["reason"], reason, "{path}");
        assert_eq!(p["kind"], "fresh");
        assert_eq!(p["bytes"], 10);
        assert_eq!(p["disk"]["total"], 137);
    }
}
#[test]
fn only_a_verified_open_generation_can_replace_the_pointer() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let i = input();
    let r: Request = serde_json::from_value(i).unwrap();
    let build = &r.builds[&r.latest.latest].manifest;
    let source = root.join("parts");
    fs::create_dir_all(source.join("oceania/admin")).unwrap();
    let spec = build.resolve(&r.wanted, false).unwrap();
    let stage = root.join("staging");
    assert!(assemble(&source, &stage, &spec).is_err());
    fs::write(source.join("oceania/admin/a"), b"flat").unwrap();
    assemble(&source, &stage, &spec).unwrap();
    fs::write(root.join("current"), "serving\n").unwrap();
    let mut stamp = r.local.unwrap();
    stamp.build_date = r.latest.latest;
    assert!(publish(root, &stage, "../bad", &stamp, build, false, |_| Ok(())).is_err());
    assert!(publish(root, &stage, "next", &stamp, build, false, |_| Ok(())).is_err());
    assert_eq!(
        fs::read_to_string(root.join("current")).unwrap(),
        "serving\n"
    );
}

#[test]
fn location_fields_follow_the_address_and_landmark_priority() {
    use geocoder_client::location::immich_line;
    let value = json!({"address":{"town":"San Juan","state":"Puerto Rico","country_code":"us","country":"United States","landmark":"Castle"},
       "water":{"name":"Bay","landmark":true},"island":{"name":"Island","landmark":true},"new_field":123});
    let line = |answer: &Value| serde_json::to_value(immich_line(answer).unwrap()).unwrap();
    let mut v = value.clone();
    assert_eq!(
        line(&v),
        json!({"city":"San Juan","state":"Puerto Rico","country":"Puerto Rico","countryCode":"PR","landmark":"Bay","landmarkSource":"water"})
    );
    v["water"]["landmark"] = false.into();
    assert_eq!(line(&v)["landmarkSource"], "poi");
    v["address"]["landmark"] = Value::Null;
    assert_eq!(line(&v)["landmarkSource"], "island");
    assert!(line(&json!({}))["city"].is_null());
    assert_eq!(
        line(&json!({"address":{"country":"Antarctica","country_code":"aq"}}))["countryCode"],
        "AQ"
    );
    assert!(immich_line(&json!({"address":{"country":3}})).is_err());
}

#[test]
fn publish_flushes_a_generation_and_can_reconstruct_its_patch_base() {
    use geocoder_client::{stage::patch_base, verify::read_stamp};
    use sha2::{Digest, Sha256};
    let root = tempfile::tempdir().unwrap();
    let root = root.path();
    fs::create_dir(root.join("staging")).unwrap();
    let stage = root.join("staging/day");
    fs::create_dir(&stage).unwrap();
    fs::write(stage.join("a"), b"data").unwrap();
    let mut i = input();
    let hash = hex::encode(Sha256::digest(b"data"));
    let file = &mut i["builds"]["2026-12-03"]["manifest"]["files"]["oceania/admin/a"];
    file["size_raw"] = 4.into();
    file["sha256"] = hash.clone().into();
    let r: Request = serde_json::from_value(i).unwrap();
    let m = &r.builds[&r.latest.latest].manifest;
    let mut stamp = r.local.unwrap();
    let failed = |_: &std::path::Path| Err(std::io::Error::other("unreadable index"));
    assert!(publish(root, &stage, "next", &stamp, m, false, |_| Ok(())).is_err());
    stamp.build_date = r.latest.latest;
    assert!(publish(root, &stage, "next", &stamp, m, false, failed)
        .unwrap_err()
        .to_string()
        .contains("unreadable index"));
    assert!(!root.join("current").exists());
    fs::write(stage.join("stale"), "mixed").unwrap();
    assert!(publish(root, &stage, "next", &stamp, m, false, |_| Ok(())).is_err());
    fs::remove_file(stage.join("stale")).unwrap();
    fs::create_dir(stage.join("search")).unwrap();
    fs::write(stage.join("search/local.idx"), b"index").unwrap();
    publish(root, &stage, "next", &stamp, m, false, |_| Ok(())).unwrap();
    let installed = root.join("generations/next");
    let generation = read_stamp(&installed).unwrap();
    assert_eq!(generation.files["a"], hash);
    assert!(generation.files.contains_key("search/local.idx"));
    assert_eq!(fs::read_to_string(root.join("current")).unwrap(), "next\n");
    let base = root.join("base");
    patch_base(&installed, &base).unwrap();
    assert_eq!(fs::read(base.join("oceania/admin/a")).unwrap(), b"data");
    assert!(!base.join("search").exists());
    assert!(patch_base(&installed, &base).is_err());
}
