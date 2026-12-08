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
            "manifest":{"patch_scratch_sizes":{"oceania/admin/patch.gcpatch":22},"patch_raw_sizes":{"oceania/admin/patch.gcpatch":17},"build":{"date":date,"previous":prev,"version":3,"patch_version":4},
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
    assert_eq!(p["disk"]["intermediate"], 202);
    assert_eq!(p["disk"]["transport"], 3);
    assert_eq!(p["disk"]["total"], 332);
}
#[test]
fn patch_budget_uses_the_peak_measured_on_any_selected_hop() {
    let mut req = input();
    req["builds"]["2026-12-01"]["manifest"]["patch_scratch_sizes"]["oceania/admin/patch.gcpatch"] =
        51.into();
    req["builds"]["2026-12-03"]["manifest"]["patch_scratch_sizes"]["unused/patch.gcpatch"] =
        1000.into();
    assert_eq!(result(req)["disk"]["intermediate"], 180 + 51);
}

#[test]
fn a_daily_cities_patch_needs_less_free_space_than_a_fresh_install() {
    let mut req = input();
    // The two-day planet Cities verify: staging, largest transfer and peak scratch.
    // One representative object per side suffices for the planner's maximum.
    req["wanted"] = json!({"region":"planet","mode":"admin-minimal","quality":"simplified","poi_tier":"none","names":"en","water":"none"});
    req["local"]["selection"] = req["wanted"].clone();
    req["local"]["buildDate"] = json!("2026-12-01");
    req["local"]["preset"] = json!("cities");
    let build = &mut req["builds"]["2026-12-03"];
    let hash = "a".repeat(64);
    let key = "planet/admin-minimal/patch.gcpatch";
    let manifest = &mut build["manifest"];
    manifest["components"]["mode.admin-minimal"] = json!({"files": ["{region}/admin-minimal/part"]});
    manifest["components"]["quality.simplified"] = json!({});
    manifest["files"] = json!({"planet/admin-minimal/part": {
        "sha256": hash, "size_raw": 150_420_641, "size_zst": 42_874_758
    }});
    manifest["patch_raw_sizes"] = json!({key: 124_755});
    manifest["patch_scratch_sizes"] = json!({key: 1_048_576});
    build["patchSizes"] = json!({key: 68_430});
    build["checksums"] = json!(format!("{hash}  ./{key}"));
    req["searchBytes"] = json!(60_728_406);
    req["searchScratch"] = json!(0);
    req["availableBytes"] = json!(800_u64 << 20);
    let patch = result(req.clone());
    req["local"] = Value::Null;
    let fresh = result(req);
    assert_eq!(patch["kind"], "patch");
    assert_eq!(patch["disk"]["shortfall"], 0);
    assert_eq!(patch["disk"]["total"], 212_266_053);
    assert_eq!(fresh["disk"]["total"], 254_023_805);
    assert!(patch["disk"]["total"].as_u64().unwrap() < fresh["disk"]["total"].as_u64().unwrap());
}
#[test]
fn fresh_staging_covers_the_transfer_and_decode_scratch_of_the_same_object() {
    let mut request = input();
    request["local"] = Value::Null;
    let manifest = &mut request["builds"]["2026-12-03"]["manifest"];
    let file = "oceania/admin/place_nodes.bin";
    let unit = "oceania/admin/places.tt.zst";
    manifest["components"]["mode.admin"]["files"] = json!(["{region}/admin/a", "{region}/admin/place_nodes.bin"]);
    manifest["files"][file] = json!({"size_raw":19_656_389, "sha256":"a".repeat(64), "unit":unit});
    manifest["units"] = json!({unit: {"kind":"places", "transport_version":geocoder_client::constants::TRANSPORT_VERSION,
        "size":6700, "decode_scratch":39_321_600, "files":[file]}});
    manifest["files"]["oceania/admin/a"]["size_zst"] = json!(20_000_000);
    request["availableBytes"] = json!(50_000_000);
    let disk = result(request.clone())["disk"].clone();
    assert_eq!(disk["transport"], 39_328_300);
    assert_eq!(disk["total"], 19_656_389 + 100 + 12 + 39_328_300 + 15);
    assert_eq!(disk["shortfall"], disk["total"].as_u64().unwrap() - 50_000_000);
    let path = &mut request["builds"]["2026-12-03"]["manifest"]["units"][unit];
    path.as_object_mut().unwrap().remove("decode_scratch");
    let parsed: Request = serde_json::from_value(request.clone()).unwrap();
    assert!(plan(&parsed).err().unwrap().contains("missing decode scratch"));
    request["builds"]["2026-12-03"]["manifest"]["units"][unit]["decode_scratch"] = u64::MAX.into();
    let parsed: Request = serde_json::from_value(request).unwrap();
    assert!(plan(&parsed).err().unwrap().contains("size exceeds u64"));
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
fn a_mirror_rollback_keeps_the_newer_generation() {
    let mut request = input();
    request["local"]["buildDate"] = json!("2026-12-04");
    let outcome = result(request);
    assert_eq!(outcome["kind"], "ahead");
    assert_eq!(outcome["disk"]["total"], 0);
}
#[test]
fn a_newer_local_date_still_honours_selection_and_version_changes() {
    for (field, value, reason) in [
        ("/local/selection/names", json!("all"), "selection"),
        ("/local/buildVersion", json!(2), "version"),
        ("/local/patchVersion", json!(3), "version"),
    ] {
        let mut req = input();
        req["local"]["buildDate"] = json!("2026-12-04");
        *req.pointer_mut(field).unwrap() = value;
        let outcome = result(req);
        assert_eq!(outcome["kind"], "fresh", "{field}");
        assert_eq!(outcome["reason"], reason);
    }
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
        (
            "/builds/2026-12-01/manifest/patch_scratch_sizes",
            json!({}),
            "patch",
        ),
        (
            "/builds/2026-12-01/manifest/patch_scratch_sizes/oceania~1admin~1patch.gcpatch",
            json!(2),
            "patch",
        ),
        (
            "/builds/2026-12-01/manifest/patch_raw_sizes",
            json!({}),
            "patch",
        ),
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
    assert!(publish(
        root,
        &stage,
        "../bad",
        &stamp,
        build,
        false,
        &[],
        |_, _| Ok(())
    )
    .is_err());
    assert!(
        publish(root, &stage, "next", &stamp, build, false, &[], |_, _| Ok(
            ()
        ))
        .is_err()
    );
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
fn the_place_lines_state_is_the_next_coarser_part_where_it_would_fall_back_to_the_city() {
    use geocoder_client::location::immich_line;
    let line = |address: Value, display_name: &str| {
        let v = serde_json::to_value(immich_line(&json!({"address": address, "display_name": display_name})).unwrap()).unwrap();
        (v["city"].clone(), v["state"].clone(), v["country"].clone())
    };
    let three = |city: &str, state: Option<&str>, country: &str| (json!(city), json!(state), json!(country));
    // A district labelled city inside a city-labelled municipality: no state key, so the state was
    // the district again. A part the address doesn't name before the city's is passed over too.
    assert_eq!(
        line(json!({"suburb":"Donghuamen Subdistrict","city":"Dongcheng District","country":"China","country_code":"cn"}),
             "Donghuamen Subdistrict, 首都功能核心区, Dongcheng District, Beijing, China"),
        three("Dongcheng District", Some("Beijing"), "China")
    );
    assert_eq!(
        line(json!({"city":"Shinjuku","country":"Japan","country_code":"jp"}), "Shinjuku, Tokyo, Japan"),
        three("Shinjuku", Some("Tokyo"), "Japan")
    );
    assert_eq!(
        line(json!({"village":"Cijantung","suburb":"Pasar Rebo","city":"East Jakarta","country":"Indonesia","country_code":"id"}),
             "Cijantung, Pasar Rebo, East Jakarta, Special Capital Region of Jakarta, Indonesia"),
        three("East Jakarta", Some("Special Capital Region of Jakarta"), "Indonesia")
    );
    // The finer parts, the landmark and the road before the city, and the postcode after it are
    // passed over.
    assert_eq!(
        line(
            json!({"landmark":"Tokyo Metropolitan Government Main Building 1","road":"Tocho-dori","house_number":"8",
                   "neighbourhood":"Nishi-Shinjuku 2","quarter":"Nishi-Shinjuku","city":"Shinjuku","postcode":"163-8001",
                   "country":"Japan","country_code":"jp"}),
            "Tokyo Metropolitan Government Main Building 1, 8 Tocho-dori, Nishi-Shinjuku 2, Nishi-Shinjuku, Shinjuku, Tokyo, 163-8001, Japan"
        ),
        three("Shinjuku", Some("Tokyo"), "Japan")
    );
    // A city-state with nothing between its city and its country gets no state, nor does one with
    // only its postcode there.
    assert_eq!(
        line(json!({"city":"Singapore","country":"Singapore","country_code":"sg"}), "Singapore"),
        three("Singapore", None, "Singapore")
    );
    assert_eq!(
        line(json!({"neighbourhood":"One Tree Hill","suburb":"River Valley","borough":"Central Region","city":"Singapore",
                    "country":"Singapore","country_code":"sg"}),
             "One Tree Hill, River Valley, Central Region, Singapore"),
        three("Singapore", None, "Singapore")
    );
    assert_eq!(
        line(json!({"city":"Singapore","postcode":"238801","country":"Singapore","country_code":"sg"}), "Singapore, 238801, Singapore"),
        three("Singapore", None, "Singapore")
    );
    assert_eq!(line(json!({"city":"Kyiv","country":"Ukraine","country_code":"ua"}), "Kyiv, Ukraine"), three("Kyiv", None, "Ukraine"));
    // A state key that merely has the city's name stays, whatever display_name holds past it.
    assert_eq!(
        line(json!({"suburb":"Manhattan","city":"New York","county":"New York County","state":"New York","postcode":"10024",
                    "country":"United States","country_code":"us"}),
             "Manhattan, New York County, New York, 10024, United States"),
        three("New York", Some("New York"), "United States")
    );
    assert_eq!(
        line(json!({"city":"Rio de Janeiro","state":"Rio de Janeiro","region":"Southeast Region","country":"Brazil","country_code":"br"}),
             "Rio de Janeiro, Southeast Region, Brazil"),
        three("Rio de Janeiro", Some("Rio de Janeiro"), "Brazil")
    );
    assert_eq!(
        line(json!({"suburb":"Ramenki District","city":"Moscow","state":"Moscow","region":"Central Federal District",
                    "country":"Russia","country_code":"ru"}),
             "Ramenki District, Moscow, Central Federal District, Russia"),
        three("Moscow", Some("Moscow"), "Russia")
    );
    assert_eq!(
        line(json!({"city":"Berlin","state":"Berlin","country":"Germany","country_code":"de"}), "Berlin, Germany"),
        three("Berlin", Some("Berlin"), "Germany")
    );
    assert_eq!(
        line(json!({"town":"Phalombe","state":"Phalombe","region":"Southern Region, Malawi","country":"Malawi","country_code":"mw"}),
             "Phalombe, Southern Region, Malawi, Malawi"),
        three("Phalombe", Some("Phalombe"), "Malawi")
    );
    // A landmark of the city's name, merged with it in display_name or before a finer place, and a
    // finer place of its name.
    assert_eq!(
        line(json!({"landmark":"Bern","city":"Bern","state_district":"Bern-Mittelland","country":"Switzerland","country_code":"ch"}),
             "Bern, Bern-Mittelland, Switzerland"),
        three("Bern", Some("Bern-Mittelland"), "Switzerland")
    );
    assert_eq!(
        line(json!({"landmark":"Bern","suburb":"Länggasse","city":"Bern","state_district":"Bern-Mittelland","country":"Switzerland",
                    "country_code":"ch"}),
             "Bern, Länggasse, Bern, Bern-Mittelland, Switzerland"),
        three("Bern", Some("Bern-Mittelland"), "Switzerland")
    );
    // ...and an unrepresented finer row between the landmark and the city.
    assert_eq!(
        line(json!({"landmark":"Bern","suburb":"Länggasse","city":"Bern","state_district":"Bern-Mittelland","country":"Switzerland",
                    "country_code":"ch"}),
             "Bern, Länggasse, Extra district, Bern, Bern-Mittelland, Switzerland"),
        three("Bern", Some("Bern-Mittelland"), "Switzerland")
    );
    assert_eq!(
        line(json!({"suburb":"Paris","city_district":"Paris 4e Arrondissement","city":"Paris","country":"France","country_code":"fr"}),
             "Paris, Paris 4e Arrondissement, Paris, Ile-de-France, France"),
        three("Paris", Some("Ile-de-France"), "France")
    );
    // A road of the city's name.
    assert_eq!(
        line(json!({"road":"Tokyo","city":"Tokyo","country":"Japan","country_code":"jp"}), "Tokyo, Kanto, Japan"),
        three("Tokyo", Some("Kanto"), "Japan")
    );
    // A state of its own, and a municipality that isn't the city, stay as they are.
    assert_eq!(
        line(json!({"village":"Kona","county":"Hawaii County","state":"Hawaii","country":"United States","country_code":"us"}),
             "Kona, Hawaii County, Hawaii, United States"),
        three("Kona", Some("Hawaii"), "United States")
    );
    assert_eq!(
        line(json!({"town":"Monaco","municipality":"Monte Carlo","country":"Monaco","country_code":"mc"}), "Monte Carlo, Monaco"),
        three("Monaco", Some("Monte Carlo"), "Monaco")
    );
    // A municipality is a state key: alone it is the city and the state, and beside a city of its
    // name the state, as before.
    assert_eq!(
        line(json!({"municipality":"Gmina Kórnik","country":"Poland","country_code":"pl"}),
             "Gmina Kórnik, powiat poznański, Poland"),
        three("Gmina Kórnik", Some("Gmina Kórnik"), "Poland")
    );
    assert_eq!(
        line(json!({"city":"Ljubljana","municipality":"Ljubljana","country":"Slovenia","country_code":"si"}),
             "Ljubljana, Upravna Enota Ljubljana, Slovenia"),
        three("Ljubljana", Some("Ljubljana"), "Slovenia")
    );
    // A state that would be none (a village, no city key to fall back to) stays so.
    assert_eq!(
        line(json!({"village":"Breg","country":"Slovenia","country_code":"si"}), "Breg, Majšperk, Slovenia"),
        three("Breg", None, "Slovenia")
    );
    // The city key leads the town: the line's city, which the state falls back to, so the next part.
    assert_eq!(
        line(json!({"town":"Hartford","city":"Bigtown","country":"United Kingdom","country_code":"gb"}),
             "Hartford, Bigtown, Cheshire, United Kingdom"),
        three("Bigtown", Some("Cheshire"), "United Kingdom")
    );
    // A name of the address holding ", " is one part.
    assert_eq!(
        line(json!({"city":"Blantyre","state_district":"Southern Region, Malawi","country":"Malawi","country_code":"mw"}),
             "Blantyre, Southern Region, Malawi, Malawi"),
        three("Blantyre", Some("Southern Region, Malawi"), "Malawi")
    );
    // Without display_name a state that would fall back to the city is none.
    assert!(serde_json::to_value(immich_line(&json!({"address":{"city":"Zürich","country":"Switzerland"}})).unwrap()).unwrap()["state"]
        .is_null());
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
    let failed = |_: &std::path::Path, _: &geocoder_client::verify::VerifiedFiles| {
        Err(std::io::Error::other("unreadable index"))
    };
    assert!(publish(root, &stage, "next", &stamp, m, false, &[], |_, _| Ok(())).is_err());
    stamp.build_date = r.latest.latest;
    assert!(publish(root, &stage, "next", &stamp, m, false, &[], failed)
        .unwrap_err()
        .to_string()
        .contains("unreadable index"));
    assert!(!root.join("current").exists());
    fs::write(stage.join("stale"), "mixed").unwrap();
    assert!(publish(root, &stage, "next", &stamp, m, false, &[], |_, _| Ok(())).is_err());
    fs::remove_file(stage.join("stale")).unwrap();
    fs::create_dir(stage.join("search")).unwrap();
    fs::write(stage.join("search/local.idx"), b"index").unwrap();
    publish(root, &stage, "next", &stamp, m, false, &[], |_, _| Ok(())).unwrap();
    let installed = root.join("generations/next");
    let generation = read_stamp(&installed).unwrap();
    assert_eq!(generation.files["a"].sha256, hash);
    assert!(generation.files.contains_key("search/local.idx"));
    assert_eq!(fs::read_to_string(root.join("current")).unwrap(), "next\n");
    let base = root.join("base");
    patch_base(&installed, &base).unwrap();
    assert_eq!(fs::read(base.join("oceania/admin/a")).unwrap(), b"data");
    assert!(!base.join("search").exists());
    assert!(patch_base(&installed, &base).is_err());
}

#[test]
fn disk_budget_reports_the_shortfall_before_an_install_or_a_cross_volume_patch() {
    let mut i = input();
    i["availableBytes"] = 200.into();
    i["baseCopyBytes"] = 125.into();
    let p = result(i.clone());
    // 125 bytes of seed coexist with the 180-byte first intermediate.
    assert_eq!(p["disk"]["total"], 357);
    assert_eq!(p["disk"]["shortfall"], 157);
    i["local"] = Value::Null;
    assert_eq!(result(i.clone())["disk"]["shortfall"], 0);
    i["availableBytes"] = 1.into();
    assert_eq!(result(i)["disk"]["shortfall"], 136);
}

#[test]
fn missing_and_changed_directories_and_conflicting_checksums_require_a_fresh_target() {
    for (path, value, reason) in [
        (
            "/builds/2026-12-01/manifest/build/date",
            json!("2026-12-02"),
            "chain",
        ),
        (
            "/builds/2026-12-01/manifest/build/previous",
            Value::Null,
            "chain",
        ),
        (
            "/builds/2026-12-01/manifest/components/mode.admin/files",
            json!(["oceania/other/missing"]),
            "chain",
        ),
        (
            "/builds/2026-12-01/manifest/components/mode.admin/files",
            json!([]),
            "chain",
        ),
        (
            "/builds/2026-12-01/checksums",
            json!("a  ./p\nb  ./p"),
            "checksum",
        ),
    ] {
        let mut i = input();
        *i.pointer_mut(path).unwrap() = value;
        assert_eq!(result(i)["reason"], reason);
    }
    let mut i = input();
    i["latest"]["build_version"] = 9.into();
    assert!(plan(&serde_json::from_value(i).unwrap()).is_err());
}

#[test]
fn the_resolver_places_only_a_matching_shipped_core_and_present_optional_files() {
    use geocoder_client::resolve::Manifest;
    let i = input();
    let mut m = i["builds"]["2026-12-03"]["manifest"].clone();
    let sel = serde_json::from_value(i["wanted"].clone()).unwrap();
    m["search_index"] = json!({"dir":"{region}/search/{mode}","files":["core.ent","search_meta.json"],
        "optional_files":["optional"],"shipped":[{"names":"en","region":"oceania"}]});
    for n in ["core.ent", "search_meta.json"] {
        m["files"][format!("oceania/search/admin/{n}")] = m["files"]["oceania/admin/a"].clone();
    }
    let resolve = |v: &Value, shipped| {
        serde_json::from_value::<Manifest>(v.clone())
            .unwrap()
            .resolve(&sel, shipped)
    };
    assert_eq!(resolve(&m, true).unwrap().files.len(), 3);
    assert_eq!(resolve(&m, false).unwrap().files.len(), 1);
    let mut no_index = m.clone();
    no_index["files"]
        .as_object_mut()
        .unwrap()
        .remove("oceania/search/admin/core.ent");
    assert!(resolve(&no_index, true).is_err());
    no_index["files"]
        .as_object_mut()
        .unwrap()
        .remove("oceania/search/admin/search_meta.json");
    assert_eq!(resolve(&no_index, true).unwrap().files.len(), 1);
    m["search_index"]["shipped"][0]["names"] = "all".into();
    assert_eq!(resolve(&m, true).unwrap().files.len(), 1);
    m["components"]["mode.admin"]["files"] = json!(["oceania/admin/a", "oceania/other/a"]);
    m["files"]["oceania/other/a"] = m["files"]["oceania/admin/a"].clone();
    assert!(resolve(&m, false).is_err());
    m["components"]["mode.admin"]["files"] = json!(["../else/a"]);
    assert!(resolve(&m, false).is_err());
    m["constraints"] = json!([{"id":"needs","message":"bad combination","when":{"mode":"admin"},"requires":{"names":"all"}}]);
    assert!(resolve(&m, false).unwrap_err().contains("bad combination"));
}

#[test]
fn verification_detects_a_changed_locally_built_index_after_install() {
    use geocoder_client::verify::verify;
    let root = tempfile::tempdir().unwrap();
    let dir = root.path();
    fs::create_dir(dir.join("search")).unwrap();
    fs::write(dir.join("search/places.idx"), b"new").unwrap();
    let hashes = verify(dir, &Default::default()).unwrap();
    let mut stamp = input()["local"].clone();
    stamp["files"] = json!({"search/places.idx": {"size":3,"sha256":hashes["search/places.idx"]}});
    stamp["sources"] = json!({});
    fs::write(
        dir.join(".generation.json"),
        serde_json::to_vec(&stamp).unwrap(),
    )
    .unwrap();
    assert_eq!(verify(dir, &Default::default()).unwrap(), hashes);
    fs::write(dir.join("search/places.idx"), b"bad").unwrap();
    assert!(verify(dir, &Default::default())
        .unwrap_err()
        .to_string()
        .contains("stamp"));
    #[cfg(unix)]
    {
        fs::remove_file(dir.join(".generation.json")).unwrap();
        std::os::unix::fs::symlink("search/places.idx", dir.join(".generation.json")).unwrap();
        assert!(verify(dir, &Default::default())
            .unwrap_err()
            .to_string()
            .contains("regular file"));
    }
}

#[test]
fn interrupted_pointer_publication_resumes_only_the_matching_installed_generation() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let stage = root.join("staging/next");
    fs::create_dir_all(&stage).unwrap();
    fs::write(stage.join("a"), "x").unwrap();
    let mut i = input();
    let digest = hex::encode(sha2::Sha256::digest(b"x"));
    use sha2::Digest;
    i["builds"]["2026-12-03"]["manifest"]["files"]["oceania/admin/a"] =
        json!({"size_raw":1,"size_zst":1,"sha256":digest});
    let r: Request = serde_json::from_value(i).unwrap();
    let mut stamp = r.local.unwrap();
    stamp.build_date = r.latest.latest;
    let m = &r.builds[&stamp.build_date].manifest;
    // Force the final rename to fail after the whole generation has moved.
    fs::create_dir(root.join("current")).unwrap();
    let activate = |stamp| publish(root, &stage, "next", stamp, m, false, &[], |_, _| Ok(()));
    assert!(activate(&stamp).is_err());
    assert!(!stage.exists());
    fs::remove_dir(root.join("current")).unwrap();
    let mut other = stamp.clone();
    other.preset = "other".into();
    assert!(activate(&other).is_err());

    #[cfg(unix)]
    {
        std::os::unix::fs::symlink(root.join("generations/next"), &stage).unwrap();
        assert!(activate(&stamp).is_err());
        fs::remove_file(&stage).unwrap();
    }
    assert!(publish(
        root,
        &root.join("staging/../other"),
        "next",
        &stamp,
        m,
        false,
        &[],
        |_, _| Ok(())
    )
    .is_err());
    fs::create_dir(&stage).unwrap();
    fs::write(stage.join("a"), "x").unwrap();
    activate(&stamp).unwrap();
    assert!(!stage.exists());
    activate(&stamp).unwrap();
    assert_eq!(fs::read_to_string(root.join("current")).unwrap(), "next\n");
    fs::create_dir(&stage).unwrap();
    fs::write(stage.join("a"), "x").unwrap();
    assert!(activate(&other).is_err());
    assert!(stage.exists());
    assert_eq!(
        geocoder_client::verify::read_stamp(&root.join("generations/next"))
            .unwrap()
            .stamp
            .preset,
        stamp.preset
    );
    let staging = root.join("staging");
    let sibling = staging.join("another-job");
    fs::create_dir(&sibling).unwrap();
    assert!(publish(root, &staging, "next", &stamp, m, false, &[], |_, _| Ok(())).is_err());
    assert!(sibling.exists());
    fs::write(root.join("current"), "../invalid\n").unwrap();
    assert!(activate(&other).is_err());
    assert!(stage.exists());
    fs::write(root.join("current"), "previous\n").unwrap();
    activate(&other).unwrap();
    assert!(!stage.exists());
    assert_eq!(
        geocoder_client::verify::read_stamp(&root.join("generations/next"))
            .unwrap()
            .stamp
            .preset,
        other.preset
    );
}

#[cfg(unix)]
#[test]
#[ignore = "requires a second filesystem for the image seed"]
fn a_seed_on_another_filesystem_can_supply_assembly_and_the_first_patch() {
    use geocoder_client::{resolve::Manifest, stage::patch_base};
    use std::os::unix::fs::MetadataExt;
    let disk = tempfile::tempdir().unwrap();
    let seed = tempfile::tempdir_in(std::env::var_os("SEED_FILESYSTEM").unwrap()).unwrap();
    assert_ne!(
        disk.path().metadata().unwrap().dev(),
        seed.path().metadata().unwrap().dev()
    );
    let i = input();
    let manifest: Manifest =
        serde_json::from_value(i["builds"]["2026-12-03"]["manifest"].clone()).unwrap();
    let spec = manifest
        .resolve(&serde_json::from_value(i["wanted"].clone()).unwrap(), false)
        .unwrap();
    let source = seed.path().join("oceania/admin");
    fs::create_dir_all(&source).unwrap();
    fs::write(source.join("a"), b"seed").unwrap();
    let stage = disk.path().join("stage");
    assemble(seed.path(), &stage, &spec).unwrap();
    let mut stamp = i["local"].clone();
    stamp["files"] = json!({});
    stamp["sources"] = json!({"oceania/admin/a":"a"});
    fs::write(
        stage.join(".generation.json"),
        serde_json::to_vec(&stamp).unwrap(),
    )
    .unwrap();
    let base = seed.path().join("base");
    patch_base(&stage, &base).unwrap();
    fs::write(stage.join("a"), b"next").unwrap();
    assert_eq!(fs::read(source.join("a")).unwrap(), b"seed");
    assert_eq!(fs::read(base.join("oceania/admin/a")).unwrap(), b"seed");
}
