use place_search::dataset::{Origin, PlaceSearch, Stamps};
use place_search::profile::{Profile, SearchRequest};
use place_search::query::{debug_line, results_json};
use query_server::{
    arc_fixture, cell_id_at_level, cell_pairs, place_files, strings, AdminPolygon, Index, PlaceNode, PointE7,
    DEFAULT_ADMIN_CELL_LEVEL, DEFAULT_SEARCH_DISTANCE, DEFAULT_STREET_CELL_LEVEL, NO_DATA, STR_TIER_COUNT,
};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

/// A fresh directory under the temp dir, removed on drop.
struct TempDir(PathBuf);

impl TempDir {
    fn new(tag: &str) -> Self {
        static DIRS: AtomicUsize = AtomicUsize::new(0);
        let dir = std::env::temp_dir().join(format!("ps-cli-{tag}-{}-{}", std::process::id(), DIRS.fetch_add(1, Ordering::Relaxed)));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        TempDir(dir)
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// Writes into `dir` a dataset of the country Testland (lat 10-11, lng 20-21) and its towns
/// Testville and Testerby.
fn write_dataset(dir: &Path) {
    // A string's id is its rank in the pool.
    let (mut pool, mut count) = (Vec::new(), 0u32);
    let mut string = |s: &str| {
        pool.extend_from_slice(s.as_bytes());
        pool.push(0);
        count += 1;
        count - 1
    };
    let (country, towns) = (string("Testland"), [(string("Testville"), 10.5, 20.5), (string("Testerby"), 10.25, 20.75)]);
    let ring: Vec<PointE7> =
        [(10.0, 20.0), (10.0, 21.0), (11.0, 21.0), (11.0, 20.0), (10.0, 20.0)].into_iter().map(|(lat, lng)| arc_fixture::e7(lat, lng)).collect();
    let mut arcs = arc_fixture::ArcFixture::new();
    arcs.ring_polygon(AdminPolygon { country_code: u16::from_le_bytes(*b"tl"), ..arc_fixture::record(country, 2, 1.0) }, 0, &[ring]);
    let mut cells: Vec<(u64, Vec<u32>)> = towns.iter().map(|&(_, lat, lng)| (cell_id_at_level(lat, lng, DEFAULT_ADMIN_CELL_LEVEL), vec![0])).collect();
    cells.sort();
    cells.dedup();
    let (admin_cells, admin_entries) = cell_pairs::write(&cells, cell_pairs::ADMIN);
    let nodes: Vec<PlaceNode> = towns.iter()
        .map(|&(name_id, lat, lng)| PlaceNode { lat: lat as f32, lng: lng as f32, name_id, place_type: 1, _pad1: 0, rank_address: 16, parent_poly_id: NO_DATA })
        .collect();
    let (places, _) = place_files::encode(&nodes, DEFAULT_ADMIN_CELL_LEVEL);
    let tiers: Vec<String> =
        (0..STR_TIER_COUNT).map(|t| format!("{{\"start\": {}, \"end\": {}}}", if t == 0 { 0 } else { count }, count)).collect();
    let mut files: Vec<(&str, Vec<u8>)> = arcs.files().into();
    files.extend([
        ("admin_cells.bin", admin_cells),
        ("admin_entries.bin", admin_entries),
        (place_files::CELLS_FILE, places.cells),
        (place_files::NODES_FILE, places.nodes),
        (place_files::HIDDEN_FILE, places.hidden),
        ("strings_layout.json", format!("{{\"tiers\": [{}]}}", tiers.join(", ")).into_bytes()),
        ("strings_core.bin", strings::encode(&pool)),
    ]);
    std::fs::create_dir_all(dir).unwrap();
    for (name, bytes) in files {
        std::fs::write(dir.join(name), bytes).unwrap();
    }
}

/// place-search with `args`, `stdin` its input: its stdout, once it exits 0.
fn place_search(args: &[&str], stdin: &str) -> String {
    let mut child = Command::new(env!("CARGO_BIN_EXE_place-search"))
        .args(args).stdin(Stdio::piped()).stdout(Stdio::piped()).stderr(Stdio::piped())
        .spawn().expect("run place-search");
    child.stdin.take().unwrap().write_all(stdin.as_bytes()).unwrap();
    let out = child.wait_with_output().unwrap();
    assert!(out.status.success(), "{args:?}: {}", String::from_utf8_lossy(&out.stderr));
    String::from_utf8(out.stdout).unwrap()
}

// `place-search query` prints for each query the line query::debug_line makes of the search of a
// place search opened over the same index (the node binding's and the test portal's), byte for
// byte but the time it took; its results are the binding's answer (query::results_json), each
// with how it was found besides. The index is the one `place-search build` built, which the open
// finds built from these files.
#[test]
fn the_cli_answers_as_the_binding_and_the_portal_do() {
    let dir = TempDir::new("answers");
    let (set, index) = (dir.0.join("set"), dir.0.join("index"));
    write_dataset(&set);
    let (set_arg, index_arg) = (set.to_str().unwrap(), index.to_str().unwrap());
    place_search(&["build", set_arg, index_arg], "");
    let geo = Index::load(set_arg, DEFAULT_STREET_CELL_LEVEL, DEFAULT_ADMIN_CELL_LEVEL, DEFAULT_SEARCH_DISTANCE).unwrap();
    let (search, origin) = PlaceSearch::open(Arc::new(geo), &Stamps::of(&set).unwrap(), &set, &index, &Default::default()).unwrap();
    assert_eq!(origin, Origin::Current);
    let queries = ["testville", "Testerby", "testvile", "testland", "test", "testville, testland", "nowhere"];

    for limit in [1, 20] {
        let printed = place_search(&["query", set_arg, index_arg, "--limit", &limit.to_string()], &(queries.join("\n") + "\n"));

        let lines: Vec<&str> = printed.lines().collect();
        assert_eq!(lines.len(), queries.len());
        // A line but its time, its last key.
        let timeless = |line: &str| line[..line.rfind(",\"us\":").unwrap()].to_string();
        let mut found = 0;
        for (q, line) in queries.into_iter().zip(lines) {
            let (results, stats) = search.search(&SearchRequest { limit, ..SearchRequest::new(q, Profile::Immich) }).unwrap();

            assert_eq!(timeless(line), timeless(&debug_line(q, 0.0, &results, &stats).to_string()), "{q}");
            let mut answer = serde_json::from_str::<serde_json::Value>(line).unwrap()["results"].clone();
            for r in answer.as_array_mut().unwrap() {
                for key in ["kind", "score", "text", "context", "class", "entity"] {
                    r.as_object_mut().unwrap().remove(key).unwrap();
                }
            }
            // Both read back as JSON: of the same digits, the same numbers.
            assert_eq!(answer, serde_json::from_str::<serde_json::Value>(&results_json(&results)).unwrap(), "{q}");
            found += results.len();
        }
        assert!(found > 0);
    }
}

#[test]
fn a_flag_given_last_without_its_value_is_a_usage_error() {
    for args in [["build", "set", "index", "--sub"], ["query", "set", "index", "--limit"]] {
        let out = Command::new(env!("CARGO_BIN_EXE_place-search")).args(args).output().expect("run place-search");
        assert_eq!(out.status.code(), Some(2), "{args:?}");
        assert_eq!(String::from_utf8_lossy(&out.stderr), format!("{} needs a value\n", args[3]), "{args:?}");
    }
}

#[test]
fn profiled_build_and_query_read_the_same_core_dictionary() {
    let tmp = TempDir::new("cli-core");
    let set = tmp.0.join("set");
    let index = tmp.0.join("index");
    write_dataset(&set);
    let cli = env!("CARGO_BIN_EXE_place-search");
    let run = Command::new(cli).arg("build").arg(&set).arg(&index).args(["--profile", "immich"]).output().unwrap();
    assert!(run.status.success(), "{}", String::from_utf8_lossy(&run.stderr));
    assert!(index.join("core.ent").exists());
    let mut query = Command::new(cli)
        .arg("query")
        .arg(&set)
        .arg(&index)
        .args(["--profile", "immich", "--mode", "nominatim"])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    writeln!(query.stdin.take().unwrap(), "Testville").unwrap();
    let result = query.wait_with_output().unwrap();
    assert!(result.status.success());
    let line: serde_json::Value = serde_json::from_slice(&result.stdout).unwrap();
    assert_eq!(line["results"][0]["name"], "Testville");
    assert!(line["tokens"].as_array().unwrap().iter().any(|t| t["word_token"] == "testville" && t["count"] == 1));
    let mut outside = Command::new(cli)
        .arg("query")
        .arg(&set)
        .arg(&index)
        .args(["--profile", "immich", "--bbox", "0,0,1,1", "--lat", "0", "--lon", "0", "--zoom", "8"])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    writeln!(outside.stdin.take().unwrap(), "Testville").unwrap();
    let output = outside.wait_with_output().unwrap();
    assert!(output.status.success());
    let line: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(line["results"], serde_json::json!([]));
}

#[test]
fn profiled_queries_require_the_matching_dataset_and_profile() {
    let tmp = TempDir::new("cli-core-identity");
    let set = tmp.0.join("set");
    let index = tmp.0.join("index");
    write_dataset(&set);
    let cli = env!("CARGO_BIN_EXE_place-search");
    let invoke = |cmd: &str, profile: &str| {
        Command::new(cli).arg(cmd).arg(&set).arg(&index).args(["--profile", profile]).output().unwrap()
    };
    assert!(invoke("build", "immich").status.success());
    assert!(!invoke("query", "full").status.success());
    std::fs::remove_file(set.join("place_nodes.bin")).unwrap();
    assert!(!invoke("query", "immich").status.success());
}

#[test]
fn search_opens_the_tag_tier_and_rejects_a_column_of_another_size() {
    use place_search::dataset::SearchFiles;
    use place_search::model::Kind;
    let tmp = TempDir::new("tags");
    let dir = &tmp.0;
    write_dataset(dir);
    // The tag tier's ids follow the core's three strings; it holds one bundle.
    let base = 3u32;
    let pool = b"name\x1fTestland\x1ename:de\x1fTestlandia\0";
    let end = base + 1;
    let layout = dir.join("strings_layout.json");
    let mut json: serde_json::Value = serde_json::from_reader(std::fs::File::open(&layout).unwrap()).unwrap();
    let tiers = json["tiers"].as_array_mut().unwrap();
    tiers.push(serde_json::json!({"file":"strings_tags_core.bin", "start":base, "end":end}));
    tiers.push(serde_json::json!({"file":"strings_tags_poi.bin", "start":end, "end":end}));
    std::fs::write(&layout, json.to_string()).unwrap();
    std::fs::write(dir.join("strings_tags_core.bin"), strings::encode(pool)).unwrap();
    std::fs::write(dir.join("admin_tags.bin"), query_server::side_blocks::encode_tags(&[0])).unwrap();
    std::fs::write(dir.join("admin_imp.bin"), query_server::side_blocks::encode(&[7])).unwrap();
    let geo = || Index::load(dir.to_str().unwrap(), DEFAULT_STREET_CELL_LEVEL, DEFAULT_ADMIN_CELL_LEVEL, DEFAULT_SEARCH_DISTANCE).unwrap();
    let index = geo();
    let search = SearchFiles::open(dir, &index).unwrap();
    assert_eq!(search.bundle(Kind::Area, 0).unwrap().name_for(&["de"]), "Testlandia");
    assert_eq!(search.importance_value(Kind::Area, 0), Some(7));
    assert!(search.bundle(Kind::Place, 0).is_none());
    std::fs::write(dir.join("admin_imp.bin"), query_server::side_blocks::encode(&[])).unwrap();
    assert!(SearchFiles::open(dir, &geo()).err().unwrap().contains("admin_imp.bin has 0 rows"));
}

#[test]
fn diff_checks_both_formats_before_opening_postings() {
    use place_search::constants::{META_FILE, META_FORMAT_KEY, PLACES_INDEX_FORMAT};

    let tmp = TempDir::new("cli-diff-formats");
    let (set, current, old) = (tmp.0.join("set"), tmp.0.join("current"), tmp.0.join("old"));
    write_dataset(&set);
    let cli = env!("CARGO_BIN_EXE_place-search");
    let build = Command::new(cli).arg("build").arg(&set).arg(&current).output().unwrap();
    assert!(build.status.success(), "{}", String::from_utf8_lossy(&build.stderr));

    let diff = |a: &Path, b: &Path| Command::new(cli).arg("diff").arg(a).arg(b).arg("places").output().unwrap();
    let same = diff(&current, &current);
    assert!(same.status.success(), "{}", String::from_utf8_lossy(&same.stderr));
    let stats: serde_json::Value = serde_json::from_slice(&same.stdout).unwrap();
    assert!(stats["keys_same"].as_u64().unwrap() > 0);
    assert_eq!(stats["keys_changed_postings"], 0);

    std::fs::create_dir(&old).unwrap();
    std::fs::copy(current.join("places.imp"), old.join("places.imp")).unwrap();
    std::fs::write(old.join(META_FILE), serde_json::json!({META_FORMAT_KEY: 2}).to_string()).unwrap();
    std::fs::remove_file(current.join("places.fst")).unwrap();
    for (a, b) in [(&current, &old), (&old, &current)] {
        let result = diff(a, b);
        assert_eq!(result.status.code(), Some(1));
        let err = String::from_utf8_lossy(&result.stderr);
        assert!(err.contains(&old.display().to_string()), "{err}");
        assert!(err.contains(&format!("format 2, not {PLACES_INDEX_FORMAT}")), "{err}");
    }
}

#[test]
fn default_scratch_cleanup_preserves_importance_inputs_in_output_tmp() {
    use place_search::reader::SubIndex;

    let tmp = TempDir::new("scratch-and-importance");
    let (set, plain, out) = (tmp.0.join("set"), tmp.0.join("plain"), tmp.0.join("index"));
    write_dataset(&set);
    let (set_arg, out_arg) = (set.to_str().unwrap(), out.to_str().unwrap());
    place_search(&["build", set_arg, plain.to_str().unwrap()], "");

    let imports = out.join("tmp");
    std::fs::create_dir_all(&imports).unwrap();
    let keep = imports.join("keep");
    std::fs::write(&keep, b"caller data").unwrap();
    let importance = imports.join("imp_places.u8");
    std::fs::write(&importance, [255, 255]).unwrap();
    let stale = out.join(".scratch").join("interrupted").join("places-0-0.run");
    std::fs::create_dir_all(stale.parent().unwrap()).unwrap();
    std::fs::write(&stale, b"abandoned sort run").unwrap();

    place_search(&["build", set_arg, out_arg, "--imp", imports.to_str().unwrap()], "");

    assert_eq!(std::fs::read(keep).unwrap(), b"caller data");
    assert_eq!(std::fs::read(importance).unwrap(), [255, 255]);
    assert!(!out.join(".scratch").exists());
    let meta: serde_json::Value = serde_json::from_slice(&std::fs::read(out.join("search_meta.json")).unwrap()).unwrap();
    assert_eq!(meta["imp"], true);
    let score = |dir: &Path| {
        let sub = SubIndex::open_verified(dir, "places", u32::MAX).unwrap();
        sub.first_imp(sub.map.get("testville").unwrap())
    };
    assert!(score(&out) > score(&plain));
}

#[test]
fn explicit_scratch_at_the_reserved_path_is_caller_owned() {
    let tmp = TempDir::new("explicit-scratch");
    let (set, out) = (tmp.0.join("set"), tmp.0.join("index"));
    write_dataset(&set);
    let scratch = out.join(".scratch");
    std::fs::create_dir_all(&scratch).unwrap();
    let keep = scratch.join("places.imp");
    std::fs::write(&keep, b"caller data").unwrap();
    let (set_arg, out_arg, scratch_arg) = (set.to_str().unwrap(), out.to_str().unwrap(), scratch.to_str().unwrap());

    place_search(&["build", set_arg, out_arg, "--tmp", scratch_arg], "");
    let diff: serde_json::Value = serde_json::from_str(&place_search(&["diff", out_arg, out_arg, "places"], "")).unwrap();
    assert!(diff["keys_same"].as_u64().unwrap() > 0);
    assert_eq!(diff["keys_changed_postings"], 0);
    assert_eq!(std::fs::read(&keep).unwrap(), b"caller data");

    place_search(&["build", set_arg, out_arg, "--tmp", scratch_arg, "--profile", "immich"], "");
    assert_eq!(std::fs::read(keep).unwrap(), b"caller data");
}

#[cfg(target_os = "linux")]
#[test]
fn measures_a_fresh_portable_device_index_and_allows_no_reuse() {
    let root = TempDir::new("device-budget");
    let dataset = root.0.join("set");
    let index = root.0.join("index");
    write_dataset(&dataset);
    let args = ["measure-device", dataset.to_str().unwrap(), index.to_str().unwrap()];
    let budget: serde_json::Value = serde_json::from_str(&place_search(&args, "")).unwrap();
    let bytes: u64 = index.read_dir().unwrap().map(|entry| entry.unwrap().metadata().unwrap().len()).sum();
    assert_eq!(budget["search_bytes"], bytes);
    assert!(budget["search_scratch"].as_u64().unwrap() > 0);
    let meta: serde_json::Value = serde_json::from_slice(&std::fs::read(index.join("search_meta.json")).unwrap()).unwrap();
    assert!(meta.get("places").is_none());
    let retry = Command::new(env!("CARGO_BIN_EXE_place-search")).args(args).output().unwrap();
    assert!(!retry.status.success());
}
