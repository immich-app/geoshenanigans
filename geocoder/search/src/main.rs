//! place-search measure-device <set dir> <new index dir> [--memory-cap BYTES]
//!   the installed bytes and peak scratch of the device build, as on a device whose cgroup has
//!   that memory cap (default: this process's); each sort's merge plan on stderr
//! place-search build <set dir> <index dir> [--sub places|poi|all] [--threads N] [--mem-mb M]
//!                    [--tmp DIR] [--extras extra_names.bin] [--imp DIR] [--area-proxy]
//!                    [--poi-max-tier 1|2|3]
//!   search_meta.json records the set's files (dataset.rs): the index belongs to that set alone,
//!   so --sub builds only over an index of the same files, and files replaced since the set was
//!   loaded fail the build
//! place-search build <set dir> <index dir> --profile immich|full [--sub core|addr|all] [--threads N] [--mem-mb M]
//! place-search query <set dir> <index dir> --profile immich|full [--mode nominatim|photon]
//!                    [--limit N] [--lang LANGS] [--countrycodes CODES] [--layer LAYERS]
//!                    [--bbox WEST,SOUTH,EAST,NORTH] [--lat DEG --lon DEG [--zoom N] [--location-bias-scale N]]
//!   executes queries against the selected profile and prints results and query-plan token statistics
//! place-search bench <set dir> <index dir> [--profile immich|full] [--mode nominatim|photon] [--bench REPEATS]
//!   times complete queries against the mapped core
//! place-search pack-extras <extra_names.tsv> <extra_names.bin>
//! place-search query <set dir> <index dir> [--extras F] [--iso F] [--limit N]
//!                    [--bench REPEATS [--no-warmup]]
//!   one query per stdin line; default one JSON line per query, --bench latency percentiles
//! place-search ctxbench <set dir> <index dir> < "lat lng" lines   (reverse-lookup cost per point)
use place_search::build::{build_all, held_subs, BuildOpts};
use place_search::constants::PLACES_SUB_INDEXES;
use place_search::profile::Profile;
use place_search::reader::SearchIndex;
use place_search::query::{admin_fields::Own, Searcher};
use query_server::{Index, DEFAULT_ADMIN_CELL_LEVEL, DEFAULT_SEARCH_DISTANCE, DEFAULT_STREET_CELL_LEVEL};
use serde_json::json;
use std::io::{BufRead, Write};
use std::path::{Path, PathBuf};
use std::time::Instant;

fn status_kb(field: &str) -> u64 {
    std::fs::read_to_string("/proc/self/status")
        .unwrap_or_default()
        .lines()
        .find(|l| l.starts_with(field))
        .and_then(|l| l.split_whitespace().nth(1).and_then(|v| v.parse().ok()))
        .unwrap_or(0)
}

fn mem_json() -> serde_json::Value {
    json!({"RssAnon_kB": status_kb("RssAnon:"), "RssFile_kB": status_kb("RssFile:"), "VmRSS_kB": status_kb("VmRSS:"),
           "VmHWM_kB": status_kb("VmHWM:")})
}

fn load_geo(dir: &str) -> Index {
    Index::load(dir, DEFAULT_STREET_CELL_LEVEL, DEFAULT_ADMIN_CELL_LEVEL, DEFAULT_SEARCH_DISTANCE).expect("geocoder index")
}

fn opt(args: &[String], name: &str) -> Option<String> {
    let i = args.iter().position(|a| a == name)?;
    let Some(value) = args.get(i + 1) else {
        eprintln!("{name} needs a value"); std::process::exit(2);
    };
    Some(value.clone())
}

fn flag(args: &[String], name: &str) -> bool {
    args.iter().any(|a| a == name)
}

/// The sub-indexes a --sub value selects; an error for any other value.
fn selected_subs(sub: &str) -> Result<&'static [&'static str], String> {
    match sub {
        "places" => Ok(&["places"]),
        "poi" => Ok(&["poi"]),
        "all" => Ok(PLACES_SUB_INDEXES),
        _ => Err(format!("--sub {sub:?}: expected places, poi or all")),
    }
}

fn cmd_measure_device(dataset: &str, index: &Path, memory_cap: Option<u64>) -> std::io::Result<()> {
    let set = Path::new(dataset);
    let (bytes, scratch) = place_search::footprint::measure(index, |output| {
        let (geo, stamps) = place_search::dataset::load(set, || Ok(load_geo(dataset)))?;
        let mut device = place_search::dataset::BuildOnDevice { portable: true, ..Default::default() };
        if memory_cap.is_some() {
            device.memory_cap = memory_cap;
        }
        place_search::multi::RegionSearch::open(std::sync::Arc::new(geo), &stamps, set, output, &device)?;
        Ok(())
    })?;
    for plan in place_search::footprint::merge_plans() {
        eprintln!("{plan}");
    }
    println!("{}", json!({"search_bytes": bytes, "search_scratch": scratch}));
    Ok(())
}

fn cmd_build(args: &[String]) {
    let (set, out) = (&args[2], PathBuf::from(&args[3]));
    let sub = opt(args, "--sub").unwrap_or_else(|| "all".into());

    let full = sub == "addr" || flag(args, "--profile") && profile(args) == Profile::Full && sub == "all";
    let (geo, loaded) = if full {
        place_search::dataset::load_full(Path::new(set), || Ok(load_geo(set)))
    } else {
        place_search::dataset::load(Path::new(set), || Ok(load_geo(set)))
    }
    .unwrap_or_else(|e| panic!("{e}"));
    let base = opt(args, "--tmp").map(PathBuf::from).map_or_else(|| BuildOpts::for_index(&out), BuildOpts::new);
    let base = if full { base.with_full_poi() } else { base };
    let opts = BuildOpts {
        threads: opt(args, "--threads").map(|v| v.parse().unwrap()).unwrap_or(base.threads),
        mem_mb: opt(args, "--mem-mb").map(|v| v.parse().unwrap()).unwrap_or(base.mem_mb),
        extras: opt(args, "--extras"),
        imp_dir: opt(args, "--imp"),
        area_proxy: flag(args, "--area-proxy"),
        poi_max_tier: opt(args, "--poi-max-tier").map(|v| v.parse().unwrap()).unwrap_or(base.poi_max_tier),
        ..base
    };
    if full {
        if flag(args, "--profile") && profile(args) != Profile::Full {
            panic!("--sub addr requires the full profile");
        }
        place_search::build::build_full(&geo, &loaded, Path::new(set), &out, &opts).unwrap_or_else(|e| panic!("{e}"));
        return;
    }
    if flag(args, "--profile") || sub == "core" {
        if !matches!(sub.as_str(), "core" | "all") {
            eprintln!("use --sub core, full-profile addr, or all");
            std::process::exit(2)
        }
        place_search::build::build_core(&geo, &loaded, Path::new(set), &out, profile(args), &opts)
            .unwrap_or_else(|e| panic!("{e}"));
        return;
    }
    let selected = selected_subs(&sub).unwrap_or_else(|e| {
        eprintln!("{e}");
        std::process::exit(2)
    });
    let subs = held_subs(&geo, selected);
    let names = place_search::dataset::SearchFiles::open(Path::new(set), &geo).unwrap_or_else(|e| panic!("{e}"));
    let opts = BuildOpts { name_bundles: Some(std::sync::Arc::new(names)), ..opts };
    let meta = || place_search::dataset::merged_meta(&geo, &loaded, &opts, Path::new(set), &out, &subs);
    let stats = build_all(&geo, &subs, &out, &opts, meta).unwrap_or_else(|e| panic!("{e}"));
    for (s, st) in &stats {
        for (k, v) in &st.lines {
            eprintln!("{s}: {k}: {v}");
        }
    }
    eprintln!("build memory: {}", mem_json());
}

fn latency_summary(lat: &mut [f64]) -> Option<serde_json::Value> {
    if lat.is_empty() { return None; }
    lat.sort_by(f64::total_cmp);
    let p = |q: f64| lat[((lat.len() - 1) as f64 * q).round() as usize];
    Some(json!({"mean_us": lat.iter().sum::<f64>() / lat.len() as f64,
                "p50_us": p(0.5), "p90_us": p(0.9), "p99_us": p(0.99), "max_us": p(1.0)}))
}

fn answer_lines<A: std::fmt::Display>(input: impl BufRead, out: &mut impl Write,
                mut answer: impl FnMut(&str) -> A) -> std::io::Result<()> {
    for line in input.lines() {
        let q = line?;
        if q.is_empty() { continue; }
        writeln!(out, "{}", answer(&q))?;
        out.flush()?;
    }
    Ok(())
}

fn profile(args: &[String]) -> Profile {
    opt(args, "--profile").map_or(Profile::Immich, |v| {
        v.parse().unwrap_or_else(|e| {
            eprintln!("{e}");
            std::process::exit(2)
        })
    })
}

fn cmd_core_query(args: &[String], bench: bool) {
    use place_search::{
        dataset::{load, QueryIndex},
        profile::SearchRequest,
        query::output,
        request_params::{self, LanguageInput},
    };
    let profile = profile(args);
    let mut request = SearchRequest::new("", profile);
    if let Some(v) = opt(args, "--mode") {
        request.mode = v.parse().unwrap_or_else(|e| {
            eprintln!("{e}");
            std::process::exit(2)
        })
    }
    let set = Path::new(&args[2]);
    let ((geo, index), _) = load(set, || Ok((load_geo(&args[2]), QueryIndex::open(set, Path::new(&args[3]), profile)?)))
        .unwrap_or_else(|e| {
            eprintln!("{e}");
            std::process::exit(1)
        });
    if let Some(v) = opt(args, "--limit") {
        request.limit = v.parse().expect("integer limit");
    }
    if let Some(v) = opt(args, "--lang") {
        request.langs = request_params::languages(&v, LanguageInput::Explicit).expect("language list");
    }
    if let Some(v) = opt(args, "--countrycodes") {
        request.countries = request_params::countries(&v).expect("country codes");
    }
    if let Some(v) = opt(args, "--layer") {
        request.layers = request_params::layers(&v).expect("layers");
    }
    if let Some(v) = opt(args, "--bbox") {
        let coords: Vec<f64> = v.split(',').map(|s| s.trim().parse().expect("bbox coordinate")).collect();
        request.viewbox = Some(request_params::bbox(&coords).expect("valid bbox"));
    }
    let number = |flag| opt(args, flag).map(|v| v.parse().expect("numeric bias parameter"));
    request.bias =
        request_params::bias(number("--lat"), number("--lon"), number("--zoom"), number("--location-bias-scale"))
            .expect("valid location bias");
    let engine = index.searcher(&geo, set).unwrap_or_else(|e| panic!("{e}"));
    if bench {
        let queries: Vec<_> = std::io::stdin().lock().lines().collect::<Result<_, _>>().expect("queries");
        let repeats = opt(args, "--bench").map_or(1, |v| v.parse::<usize>().expect("repeat count"));
        let mut times = Vec::new();
        for _ in 0..repeats {
            for q in &queries {
                let t = Instant::now();
                request.q.clone_from(q);
                let _ = std::hint::black_box(engine.search(&request));
                times.push(t.elapsed().as_secs_f64() * 1e6);
            }
        }
        println!("{}", latency_summary(&mut times).expect("at least one query and repeat"));
        return;
    }
    answer_lines(std::io::stdin().lock(), &mut std::io::stdout().lock(), |q| {
        q.clone_into(&mut request.q);
        let start = Instant::now();
        match engine.search(&request) {
            Ok(answer) => output::debug_text(&request, &answer, start.elapsed().as_secs_f64() * 1e6),
            Err(e) => json!({"error": e}).to_string(),
        }
    }).expect("query input/output");
}

fn cmd_query(args: &[String]) {
    let (set, dir) = (&args[2], Path::new(&args[3]));
    let limit: usize = opt(args, "--limit").map(|v| v.parse().unwrap()).unwrap_or(Profile::Immich.policy().default_limit);
    let t = Instant::now();
    let geo = load_geo(set);
    let extras = opt(args, "--extras");
    let iso = opt(args, "--iso");
    let idx = SearchIndex::open(&geo, dir, extras.as_deref(), iso.as_deref()).expect("search index");
    let s = Searcher::new(&idx);
    eprintln!("load: {:.1} ms, memory {}", t.elapsed().as_secs_f64() * 1e3, mem_json());
    if let Some(rep) = opt(args, "--bench").map(|v| v.parse::<usize>().unwrap()) {
        if rep == 0 { eprintln!("--bench needs at least 1 repeat"); std::process::exit(2); }
        let queries: Vec<String> = std::io::stdin().lock().lines().collect::<Result<Vec<_>, _>>()
            .expect("read queries").into_iter().filter(|l| !l.is_empty()).collect();
        if queries.is_empty() { eprintln!("no queries on stdin"); std::process::exit(2); }
        if !flag(args, "--no-warmup") {
            for q in &queries {
                std::hint::black_box(s.search(q, limit));
            }
        }
        let mut lat: Vec<f64> = Vec::with_capacity(queries.len() * rep);
        let mut lookups = 0usize;
        let t_all = Instant::now();
        for _ in 0..rep {
            for q in &queries {
                let t = Instant::now();
                let (r, st) = s.search(q, limit);
                std::hint::black_box(r);
                lat.push(t.elapsed().as_secs_f64() * 1e6);
                lookups += st.reverse_lookups;
            }
        }
        let wall = t_all.elapsed().as_secs_f64();
        if let Some(path) = opt(args, "--lat-out") {
            let text: Vec<String> = lat.iter().map(|v| format!("{v:.1}")).collect();
            std::fs::write(path, text.join("\n") + "\n").unwrap();
        }
        let mut summary = latency_summary(&mut lat).unwrap();
        let obj = summary.as_object_mut().unwrap();
        obj.insert("queries".into(), json!(queries.len()));
        obj.insert("runs".into(), json!(lat.len()));
        obj.insert("wall_s".into(), json!(wall));
        obj.insert("reverse_lookups_per_query".into(), json!(lookups as f64 / lat.len() as f64));
        obj.insert("memory".into(), mem_json());
        println!("{summary}");
        return;
    }
    let out = std::io::stdout();
    let mut out = out.lock();
    answer_lines(std::io::stdin().lock(), &mut out, |q| {
        let t = Instant::now();
        let (found, st) = s.search(q, limit);
        place_search::query::debug_line(q, t.elapsed().as_secs_f64() * 1e6, &found, &st)
    }).expect("query input/output");
    eprintln!("after queries: memory {}", mem_json());
}

/// The "lat lng" points of `input`, one per line (other lines are skipped); an error for a failed
/// read.
fn read_points(input: impl BufRead) -> std::io::Result<Vec<(f32, f32)>> {
    let mut pts = Vec::new();
    for line in input.lines() {
        let line = line?;
        let mut it = line.split_whitespace();
        if let (Some(Ok(lat)), Some(Ok(lng))) = (it.next().map(str::parse), it.next().map(str::parse)) {
            pts.push((lat, lng));
        }
    }
    Ok(pts)
}

fn cmd_ctxbench(args: &[String]) {
    let geo = load_geo(&args[2]);
    let dir = Path::new(&args[3]);
    let idx = SearchIndex::open(&geo, dir, None, None).expect("search index");
    let s = Searcher::new(&idx);
    let pts = read_points(std::io::stdin().lock()).expect("read points");
    let mut lat = Vec::with_capacity(pts.len());
    for &(a, b) in &pts {
        let t = Instant::now();
        std::hint::black_box(s.context_at(a, b, Own::POI, ""));
        lat.push(t.elapsed().as_secs_f64() * 1e6);
    }
    let Some(mut summary) = latency_summary(&mut lat) else {
        eprintln!("no 'lat lng' points parsed from stdin"); std::process::exit(2);
    };
    summary["points"] = json!(pts.len());
    summary["memory"] = mem_json();
    println!("{summary}");
}

/// Key-level churn between two builds of one sub-index: keys only in A, only in B, in both with
/// the same / a different posting list.
fn cmd_diff(args: &[String]) {
    use fst::Streamer;
    let (a, b, name) = (Path::new(&args[2]), Path::new(&args[3]), &args[4]);
    // Every posting of each list, whatever its entity; the keys of each verified first, as a
    // walk of a damaged fst may not end.
    let (sa, sb) = place_search::reader::SubIndex::open_verified_pair(a, b, name, u32::MAX).unwrap_or_else(|e| {
        eprintln!("{e}");
        std::process::exit(1)
    });
    let mut ia = sa.map.stream();
    let mut ib = sb.map.stream();
    let (mut only_a, mut only_b, mut same, mut changed) = (0u64, 0u64, 0u64, 0u64);
    let (mut pa, mut pb) = (Vec::new(), Vec::new());
    let mut na = ia.next().map(|(k, v)| (k.to_vec(), v));
    let mut nb = ib.next().map(|(k, v)| (k.to_vec(), v));
    loop {
        match (&na, &nb) {
            (None, None) => break,
            (Some(_), None) => { only_a += 1; na = ia.next().map(|(k, v)| (k.to_vec(), v)); }
            (None, Some(_)) => { only_b += 1; nb = ib.next().map(|(k, v)| (k.to_vec(), v)); }
            (Some((ka, va)), Some((kb, vb))) => match ka.cmp(kb) {
                std::cmp::Ordering::Less => { only_a += 1; na = ia.next().map(|(k, v)| (k.to_vec(), v)); }
                std::cmp::Ordering::Greater => { only_b += 1; nb = ib.next().map(|(k, v)| (k.to_vec(), v)); }
                std::cmp::Ordering::Equal => {
                    sa.postings(*va, &mut pa);
                    sb.postings(*vb, &mut pb);
                    if pa == pb { same += 1 } else { changed += 1 }
                    na = ia.next().map(|(k, v)| (k.to_vec(), v));
                    nb = ib.next().map(|(k, v)| (k.to_vec(), v));
                }
            },
        }
    }
    println!("{}", json!({"sub": name, "keys_only_a": only_a, "keys_only_b": only_b, "keys_same": same, "keys_changed_postings": changed}));
}

fn main() {
    let args: Vec<String> = std::env::args().collect();
    match args.get(1).map(|s| s.as_str()) {
        Some("build") => cmd_build(&args),
        Some("measure-device") => {
            let memory_cap = match &args[2.min(args.len())..] {
                [_, _] => None,
                [_, _, flag, bytes] if flag == "--memory-cap" && bytes.parse::<u64>().is_ok() => {
                    bytes.parse().ok()
                }
                _ => {
                    eprintln!(
                        "usage: place-search measure-device SET NEW_INDEX [--memory-cap BYTES]"
                    );
                    std::process::exit(2);
                }
            };
            if let Err(error) = cmd_measure_device(&args[2], Path::new(&args[3]), memory_cap) {
                eprintln!("{error}");
                std::process::exit(1);
            }
        }
        Some("pack-extras") => {
            let (n, k) = place_search::extras::pack(&args[2], &args[3]).expect("pack");
            eprintln!("records {n}, names {k}");
        }
        Some("query") if flag(&args, "--profile") || flag(&args, "--mode") => {
            cmd_core_query(&args, flag(&args, "--bench"))
        }
        Some("query") => cmd_query(&args),
        Some("bench") => cmd_core_query(&args, true),
        Some("ctxbench") => cmd_ctxbench(&args),
        Some("diff") => cmd_diff(&args),
        _ => eprintln!("usage: see the header of main.rs"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::cell::RefCell;
    use std::rc::Rc;

    #[test]
    fn an_unknown_sub_index_is_refused() {
        assert_eq!(selected_subs("all"), Ok(&["places", "poi"][..]));
        assert_eq!(selected_subs("places"), Ok(&["places"][..]));
        assert_eq!(selected_subs("poi"), Ok(&["poi"][..]));
        for typo in ["place", "pois", "", "ALL"] {
            assert!(selected_subs(typo).is_err(), "{typo:?}");
        }
    }

    #[test]
    fn empty_latency_samples_have_no_summary() {
        assert!(latency_summary(&mut []).is_none());
        let summary = latency_summary(&mut [5.0]).unwrap();
        for key in ["mean_us", "p50_us", "p90_us", "p99_us", "max_us"] {
            assert_eq!(summary[key], json!(5.0));
        }
    }

    #[test]
    fn queries_are_answered_and_flushed_before_reading_the_next_line() {
        struct Input { first: bool, out: Rc<RefCell<Vec<u8>>> }
        impl std::io::Read for Input {
            fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
                if self.first { self.first = false; buf[..2].copy_from_slice(b"a\n"); Ok(2) }
                else { assert_eq!(&*self.out.borrow(), b"{\"q\":\"a\"}\n"); Ok(0) }
            }
        }
        struct Output(Rc<RefCell<Vec<u8>>>, usize);
        impl Write for Output {
            fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
                self.0.borrow_mut().extend_from_slice(buf); Ok(buf.len())
            }
            fn flush(&mut self) -> std::io::Result<()> { self.1 += 1; Ok(()) }
        }
        let bytes = Rc::new(RefCell::new(Vec::new()));
        let input = std::io::BufReader::new(Input { first: true, out: bytes.clone() });
        let mut out = Output(bytes, 0);
        answer_lines(input, &mut out, |q| json!({"q": q})).unwrap();
        assert_eq!(out.1, 1);
    }

    #[test]
    fn query_input_errors_are_reported() {
        struct Broken;
        impl std::io::Read for Broken {
            fn read(&mut self, _: &mut [u8]) -> std::io::Result<usize> {
                Err(std::io::Error::other("input failed"))
            }
        }
        assert!(answer_lines(std::io::BufReader::new(Broken), &mut Vec::new(), |_| json!(null)).is_err());
    }

    #[test]
    fn ctxbench_input_errors_are_reported() {
        // One point line, then a failed read.
        struct Broken(bool);
        impl std::io::Read for Broken {
            fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
                if std::mem::take(&mut self.0) { buf[..8].copy_from_slice(b"1.5 2.5\n"); return Ok(8); }
                Err(std::io::Error::other("input failed"))
            }
        }
        let points = read_points(std::io::BufReader::new(&b"1.5 2.5\nnot a point\n3 4\n"[..])).unwrap();
        assert_eq!(points, vec![(1.5, 2.5), (3.0, 4.0)]);
        assert!(read_points(std::io::BufReader::new(Broken(true))).is_err());
    }
}
