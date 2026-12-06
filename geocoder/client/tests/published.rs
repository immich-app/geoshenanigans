//! Run against a two-day publisher tree with PUBLISHED_PAIR, DATASET_REGION and PATCH_DIFF.
#![cfg(feature = "patch")]
use geocoder_client::{
    patch,
    plan::Stamp,
    resolve::{Manifest, RegionSelection},
    stage::{assemble, patch_base},
    verify::{publish, verify},
};
use query_server::transport::{self, Expected};
use std::{
    collections::BTreeSet,
    env, fs, io,
    path::{Path, PathBuf},
    process::Command,
};

#[test]
#[ignore = "invoked once per directory by published_pair"]
fn patch_child() {
    let path = |key| PathBuf::from(env::var_os(key).unwrap());
    patch::apply(
        &path("PATCH_OLD"),
        &path("PATCH_FILE"),
        &path("PATCH_OUT"),
        true,
        &env::temp_dir(),
    )
    .unwrap();
}

#[test]
#[ignore = "requires two built days and their published Cities transport objects"]
fn published_pair() {
    let pair = PathBuf::from(env::var_os("PUBLISHED_PAIR").unwrap());
    let region = env::var("DATASET_REGION").unwrap();
    let sel = RegionSelection {
        region,
        mode: "admin-minimal".into(),
        quality: "simplified".into(),
        poi_tier: "landmarks".into(),
        names: "en".into(),
        water: "none".into(),
    };
    let mirror = pair.join("mirror");
    let manifest: Manifest =
        serde_json::from_reader(fs::File::open(mirror.join("configurations.json")).unwrap())
            .unwrap();
    let files = manifest.resolve(&sel, false).unwrap();
    let private = tempfile::tempdir_in(&pair).unwrap();
    let work = private.path();
    let base_manifest: Manifest = serde_json::from_reader(
        fs::File::open(pair.join("work/base-mirror/configurations.json")).unwrap(),
    )
    .unwrap();
    let base_files = base_manifest.resolve(&sel, false).unwrap();
    let staging = work.join("staging");
    fs::create_dir(&staging).unwrap();
    let seed = staging.join("seed");
    assemble(&pair.join("b"), &seed, &base_files).unwrap();
    let stamp = |m: &Manifest| Stamp {
        build_date: m.config.build.date.clone(),
        build_version: m.config.build.version.unwrap(),
        patch_version: m.config.build.patch_version.unwrap(),
        preset: "cities".into(),
        selection: sel.clone(),
    };
    let indexed = |dir: &Path, never: bool| {
        let geo = query_server::MultiIndex::load(
            dir.to_str().unwrap(),
            query_server::DEFAULT_STREET_CELL_LEVEL,
            query_server::DEFAULT_ADMIN_CELL_LEVEL,
            query_server::DEFAULT_SEARCH_DISTANCE,
        )
        .map_err(io::Error::other)?;
        let (search, _) = place_search::multi::ProfileSearch::open(
            &geo,
            None,
            place_search::profile::Profile::Immich,
            &place_search::dataset::BuildOnDevice {
                portable: true,
                never_build: never,
                ..Default::default()
            },
        )
        .map_err(io::Error::other)?;
        let response = search
            .search_json(&place_search::profile::SearchRequest::new(
                "Sydney",
                place_search::profile::Profile::Immich,
            ))
            .map_err(io::Error::other)?;
        assert!(!serde_json::from_str::<Vec<serde_json::Value>>(&response)
            .unwrap()
            .is_empty());
        let at = |lat, lon| {
            serde_json::from_str::<serde_json::Value>(&geo.query_json(lat, lon)).unwrap()
        };
        assert!(at(-33.86, 151.21)["address"]["country"].is_string());
        assert!(at(0.0, -140.0)["address"]["country"].is_null());
        Ok(())
    };
    indexed(&seed, false).unwrap();
    publish(
        work,
        &seed,
        "seed",
        &stamp(&base_manifest),
        &base_manifest,
        false,
        &[],
        |p, _| indexed(p, true),
    )
    .unwrap();
    let base = work.join("base");
    patch_base(&work.join("generations/seed"), &base).unwrap();
    let downloaded = work.join("downloaded");
    let patched = work.join("patched");
    let by_source = |path: &str| files.files.values().find(|f| f.source == path).unwrap();
    for obj in &files.objects {
        let input = fs::File::open(mirror.join(&obj.path)).unwrap();
        let dir = downloaded.join(Path::new(&obj.path).parent().unwrap());
        fs::create_dir_all(&dir).unwrap();
        if obj.unit {
            let expected = obj
                .files
                .iter()
                .map(|p| {
                    let f = by_source(p);
                    Expected {
                        name: Path::new(p).file_name().unwrap().to_str().unwrap().into(),
                        sha256: f.sha256.clone(),
                        size: Some(f.size),
                    }
                })
                .collect::<Vec<_>>();
            transport::decode_into_dir(input, &dir, Some(&expected)).unwrap();
        } else {
            let mut out = fs::File::create_new(downloaded.join(&obj.files[0])).unwrap();
            io::copy(&mut zstd::Decoder::new(input).unwrap(), &mut out).unwrap();
        }
    }
    let dirs: BTreeSet<_> = files
        .files
        .values()
        .map(|f| Path::new(&f.source).parent().unwrap())
        .collect();
    let mut patch_bytes = 0;
    for dir in &dirs {
        let old = pair.join("b").join(dir);
        let new = pair.join("c").join(dir);
        let patch = work.join("delta.gcpatch");
        assert!(Command::new(env::var_os("PATCH_DIFF").unwrap())
            .arg(&old)
            .arg(&new)
            .arg("-o")
            .arg(&patch)
            .arg("--identity-slots")
            .status()
            .unwrap()
            .success());
        patch_bytes += fs::metadata(&patch).unwrap().len();
        let out = patched.join(dir);
        fs::create_dir_all(&out).unwrap();
        assert!(Command::new(env::current_exe().unwrap())
            .args(["--ignored", "--exact", "patch_child", "--nocapture"])
            .env("PATCH_OLD", base.join(dir))
            .env("PATCH_OUT", out)
            .env("PATCH_FILE", &patch)
            .status()
            .unwrap()
            .success());
        fs::remove_file(patch).unwrap();
    }
    for (name, src) in [
        ("built", pair.join("c")),
        ("fresh", downloaded),
        ("updated", patched),
    ] {
        let flat = staging.join(name);
        assemble(&src, &flat, &files).unwrap();
        verify(&flat, &files).unwrap();
        for (dest, f) in &files.files {
            assert_eq!(
                fs::read(flat.join(dest)).unwrap(),
                fs::read(pair.join("c").join(&f.source)).unwrap(),
                "{dest}"
            );
        }
        indexed(&flat, false).unwrap();
        publish(
            work,
            &flat,
            name,
            &stamp(&manifest),
            &manifest,
            false,
            &[],
            |p, _| indexed(p, true),
        )
        .unwrap();
        let generation = work.join("generations").join(name);
        let golden = work.join("generations/built");
        let hashes = verify(&generation, &files).unwrap();
        assert_eq!(hashes, verify(&golden, &files).unwrap());
        assert_eq!(
            fs::read(generation.join(".generation.json")).unwrap(),
            fs::read(golden.join(".generation.json")).unwrap()
        );
        println!(
            "flat files={} bytes={}",
            hashes.len(),
            hashes
                .keys()
                .map(|f| fs::metadata(generation.join(f)).unwrap().len())
                .sum::<u64>()
        );
    }
    println!(
        "identical region={} dirs={} files={} raw={} download={} patch={} units={}",
        sel.region,
        dirs.len(),
        files.files.len(),
        files.files.values().map(|f| f.size).sum::<u64>(),
        files.objects.iter().map(|o| o.bytes).sum::<u64>(),
        patch_bytes,
        files.objects.iter().filter(|o| o.unit).count()
    );
}
