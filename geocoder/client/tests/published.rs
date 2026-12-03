//! Run against a two-day publisher tree with PUBLISHED_PAIR, DATASET_REGION and PATCH_DIFF.
#![cfg(feature = "patch")]
use geocoder_client::{
    patch,
    resolve::{Manifest, RegionSelection},
    stage::assemble,
    verify::verify,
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
        poi_tier: "none".into(),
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
            .env("PATCH_OLD", old)
            .env("PATCH_OUT", out)
            .env("PATCH_FILE", &patch)
            .status()
            .unwrap()
            .success());
        fs::remove_file(patch).unwrap();
    }
    for (name, src) in [("fresh", downloaded), ("updated", patched)] {
        let flat = work.join(name);
        assemble(&src, &flat, &files).unwrap();
        verify(&flat, &files).unwrap();
        for (dest, f) in &files.files {
            assert_eq!(
                fs::read(flat.join(dest)).unwrap(),
                fs::read(pair.join("c").join(&f.source)).unwrap(),
                "{dest}"
            );
        }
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
