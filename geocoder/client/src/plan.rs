use crate::resolve::{Manifest, RegionSelection, SelectionFiles};
use crate::verify::valid_hash;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};

#[derive(Deserialize)]
pub struct Latest {
    pub latest: String,
    pub oldest_patches: String,
    pub build_version: u32,
    pub patch_version: u32,
}

#[derive(Deserialize, Serialize, Clone, Eq, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct Stamp {
    pub build_date: String,
    pub build_version: u32,
    pub patch_version: u32,
    pub preset: String,
    pub selection: RegionSelection,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Build {
    pub manifest: Manifest,
    pub checksums: Option<String>,
    #[serde(default)]
    pub patch_sizes: BTreeMap<String, u64>,
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Request {
    pub latest: Latest,
    pub builds: BTreeMap<String, Build>,
    pub local: Option<Stamp>,
    pub wanted: RegionSelection,
    /// Size estimates for the index and its external sort on this device.
    pub search_bytes: u64,
    pub search_scratch: u64,
    /// Old files that must be copied to this filesystem to supply the first patch.
    #[serde(default)]
    pub base_copy_bytes: u64,
    pub available_bytes: Option<u64>,
}

#[derive(Default, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Disk {
    pub staging: u64,
    pub intermediate: u64,
    pub transport: u64,
    pub search_scratch: u64,
    pub shortfall: Option<u64>,
    pub total: u64,
}
fn sum(values: impl IntoIterator<Item = u64>) -> Result<u64, String> {
    values.into_iter().try_fold(0u64, |n, v| {
        n.checked_add(v)
            .ok_or_else(|| "size exceeds u64".to_string())
    })
}
impl Disk {
    fn needed(
        staging: u64,
        intermediate: u64,
        transport: u64,
        search_scratch: u64,
        available: Option<u64>,
    ) -> Result<Self, String> {
        let total = sum([staging, intermediate, transport, search_scratch])?;
        Ok(Self {
            staging,
            intermediate,
            transport,
            search_scratch,
            total,
            shortfall: available.map(|free| total.saturating_sub(free)),
        })
    }
}

#[derive(Serialize)]
#[serde(tag = "kind", rename_all = "camelCase")]
pub enum Plan {
    Ahead {
        disk: Disk,
    },
    Current {
        disk: Disk,
    },
    Fresh {
        reason: &'static str,
        bytes: u64,
        disk: Disk,
    },
    Patch {
        dates: Vec<String>,
        dirs: BTreeSet<String>,
        patches: Vec<Patch>,
        bytes: u64,
        disk: Disk,
    },
}
#[derive(Serialize)]
pub struct Patch {
    date: String,
    path: String,
    sha256: String,
    bytes: u64,
}

fn directories(files: &SelectionFiles) -> BTreeSet<String> {
    files
        .files
        .values()
        .map(|f| f.source.rsplit_once('/').unwrap().0.to_owned())
        .collect()
}
fn raw(files: &SelectionFiles) -> Result<u64, String> {
    sum(files.files.values().map(|f| f.size))
}

pub fn plan(input: &Request) -> Result<Plan, String> {
    plan_from(input, input.local.as_ref(), "uninstalled")
}

/// Daily reconciliation under the writer locks uses the serving directory as its source of truth.
pub fn daily(input: &Request, serving: &std::path::Path) -> Result<Plan, String> {
    use std::io::ErrorKind;
    match crate::verify::audit(serving) {
        Ok(stamp) => plan_from(input, Some(&stamp), "uninstalled"),
        Err(e)
            if matches!(
                e.kind(),
                ErrorKind::InvalidData | ErrorKind::NotFound | ErrorKind::UnexpectedEof
            ) =>
        {
            plan_from(input, None, "integrity")
        }
        Err(e) => Err(format!("cannot audit {}: {e}", serving.display())),
    }
}

fn plan_from(
    input: &Request,
    local: Option<&Stamp>,
    absent_reason: &'static str,
) -> Result<Plan, String> {
    let latest = &input.latest;
    let target = &input
        .builds
        .get(&latest.latest)
        .ok_or("missing target manifest")?
        .manifest;
    let compatible = |m: &Manifest| {
        m.config.build.version == Some(latest.build_version)
            && m.config.build.patch_version == Some(latest.patch_version)
    };
    if target.config.build.date != latest.latest || !compatible(target) {
        return Err("latest and target manifest disagree".into());
    }
    let target_data = target.resolve(&input.wanted, false)?;
    let stage = sum([raw(&target_data)?, input.search_bytes])?;
    let fresh = |reason| {
        let files = target.resolve(&input.wanted, true)?;
        let mut transport = 0;
        for o in &files.objects {
            transport = transport.max(sum([o.bytes, o.decode_scratch.unwrap_or(0)])?);
        }
        let disk = Disk::needed(
            stage.max(raw(&files)?),
            0,
            transport,
            input.search_scratch,
            input.available_bytes,
        )?;
        Ok(Plan::Fresh {
            reason,
            bytes: sum(files.objects.iter().map(|o| o.bytes))?,
            disk,
        })
    };
    let Some(local) = local else {
        return fresh(absent_reason);
    };
    if local.selection != input.wanted {
        return fresh("selection");
    }
    if local.build_version != latest.build_version || local.patch_version != latest.patch_version {
        return fresh("version");
    }
    if local.build_date > latest.latest {
        return Ok(Plan::Ahead {
            disk: Disk {
                shortfall: input.available_bytes.map(|_| 0),
                ..Default::default()
            },
        });
    }
    if local.build_date == latest.latest {
        return Ok(Plan::Current {
            disk: Disk {
                shortfall: input.available_bytes.map(|_| 0),
                ..Default::default()
            },
        });
    }
    if local.build_date < latest.oldest_patches {
        return fresh("expired");
    }

    let dirs = directories(&target_data);
    let mut dates = Vec::new();
    let mut hops = Vec::new();
    let mut sizes = Vec::new();
    let mut peak_scratch = 0;
    let mut date = &latest.latest;
    while date != &local.build_date {
        let Some(build) = input.builds.get(date) else {
            return fresh("chain");
        };
        let meta = &build.manifest.config.build;
        let Some(prev) = &meta.previous else {
            return fresh("chain");
        };
        if meta.date != *date || prev >= date || prev < &local.build_date {
            return fresh("chain");
        }
        if !compatible(&build.manifest) {
            return fresh("version");
        }
        let Ok(files) = build.manifest.resolve(&input.wanted, false) else {
            return fresh("chain");
        };
        if directories(&files) != dirs {
            return fresh("chain");
        }
        let Some(lines) = &build.checksums else {
            return fresh("checksum");
        };
        let mut hashes = BTreeMap::new();
        for (hash, path) in lines.lines().filter_map(|l| l.split_once("  ./")) {
            if hashes.insert(path, hash).is_some() {
                return fresh("checksum");
            }
        }
        let mut patches = Vec::new();
        for dir in &dirs {
            let path = format!("{dir}/patch.gcpatch");
            let Some(&hash) = hashes.get(path.as_str()).filter(|hash| valid_hash(hash)) else {
                return fresh("checksum");
            };
            let Some(&bytes) = build.patch_sizes.get(&path) else {
                return fresh("patch");
            };
            let Some(&raw_size) = build.manifest.patch_raw_sizes.get(&path) else {
                return fresh("patch");
            };
            let Some(&scratch) = build.manifest.patch_scratch_sizes.get(&path) else {
                return fresh("patch");
            };
            if scratch < raw_size {
                return fresh("patch");
            }
            peak_scratch = peak_scratch.max(scratch);
            patches.push(Patch {
                date: date.clone(),
                path,
                sha256: hash.to_owned(),
                bytes,
            });
        }
        sizes.push(raw(&files)?);
        dates.push(date.clone());
        hops.push(patches);
        date = prev;
    }
    dates.reverse();
    let patches: Vec<_> = hops.into_iter().rev().flatten().collect();
    // Two intermediate generations coexist until the consumer has verified its output.
    sizes.push(input.base_copy_bytes);
    let extra = sizes
        .windows(2)
        .map(|pair| sum(pair.iter().copied()))
        .collect::<Result<Vec<_>, _>>()?
        .into_iter()
        .max()
        .unwrap_or(0)
        .saturating_sub(sizes[0]);
    let disk = Disk::needed(
        stage,
        sum([extra, peak_scratch])?,
        patches.iter().map(|p| p.bytes).max().unwrap_or(0),
        input.search_scratch,
        input.available_bytes,
    )?;
    Ok(Plan::Patch {
        dates,
        dirs,
        bytes: sum(patches.iter().map(|p| p.bytes))?,
        patches,
        disk,
    })
}
