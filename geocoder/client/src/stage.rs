use crate::resolve::{relative, SelectionFiles};
use crate::verify::read_stamp;
use std::{fs, io, path::Path};

pub(crate) fn invalid(reason: impl ToString) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, reason.to_string())
}

/// Reject symlinks at every level below an install directory.
pub(crate) fn regular(root: &Path, name: &str) -> io::Result<fs::File> {
    if !relative(name) {
        return Err(invalid(format!("invalid file name {name}")));
    }
    let mut path = root.to_owned();
    for part in name.split('/') {
        path.push(part);
        if path.symlink_metadata()?.is_symlink() {
            return Err(invalid(format!("symlink at {}", path.display())));
        }
    }
    let file = fs::File::open(&path)?;
    if !file.metadata()?.is_file() {
        return Err(invalid(format!("not a file: {}", path.display())));
    }
    Ok(file)
}

/// Assemble only selected files. A failed attempt leaves the requested staging path free to retry.
pub fn assemble(source: &Path, stage: &Path, spec: &SelectionFiles) -> io::Result<()> {
    place(
        source,
        stage,
        spec.files
            .iter()
            .map(|(dest, file)| (file.source.as_str(), dest.as_str())),
    )
}

/// Restore the publisher's directory layout from the serving stamp, even when its CDN manifest is gone.
pub fn patch_base(generation: &Path, stage: &Path) -> io::Result<()> {
    let stamp = read_stamp(generation)?;
    place(
        generation,
        stage,
        stamp
            .sources
            .iter()
            .filter(|(_, dest)| !dest.starts_with("search/"))
            .map(|(source, dest)| (dest.as_str(), source.as_str())),
    )
}

fn place<'a>(
    source: &Path,
    stage: &Path,
    paths: impl Iterator<Item = (&'a str, &'a str)>,
) -> io::Result<()> {
    if stage.try_exists()? {
        return Err(invalid("staging destination exists"));
    }
    let parent = stage
        .parent()
        .ok_or_else(|| invalid("missing staging parent"))?;
    let work = tempfile::tempdir_in(parent)?;
    for (src, dest) in paths {
        if !relative(dest) {
            return Err(invalid(dest));
        }
        let mut input = regular(source, src)?;
        let out = work.path().join(dest);
        fs::create_dir_all(out.parent().unwrap())?;
        if fs::hard_link(source.join(src), &out).is_err() {
            io::copy(&mut input, &mut fs::File::create_new(&out)?)?;
        }
    }
    fs::rename(work.path(), stage)
}
