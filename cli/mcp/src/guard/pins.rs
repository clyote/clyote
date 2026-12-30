//! The files of a call as the guard pinned them: what each held when the call was checked.

use std::path::{Path, PathBuf};

use crate::confine::Workdir;

/// A file a call named, and what it held when the guard let the call through.
pub(super) struct Pinned {
    pub(super) path: PathBuf,
    pub(super) digest: Option<String>,
    pub(super) resolved: Option<PathBuf>,
}

impl Pinned {
    pub(super) fn take(path: PathBuf) -> Self {
        Self::read(path).0
    }

    /// The pin of `path`, and the bytes it is of.
    fn read(path: PathBuf) -> (Self, Option<Vec<u8>>) {
        let bytes = bytes_of(&path);
        let digest = bytes.as_deref().map(clyote_core::digest::sha256_hex);
        let resolved = Workdir::resolve(&path);
        (
            Self {
                path,
                digest,
                resolved,
            },
            bytes,
        )
    }
}

/// Pins the Pipeline at `path`, the `settings.yaml` of its folder, there or not, and the manifest
/// it names, and holds what was pinned: until the returned value is dropped every check reads
/// exactly those bytes. A file that changes, or appears, is noticed by [`super::Admitted::verify`].
pub(super) fn pin_documents(
    workdir: &Workdir,
    path: &Path,
) -> (Vec<Pinned>, [clyote_core::candidate::Held; 2]) {
    let mut pins = Vec::new();
    let mut pin = |file: PathBuf| {
        let (pinned, bytes) = Pinned::read(file.clone());
        pins.push(pinned);
        bytes.map(|bytes| (file, bytes))
    };
    // The Pipeline first: it says which manifest is read.
    let own = clyote_core::candidate::hold(pin(path.to_path_buf()));
    let settings = clyote_core::settings::file_of(path).filter(|file| {
        file.parent().is_some_and(|folder| {
            folder.starts_with(workdir.root()) || crate::location::holds(folder)
        })
    });
    let mut others: Vec<_> = settings.clone().and_then(&mut pin).into_iter().collect();
    for linked in workdir.bundle_documents(path) {
        if settings.as_ref() != Some(&linked) {
            others.extend(pin(linked));
        }
    }
    // By its name too, which the command opens: a link that is led to another file changes neither
    // the file it led to nor its place.
    others.extend(workdir.manifest_name(path).and_then(&mut pin));
    let others = clyote_core::candidate::hold(others);
    (pins, [own, others])
}

/// The bytes of a file of at most 16 MiB, or `None` for a file that cannot be read.
fn bytes_of(path: &Path) -> Option<Vec<u8>> {
    use std::io::Read;
    if !path.is_file() {
        return None;
    }
    let mut bytes = Vec::new();
    std::fs::File::open(path)
        .and_then(|file| file.take(16 * 1024 * 1024).read_to_end(&mut bytes))
        .ok()?;
    Some(bytes)
}

pub(super) fn digest_of(path: &Path) -> Option<String> {
    bytes_of(path)
        .as_deref()
        .map(clyote_core::digest::sha256_hex)
}
