//! Where the CLI finds the configuration bundle outside the image.
//!
//! A Pipeline document names its source manifest by id, and the bundle holds that manifest. The
//! CLI resolves a bare pipeline selector (`pokeapi`) against the configuration directory so that
//! an operator publishes pipelines once, under a control location, instead of keeping them in the
//! repository or in the image:
//!
//! - `$CLYOTE_CONFIG_DIR`, when set;
//! - otherwise `~/.clyote`;
//! - `$XDG_CONFIG_HOME/clyote` or `~/.config/clyote`, the folder of earlier releases, while
//!   `~/.clyote` holds no `config/` (see [`clyote_core::home`]).
//!
//! The root mirrors the bucket's hidden area, `[<prefix>/]_clyote/`: it holds `config/` and
//! `control/`. The configuration bundle is `<root>/config/` with the same child names as the
//! bucket (`pipelines/`, `manifests/`); the runtime's local control area is `<root>/control/`,
//! with the same child names as `_clyote/control/`. A selector with a path (an absolute path, a
//! parent directory or a URI) is used as written, so local development and `gs://`, `s3://` and
//! `az://` bundles keep working.
//!
//! With a config location the configuration directory is not looked at: a name was looked up in
//! the location alone before it comes here (see [`clyote_runtime::pipeline_arg`]).
use std::path::{Path, PathBuf};

pub(crate) use clyote_runtime::pipeline_arg::config_root as root;

/// The folder of the Pipeline documents inside a configuration bundle: the one name both the
/// local resolver and the bucket snapshot read. `clyote create pipeline` writes the same name.
pub(crate) const PIPELINES: &str = clyote_runtime::pipeline_arg::PIPELINES;

/// Resolve a pipeline selector: a bare name is looked up in `<root>/config/pipelines/`, and
/// anything that already names a path is returned unchanged. With a config location every
/// selector is returned unchanged.
pub(crate) fn resolve_pipeline(selector: &Path) -> PathBuf {
    if clyote_runtime::config_location::is_set() {
        return selector.to_path_buf();
    }
    resolve_in(&root(), selector)
}

/// [`resolve_pipeline`] against an explicit configuration directory, for tests and for a caller
/// that already knows the root.
pub(crate) fn resolve_in(root: &Path, selector: &Path) -> PathBuf {
    if selector.components().count() != 1 {
        return selector.to_path_buf();
    }
    let directory = clyote_runtime::pipeline_arg::bundle_pipelines(root);
    let direct = directory.join(selector);
    if direct.is_file() {
        return direct;
    }
    // `clyote create pipeline` writes one directory per pipeline: pipelines/<id>/pipeline.yaml.
    let nested = direct.join("pipeline.yaml");
    if nested.is_file() {
        return nested;
    }
    if selector.extension().is_none() {
        for extension in ["yaml", "yml", "json"] {
            let candidate = direct.with_extension(extension);
            if candidate.is_file() {
                return candidate;
            }
        }
    }
    selector.to_path_buf()
}

#[cfg(test)]
#[path = "../../tests/unit/commands/config_dir.rs"]
mod tests;
