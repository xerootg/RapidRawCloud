//! Path-containment guards for webview-supplied names and paths (CLAUDE.md
//! rule 5). They back fork security fixes in upstream commands
//! (`library::file_ops::rename_files`, `library::folders::rename_folder`,
//! `adjustments::lut_processing::remove_lut`); they live here, always
//! compiled, so each upstream site is a one-line call
//! (docs/UPSTREAM_TOUCHES.md). Behaviour is identical with `sync` off.

use std::path::Path;

/// Ensures `name` is exactly one plain file or folder name (a single
/// `Component::Normal`), so joining it onto a parent directory can never
/// escape that directory via separators, `..`, or an absolute path.
pub fn validate_single_path_component(name: &str) -> Result<(), String> {
    const ERR: &str = "Invalid name: must be a single file or folder name without path separators";
    if name.is_empty() || name == "." || name == ".." || name.contains(['/', '\\', '\0']) {
        return Err(ERR.to_string());
    }
    let mut components = Path::new(name).components();
    match (components.next(), components.next()) {
        (Some(std::path::Component::Normal(c)), None) if c == name => Ok(()),
        _ => Err(ERR.to_string()),
    }
}

/// Returns `true` when `target` is a regular file (not a symlink) whose
/// canonical parent is exactly the canonical `dir`. Both sides are resolved
/// with `canonicalize`, so `..` components and symlinks cannot escape `dir`.
pub fn is_direct_child_of(target: &Path, dir: &Path) -> bool {
    let Ok(metadata) = std::fs::symlink_metadata(target) else {
        return false;
    };
    if !metadata.is_file() {
        return false;
    }
    let (Ok(target), Ok(dir)) = (target.canonicalize(), dir.canonicalize()) else {
        return false;
    };
    target.parent() == Some(dir.as_path())
}
