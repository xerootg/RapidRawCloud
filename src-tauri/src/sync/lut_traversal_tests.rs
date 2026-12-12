//! Regression test for the `remove_lut` directory-containment guard.
//!
//! `remove_lut` checks `target_path.starts_with(&luts_dir)` on the raw,
//! un-canonicalized path the webview handed it. `Path::starts_with` is a
//! lexical, component-wise comparison that never resolves `..`, so
//! `<app_data>/luts/../../../<anything>` passes the check and the file
//! outside the LUT directory is deleted. The command is reachable from
//! the webview, so any XSS becomes an arbitrary file delete.
//!
//! Harness: the shared headless app in [`super::test_app`] (its module doc
//! has the details). Unlike the import suite this one fails rather than
//! skips without a display.

use std::path::{Component, Path, PathBuf};
use tauri::{AppHandle, Manager};

use crate::adjustments::lut_processing::{get_luts_dir, remove_lut};

fn luts_dir(handle: &AppHandle) -> PathBuf {
    let data_dir = handle.path().app_data_dir().expect("app_data_dir");
    get_luts_dir(&data_dir).expect("luts dir")
}

/// `<luts_dir>/../../..(one hop per component)/<victim without root>`:
/// lexically inside `luts_dir`, physically the victim.
fn traversal_path(luts_dir: &Path, victim: &Path) -> PathBuf {
    assert!(luts_dir.is_absolute() && victim.is_absolute());
    let hops = luts_dir
        .components()
        .filter(|c| matches!(c, Component::Normal(_)))
        .count();
    let mut path = luts_dir.to_path_buf();
    for _ in 0..hops {
        path.push("..");
    }
    for component in victim.components() {
        if let Component::Normal(part) = component {
            path.push(part);
        }
    }
    path
}

#[test]
fn remove_lut_deletes_a_lut_inside_the_user_lut_dir() {
    let handle = super::test_app::shared().expect(
        "remove_lut harness: no display and Xvfb could not be started; run under `xvfb-run -a cargo test ...`",
    );
    let luts_dir = luts_dir(handle);
    let inside = luts_dir.join("positive-control.cube");
    std::fs::write(&inside, "TITLE \"x\"\nLUT_3D_SIZE 2\n").unwrap();

    let result = remove_lut(handle.clone(), inside.to_string_lossy().into_owned());

    assert!(result.is_ok(), "in-dir LUT should be removable: {result:?}");
    assert!(!inside.exists(), "in-dir LUT should be gone");
}

#[test]
fn remove_lut_rejects_dot_dot_traversal_out_of_the_user_lut_dir() {
    let handle = super::test_app::shared().expect(
        "remove_lut harness: no display and Xvfb could not be started; run under `xvfb-run -a cargo test ...`",
    );
    let luts_dir = luts_dir(handle);

    let victim_dir = tempfile::Builder::new()
        .prefix("rapidraw-remove-lut-victim-")
        .tempdir()
        .unwrap();
    let victim = victim_dir.path().join("not-a-lut.txt");
    std::fs::write(&victim, "precious user data").unwrap();

    let traversal = traversal_path(&luts_dir, &victim);
    eprintln!("luts_dir  = {}", luts_dir.display());
    eprintln!("traversal = {}", traversal.display());
    // Sanity: the attack string passes the lexical check and resolves
    // to the victim, i.e. this is exactly the input the webview can send.
    assert!(traversal.starts_with(&luts_dir));
    assert_eq!(
        traversal.canonicalize().unwrap(),
        victim.canonicalize().unwrap()
    );

    let result = remove_lut(handle.clone(), traversal.to_string_lossy().into_owned());

    assert!(
        victim.exists(),
        "remove_lut deleted a file OUTSIDE the LUT directory via `..` traversal \
         (result = {result:?})"
    );
    assert!(
        result.is_err(),
        "remove_lut must reject paths that escape the LUT directory, got {result:?}"
    );
}
