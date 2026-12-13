//! One headless `Wry` app shared by every command-level test in the lib test
//! binary (`import_date_format_tests`, `lut_traversal_tests`).
//!
//! `#[tauri::command]` fns take `AppHandle` = `AppHandle<Wry>`, so a
//! `tauri::test::MockRuntime` handle does not type-check and a real app is
//! needed. tao allows exactly one event loop per process, so the suites
//! cannot each build their own: whichever ran second used to panic in
//! `tao::platform_impl::linux::event_loop`. The app is built once with
//! `.any_thread()` (tests do not run on the main thread), never run, and
//! leaked so the GTK application outlives every test.
//!
//! - Context: the real `tauri::generate_context!()` with `app.windows`
//!   cleared, so no webview is created.
//! - `app_data_dir()` points at a process-lifetime tempdir through
//!   `AppDirectoriesOverride::Root`, so nothing under `~/.local/share` is
//!   touched.
//! - Linux needs a display: an existing `DISPLAY`/`WAYLAND_DISPLAY` is used,
//!   otherwise an `Xvfb` is spawned (killed with the test process via
//!   `PR_SET_PDEATHSIG`). [`shared`] returns `None` when neither works; each
//!   suite decides whether that skips or fails.

use std::sync::OnceLock;

use tauri::utils::config::AppDirectoriesOverride;
use tauri::{AppHandle, Manager, Wry};

struct TestApp {
    handle: AppHandle,
    // Kept so the directory lives as long as the (leaked) app.
    _data_root: tempfile::TempDir,
}

/// The shared headless app, built on first use; `None` without a display.
pub(super) fn shared() -> Option<&'static AppHandle> {
    static APP: OnceLock<Option<TestApp>> = OnceLock::new();
    APP.get_or_init(|| {
        #[cfg(target_os = "linux")]
        {
            ensure_display();
            if std::env::var_os("DISPLAY").is_none()
                && std::env::var_os("WAYLAND_DISPLAY").is_none()
            {
                return None;
            }
        }
        let data_root = tempfile::Builder::new()
            .prefix("rapidraw-test-appdata-")
            .tempdir()
            .expect("tempdir");
        let mut context = tauri::generate_context!();
        context.config_mut().app.windows.clear();
        context.config_mut().app.app_directories_override =
            Some(AppDirectoriesOverride::Root(data_root.path().to_path_buf()));
        let app = tauri::Builder::<Wry>::new()
            .any_thread()
            .build(context)
            .expect("build headless Wry app");
        let handle = app.handle().clone();
        std::mem::forget(app);
        eprintln!(
            "test app: app_data_dir = {}",
            handle.path().app_data_dir().unwrap().display()
        );
        Some(TestApp {
            handle,
            _data_root: data_root,
        })
    })
    .as_ref()
    .map(|app| &app.handle)
}

/// Spawns an `Xvfb` when no display is available, from a thread that
/// lives until process exit so `PR_SET_PDEATHSIG` tears the server down
/// together with the test binary.
#[cfg(target_os = "linux")]
fn ensure_display() {
    if std::env::var_os("DISPLAY").is_some() || std::env::var_os("WAYLAND_DISPLAY").is_some() {
        return;
    }
    let (tx, rx) = std::sync::mpsc::channel::<Option<String>>();
    std::thread::spawn(move || {
        use std::os::unix::process::CommandExt;
        let base = 1000 + (std::process::id() % 20000);
        let mut children = Vec::new();
        for attempt in 0..5 {
            let display = base + attempt;
            let mut cmd = std::process::Command::new("Xvfb");
            cmd.arg(format!(":{display}"))
                .args(["-screen", "0", "320x240x24", "-nolisten", "tcp"])
                .stdout(std::process::Stdio::null())
                .stderr(std::process::Stdio::null());
            // SAFETY: `prctl` is async-signal-safe and touches no Rust state.
            unsafe {
                cmd.pre_exec(|| {
                    libc::prctl(libc::PR_SET_PDEATHSIG, libc::SIGTERM);
                    Ok(())
                });
            }
            let Ok(mut child) = cmd.spawn() else {
                let _ = tx.send(None);
                return;
            };
            let socket = std::path::PathBuf::from(format!("/tmp/.X11-unix/X{display}"));
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
            loop {
                if socket.exists() {
                    children.push(child);
                    let _ = tx.send(Some(format!(":{display}")));
                    loop {
                        std::thread::park();
                    }
                }
                if child.try_wait().map(|s| s.is_some()).unwrap_or(true)
                    || std::time::Instant::now() > deadline
                {
                    let _ = child.kill();
                    break;
                }
                std::thread::sleep(std::time::Duration::from_millis(50));
            }
        }
        let _ = tx.send(None);
    });
    match rx.recv().ok().flatten() {
        Some(display) => {
            // SAFETY: called once, before GTK is initialised, while no
            // other thread of this test binary reads the environment.
            unsafe { std::env::set_var("DISPLAY", &display) };
            eprintln!("test app: spawned Xvfb on DISPLAY={display}");
        }
        None => eprintln!("test app: no DISPLAY/WAYLAND_DISPLAY and Xvfb could not be started"),
    }
}
