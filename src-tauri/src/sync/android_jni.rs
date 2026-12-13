//! The fork's Android JNI glue (ARCHITECTURE.md §5), kept out of upstream's
//! `platform/android.rs` so that file carries only the one startup hook
//! (`initialize_android` -> [`platform_init`]):
//! - [`platform_init`]: the process-wide `ndk_context` / ClassLoader /
//!   rustls-platform-verifier init shared with the same-process WorkManager
//!   bridge (`rrcloud_core::android::platform_init` has the on-device crashes
//!   independent per-call-site guards caused);
//! - the app-process half of the §5.1 Keystore credential store and the
//!   expedited-sync / media-bucket calls into `RrcloudBridge`;
//! - the §5.1 foreground/background redb-lock handoff exports.

#![cfg(target_os = "android")]

use jni::objects::{JObject, JString};
use jni::{JNIEnv, JavaVM};
use ndk_context::android_context;

use crate::platform::android::map_android_jni_error;

/// The fork's replacement for upstream's `ndk_context` / rustls init in
/// `initialize_android`, with `sync` on (`sync::hooks::android_platform_init`
/// returns `false` without it, so upstream's own code runs). Runs on the
/// WebView's JVM-created thread while `env`/`context` are live.
#[cfg(feature = "sync")]
pub fn platform_init(env: &mut JNIEnv<'_>, context: &JObject<'_>) {
    if ndk_context_is_initialized() {
        log::info!("ndk-context already initialized by tao; skipping re-init.");
    } else if let Ok(vm) = env.get_java_vm() {
        let vm_ptr = vm.get_java_vm_pointer() as *mut std::ffi::c_void;
        let context_ptr = context.as_raw() as *mut std::ffi::c_void;
        // Only reached on a tao that does not initialize `ndk_context`
        // itself (pre-0.37). The same-process WorkManager bridge never
        // initializes it (tao 0.37+ would abort the activity launch if
        // anything did so first), so this is the only initializer; it still
        // goes through `rrcloud_core`'s shared process-wide guard. No
        // local-to-global promotion needed: `context` derefs from `wry`'s own
        // `ActivityProxy.activity` `GlobalRef`, good for the process's life.
        rrcloud_core::android::ensure_ndk_context_initialized(vm_ptr, || context_ptr);
    }

    // Caches the app's `ClassLoader` so later `#[tauri::command]` handlers
    // (on Tokio threads the JVM never created) can resolve
    // `com.plugin.rrcloud.RrcloudBridge`. Must run on this thread while
    // `env`/`context` are live, and even when tao (0.37+) already owns
    // `ndk_context`.
    rrcloud_core::android::ensure_class_loader_initialized(|| {
        match env
            .call_method(context, "getClass", "()Ljava/lang/Class;", &[])
            .and_then(|v| v.l())
            .and_then(|class_obj| {
                env.call_method(
                    &class_obj,
                    "getClassLoader",
                    "()Ljava/lang/ClassLoader;",
                    &[],
                )
            })
            .and_then(|v| v.l())
            .and_then(|loader_obj| env.new_global_ref(&loader_obj))
        {
            Ok(global_loader) => {
                let ptr = global_loader.as_obj().as_raw() as *mut std::ffi::c_void;
                // Intentionally leaked: the cache outlives this call.
                std::mem::forget(global_loader);
                ptr
            }
            Err(e) => {
                eprintln!("rrcloud: failed to cache app ClassLoader at startup: {e:?}");
                std::ptr::null_mut()
            }
        }
    });

    // `rustls_platform_verifier::android::init_with_env` is idempotent, but
    // it goes through the same shared guard so the init lives in one place
    // for both call sites.
    let raw_env = env.get_raw() as *mut jni22::sys::JNIEnv;
    let raw_context = context.as_raw() as jni22::sys::jobject;
    rrcloud_core::android::ensure_rustls_platform_verifier_initialized(raw_env, raw_context);
}

/// Upstream's `ndk_context_is_initialized` probe (private there):
/// `android_context()` panics when unset, so probe with `catch_unwind` under a
/// silent panic hook.
#[cfg(feature = "sync")]
fn ndk_context_is_initialized() -> bool {
    let previous_hook = std::panic::take_hook();
    std::panic::set_hook(Box::new(|_| {}));
    let initialized = std::panic::catch_unwind(ndk_context::android_context).is_ok();
    std::panic::set_hook(previous_hook);
    initialized
}

/// The `com.plugin.rrcloud.RrcloudBridge` Kotlin class name, as a JNI
/// slash-separated path. Shared by every `sync::credentials::
/// AndroidCredentialStore` call below so the class name is spelled once.
const RRCLOUD_BRIDGE_CLASS: &str = "com/plugin/rrcloud/RrcloudBridge";

/// Resolves [`RRCLOUD_BRIDGE_CLASS`] for a `call_static_method` call below.
///
/// Every caller here is a `#[tauri::command]` handler, running on a
/// thread Tauri's own async runtime attached to the JVM — never one the
/// JVM itself created — so a plain `env.find_class(RRCLOUD_BRIDGE_CLASS)`
/// (what passing the bare string straight to `call_static_method` does
/// internally) resolves against the *system* classloader and never finds
/// this app-defined class. See
/// `rrcloud_core::android::platform_init`'s module doc ("The
/// `ClassNotFoundException` this module also fixes") for the on-device
/// crash this prevents, and why `ClassLoader.loadClass` — not
/// `FindClass` — is the correct fix here.
///
/// Falls back to plain `find_class` only if the cache has not been
/// populated yet (should not happen in production — see that same doc
/// for why `initialize_android` always runs first — but still correct on
/// a thread that happens to BE Java-originated, where `find_class` works
/// regardless).
fn resolve_rrcloud_bridge_class<'local>(
    env: &mut JNIEnv<'local>,
) -> Result<jni::objects::JClass<'local>, String> {
    // The cache is populated by `platform_init`, which only runs with `sync`
    // on; without it there is no `RrcloudBridge` to find either way.
    #[cfg(feature = "sync")]
    let cached = rrcloud_core::android::cached_class_loader_global_ref();
    #[cfg(not(feature = "sync"))]
    let cached: *mut std::ffi::c_void = std::ptr::null_mut();
    if cached.is_null() {
        return env
            .find_class(RRCLOUD_BRIDGE_CLASS)
            .map_err(|e| map_android_jni_error(env, e));
    }

    // SAFETY: `cached` is either null (handled above) or a JNI global
    // reference this process cached once in `initialize_android` and
    // deliberately leaked (`std::mem::forget`) to live for the rest of
    // the process's life — valid to wrap here no matter which thread
    // calls in.
    let class_loader = unsafe { JObject::from_raw(cached as jni::sys::jobject) };
    let binary_name = RRCLOUD_BRIDGE_CLASS.replace('/', ".");
    let name_jstring = env
        .new_string(&binary_name)
        .map_err(|e| map_android_jni_error(env, e))?;

    let class_obj = env
        .call_method(
            &class_loader,
            "loadClass",
            "(Ljava/lang/String;)Ljava/lang/Class;",
            &[(&name_jstring).into()],
        )
        .and_then(|v| v.l())
        .map_err(|e| map_android_jni_error(env, e))?;

    Ok(jni::objects::JClass::from(class_obj))
}

/// ARCHITECTURE.md §5.1 app-process half of the Keystore `CredentialStore`
/// JNI contract: calls the `@JvmStatic fun loadCredentialsJson(Context):
/// String?` Kotlin method backing `sync::credentials::
/// AndroidCredentialStore::load`. `Ok(None)` when nothing is stored yet
/// (not an error) — the exact same "unconfigured" meaning `FileCredential
/// Store::load`'s `Ok(None)` carries on desktop.
pub fn android_credential_store_load() -> Result<Option<String>, String> {
    let vm = unsafe { JavaVM::from_raw(android_context().vm().cast()) }
        .map_err(|e| format!("Failed to access Android JVM: {}", e))?;
    let mut env = vm
        .attach_current_thread()
        .map_err(|e| format!("Failed to attach current thread to Android JVM: {}", e))?;
    let context = env
        .new_local_ref(unsafe { JObject::from_raw(android_context().context().cast()) })
        .map_err(|e| map_android_jni_error(&mut env, e))?;

    let bridge_class = resolve_rrcloud_bridge_class(&mut env)?;
    let result = env
        .call_static_method(
            &bridge_class,
            "loadCredentialsJson",
            "(Landroid/content/Context;)Ljava/lang/String;",
            &[(&context).into()],
        )
        .and_then(|v| v.l())
        .map_err(|e| map_android_jni_error(&mut env, e))?;

    if result.is_null() {
        return Ok(None);
    }
    let result_jstring: JString = result.into();
    let java_str = env
        .get_string(&result_jstring)
        .map_err(|e| map_android_jni_error(&mut env, e))?;
    Ok(Some(java_str.into()))
}

/// §5.1 app-process half: calls `@JvmStatic fun storeCredentialsJson
/// (Context, String): Boolean`, backing `AndroidCredentialStore::store`. A
/// `false` return (a Keystore write failure) is surfaced as an error — per
/// the Kotlin-side standard (security-relevant paths fail loud, never
/// silently), never treated as a quiet success.
pub fn android_credential_store_save(json: &str) -> Result<(), String> {
    let vm = unsafe { JavaVM::from_raw(android_context().vm().cast()) }
        .map_err(|e| format!("Failed to access Android JVM: {}", e))?;
    let mut env = vm
        .attach_current_thread()
        .map_err(|e| format!("Failed to attach current thread to Android JVM: {}", e))?;
    let context = env
        .new_local_ref(unsafe { JObject::from_raw(android_context().context().cast()) })
        .map_err(|e| map_android_jni_error(&mut env, e))?;
    let json_java = env
        .new_string(json)
        .map_err(|e| map_android_jni_error(&mut env, e))?;

    let bridge_class = resolve_rrcloud_bridge_class(&mut env)?;
    let ok = env
        .call_static_method(
            &bridge_class,
            "storeCredentialsJson",
            "(Landroid/content/Context;Ljava/lang/String;)Z",
            &[(&context).into(), (&json_java).into()],
        )
        .and_then(|v| v.z())
        .map_err(|e| map_android_jni_error(&mut env, e))?;

    if ok {
        Ok(())
    } else {
        Err("Android Keystore credential store rejected the write".to_string())
    }
}

/// §5.1 app-process half: calls `@JvmStatic fun clearCredentials(Context):
/// Boolean`, backing `AndroidCredentialStore::clear`.
pub fn android_credential_store_clear() -> Result<(), String> {
    let vm = unsafe { JavaVM::from_raw(android_context().vm().cast()) }
        .map_err(|e| format!("Failed to access Android JVM: {}", e))?;
    let mut env = vm
        .attach_current_thread()
        .map_err(|e| format!("Failed to attach current thread to Android JVM: {}", e))?;
    let context = env
        .new_local_ref(unsafe { JObject::from_raw(android_context().context().cast()) })
        .map_err(|e| map_android_jni_error(&mut env, e))?;

    let bridge_class = resolve_rrcloud_bridge_class(&mut env)?;
    let ok = env
        .call_static_method(
            &bridge_class,
            "clearCredentials",
            "(Landroid/content/Context;)Z",
            &[(&context).into()],
        )
        .and_then(|v| v.z())
        .map_err(|e| map_android_jni_error(&mut env, e))?;

    if ok {
        Ok(())
    } else {
        Err("Android Keystore credential store rejected the clear".to_string())
    }
}

/// ARCHITECTURE.md §3.3/§5.1: enqueues the expedited one-shot
/// `SyncCycleWorker` run (`WorkManager.enqueueUniqueWork` with
/// `ExistingWorkPolicy.KEEP`, Kotlin-side) on app-background when the queue
/// is non-empty. Called from `sync::hooks::sync_exit_flush` — best-effort,
/// like every other exit-flush step: a failure here only means the next
/// periodic `SyncCycleWorker` run (within the hour) picks up the drain
/// instead of an expedited one running sooner, never data loss.
pub fn android_enqueue_expedited_sync() -> Result<(), String> {
    let vm = unsafe { JavaVM::from_raw(android_context().vm().cast()) }
        .map_err(|e| format!("Failed to access Android JVM: {}", e))?;
    let mut env = vm
        .attach_current_thread()
        .map_err(|e| format!("Failed to attach current thread to Android JVM: {}", e))?;
    let context = env
        .new_local_ref(unsafe { JObject::from_raw(android_context().context().cast()) })
        .map_err(|e| map_android_jni_error(&mut env, e))?;

    let bridge_class = resolve_rrcloud_bridge_class(&mut env)?;
    env.call_static_method(
        &bridge_class,
        "enqueueExpeditedSync",
        "(Landroid/content/Context;)V",
        &[(&context).into()],
    )
    .map_err(|e| map_android_jni_error(&mut env, e))?;
    Ok(())
}

/// Per-device DCIM picker backing: the distinct camera-roll folder names
/// MediaStore knows about, via `RrcloudBridge.listMediaBuckets(Context)`
/// (JSON array string, Kotlin side). Same reflection path (and the same
/// ClassLoader resolution requirement) as the credential callbacks above;
/// the method has a matching consumer-rules.pro keep entry.
pub fn android_list_media_buckets() -> Result<Vec<String>, String> {
    let vm = unsafe { JavaVM::from_raw(android_context().vm().cast()) }
        .map_err(|e| format!("Failed to access Android JVM: {}", e))?;
    let mut env = vm
        .attach_current_thread()
        .map_err(|e| format!("Failed to attach current thread to Android JVM: {}", e))?;
    let context = env
        .new_local_ref(unsafe { JObject::from_raw(android_context().context().cast()) })
        .map_err(|e| map_android_jni_error(&mut env, e))?;

    let bridge_class = resolve_rrcloud_bridge_class(&mut env)?;
    let result = env
        .call_static_method(
            &bridge_class,
            "listMediaBuckets",
            "(Landroid/content/Context;)Ljava/lang/String;",
            &[(&context).into()],
        )
        .and_then(|v| v.l())
        .map_err(|e| map_android_jni_error(&mut env, e))?;
    if result.is_null() {
        return Ok(Vec::new());
    }
    let json: String = env
        .get_string(&JString::from(result))
        .map_err(|e| map_android_jni_error(&mut env, e))?
        .into();
    serde_json::from_str(&json).map_err(|e| format!("bad bucket list JSON: {e}"))
}

// ---------------------------------------------------------------------------
// §5.1 foreground/background handoff (P5 review round-1 major).
//
// The *opposite* JNI direction from everything else in this file: Kotlin
// calls INTO Rust here, rather than Rust calling a Kotlin `@JvmStatic`
// callback. `RrcloudPlugin`'s `onStop()`/`onResume()` overrides
// (`tauri-plugin-rrcloud/android/src/main/java/RrcloudPlugin.kt`) call
// these two native entry points directly on `RrcloudBridge` (declared
// there as plain `external fun releaseStateLock()` /
// `external fun reacquireStateLock()`, no `@JvmStatic` needed — a Kotlin
// `object`'s own `external fun`s already compile to static native methods,
// exactly like `runSyncCycle` already does) so the app-process
// `SyncManager` actually yields its redb lock while merely backgrounded,
// instead of holding it for the whole process lifetime and starving every
// `SyncCycleWorker`/`DcimScanWorker` window per ARCHITECTURE.md §5.1 (see
// `sync::manager::SyncManager::release_for_background`'s doc for the full
// rationale).
//
// These two are intentionally defined here, in the app crate, and not in
// `rrcloud_core::android::bridge`: the real `SyncManager` instance they
// must act on is an app-crate concept (`sync::global_manager()`) that
// `rrcloud-core` deliberately has no dependency on (see that module's own
// doc comment). Both link into the same `rapidraw_lib` cdylib either way,
// so the JNI symbol table ends up identical to if they lived in one file.
#[unsafe(no_mangle)]
pub extern "system" fn Java_com_plugin_rrcloud_RrcloudBridge_releaseStateLock(
    _env: jni::JNIEnv,
    _class: jni::objects::JClass,
) {
    if let Some(manager) = crate::sync::global_manager()
        && let Err(e) = manager.release_for_background()
    {
        log::warn!("rrcloud: release_for_background failed: {e}");
    }
}

#[unsafe(no_mangle)]
pub extern "system" fn Java_com_plugin_rrcloud_RrcloudBridge_reacquireStateLock(
    _env: jni::JNIEnv,
    _class: jni::objects::JClass,
) {
    if let Some(manager) = crate::sync::global_manager()
        && let Err(e) = manager.reacquire_after_foreground()
    {
        log::warn!("rrcloud: reacquire_after_foreground failed: {e}");
    }
}
