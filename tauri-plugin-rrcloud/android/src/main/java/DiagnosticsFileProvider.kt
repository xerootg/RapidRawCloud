package com.plugin.rrcloud

import androidx.core.content.FileProvider

/**
 * The "Share diagnostics" provider (RrcloudPlugin.shareFile). A subclass, not
 * `androidx.core.content.FileProvider` itself, because the app manifest
 * (`src-tauri/gen/android`) already declares that class with its own
 * authority; two `<provider>` entries for one class name collide in the
 * manifest merger.
 */
class DiagnosticsFileProvider : FileProvider()
