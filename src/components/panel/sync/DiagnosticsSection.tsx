import { useState } from 'react';
import { invoke } from '@tauri-apps/api/core';
import { toast } from 'react-toastify';
import { Invokes } from '../../../types/invokes';

interface DiagnosticsResult {
  path: string;
  shared: boolean;
}

/**
 * "Share diagnostics" (`src-tauri/src/sync/diagnostics.rs`): writes one redacted text file — app log tail, sync
 * status and, on Android, this app's own logcat — then opens the share sheet (Android) or reveals the file (desktop).
 */
export default function DiagnosticsSection() {
  const [busy, setBusy] = useState(false);

  const share = async () => {
    setBusy(true);
    try {
      const result = await invoke<DiagnosticsResult>('sync_diagnostics_share');
      if (!result.shared) await invoke(Invokes.ShowInFinder, { path: result.path });
    } catch (e) {
      toast.error(`Could not create diagnostics: ${e}`);
    } finally {
      setBusy(false);
    }
  };

  return (
    <section className="flex flex-col gap-3">
      <h3 className="text-text-primary font-medium">Diagnostics</h3>
      <p className="text-text-secondary text-sm">
        Bundles the app log, sync status and (on Android) this app&apos;s system log into one text file for bug reports.
        Keys, tokens and signed URLs are removed first.
      </p>
      <button
        className="self-start px-3 py-1.5 rounded-md bg-surface border border-border-color/40 disabled:opacity-50"
        disabled={busy}
        onClick={() => void share()}
      >
        {busy ? 'Collecting…' : 'Share diagnostics'}
      </button>
    </section>
  );
}
