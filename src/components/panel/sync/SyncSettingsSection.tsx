import { useEffect, useRef, useState } from 'react';
import DockSection from './DockSection';
import { useIsAndroid } from '../../../hooks/useOsPlatform';
import { invoke } from '@tauri-apps/api/core';
import { listen } from '@tauri-apps/api/event';
import { useSettingsStore } from '../../../store/useSettingsStore';
import { useSyncStore } from '../../../store/useSyncStore';
import { useSyncActions } from '../../../hooks/useSyncActions';
import { Invokes } from '../../../types/invokes';
import { SyncSettings } from '../../../types/sync';
import {
  commitSyncSettings,
  enqueueSettingsTask,
  getCommittedAppSettings,
  setCommittedAppSettings,
  stripSearchCriteria,
} from '../../../utils/settingsQueue';
import DeviceManagementPanel from './DeviceManagementPanel';
import RecentlyDeletedView from './RecentlyDeletedView';
import DiagnosticsSection from './DiagnosticsSection';

const DEFAULT_SYNC: SyncSettings = {
  enabled: false,
  endpoint: '',
  bucket: '',
  region: '',
  forcePathStyle: true,
  uploadRequiresUnmetered: false,
  uploadRequiresCharging: false,
  cacheSizeGb: 8,
  previewBudgetGb: 10,
  previewPrefetchMonths: 12,
  autoWatchDcim: false,
  watchedMediaBuckets: [],
  workerBackfill: false,
  lowMemoryMode: null,
};

/**
 * The "Sync" settings category (ARCHITECTURE.md §3.6/§3.8). Endpoint / bucket /
 * region / enable, the cache + preview budgets, DCIM watch + watched buckets,
 * worker backfill, and a credentials entry that calls `sync_set_credentials`
 * and only ever shows `credentialsConfigured` (the secret is never read back).
 * Also hosts the device-management panel and the Recently Deleted view.
 */
export default function SyncSettingsSection() {
  const appSettings = useSettingsStore((s) => s.appSettings);
  const status = useSyncStore((s) => s.status);
  const { refreshStatus, configure, setCredentials } = useSyncActions();

  const [form, setForm] = useState<SyncSettings>(appSettings?.sync ?? DEFAULT_SYNC);
  const [lowMemError, setLowMemError] = useState('');
  const [reconfigError, setReconfigError] = useState('');
  const [savingSettings, setSavingSettings] = useState(false);
  const [accessKey, setAccessKey] = useState('');
  const [secretKey, setSecretKey] = useState('');
  const [savingCreds, setSavingCreds] = useState(false);
  const [pairUrl, setPairUrl] = useState('');
  const [pickerOpen, setPickerOpen] = useState(false);
  const [pickerBuckets, setPickerBuckets] = useState<string[] | null>(null);
  const [pickerManual, setPickerManual] = useState('');
  const [pairState, setPairState] = useState<'idle' | 'waiting' | 'applying' | 'done' | 'error'>('idle');
  const [pairMessage, setPairMessage] = useState('');
  const ignoreSyncRef = useRef<SyncSettings | null>(null);
  const formRef = useRef<SyncSettings>(form);
  const pendingSavesRef = useRef(0);

  const updateForm = (updater: SyncSettings | ((prev: SyncSettings) => SyncSettings)) => {
    setForm((prev) => {
      const next = typeof updater === 'function' ? updater(prev) : updater;
      formRef.current = next;
      return next;
    });
  };

  const enqueueSave = (work: () => Promise<void>) => {
    pendingSavesRef.current += 1;
    setSavingSettings(true);
    return enqueueSettingsTask(work).finally(() => {
      pendingSavesRef.current -= 1;
      if (pendingSavesRef.current === 0) {
        setSavingSettings(false);
      }
    });
  };

  const publishReconciledSync = (nextSync: SyncSettings) => {
    const fallback = useSettingsStore.getState().appSettings;
    const reconciled =
      commitSyncSettings(nextSync) ?? (fallback ? setCommittedAppSettings({ ...fallback, sync: nextSync }) : null);
    if (reconciled) {
      ignoreSyncRef.current = reconciled.sync ?? nextSync;
      const prevTheme = useSettingsStore.getState().theme;
      useSettingsStore.setState({
        appSettings: reconciled,
        ...(reconciled.theme && reconciled.theme !== prevTheme ? { theme: reconciled.theme } : {}),
      });
    }
  };

  const persistSyncSettings = async (nextSync: SyncSettings) => {
    const diskBase = getCommittedAppSettings() ?? useSettingsStore.getState().appSettings;
    if (!diskBase) return;
    const nextDiskSettings = { ...diskBase, sync: nextSync };
    await invoke(Invokes.SaveSettings, { settings: stripSearchCriteria(nextDiskSettings) });
    publishReconciledSync(nextSync);
  };

  useEffect(() => {
    void refreshStatus();
  }, [refreshStatus]);

  // "Pair with cloud" (docs/CLOUD_SETUP.md §6): the Rust side forwards the
  // rapidraw://auth-callback deep link as this event; completing it fetches
  // and applies the whole sync config + credentials.
  useEffect(() => {
    const un = listen<string>('rrcloud-pair-callback', async (event) => {
      await enqueueSave(async () => {
        setPairState('applying');
        setPairMessage('Finishing sign-in…');
        try {
          const outcome = await invoke<{ sync: SyncSettings; reconfigureError?: string | null }>(
            Invokes.SyncPairComplete,
            {
              callbackUrl: event.payload,
            },
          );
          updateForm(outcome.sync);
          publishReconciledSync(outcome.sync);
          await refreshStatus();
          if (outcome.reconfigureError) {
            setPairState('error');
            setPairMessage(`Paired and saved settings, but engine reconfiguration failed: ${outcome.reconfigureError}`);
          } else {
            setReconfigError('');
            setPairState('done');
            setPairMessage('Paired! Cloud sync is configured.');
          }
        } catch (err) {
          setPairState('error');
          setPairMessage(String(err));
        }
      });
    });
    return () => {
      void un.then((f) => f());
    };
  }, [refreshStatus]);

  const beginPair = async () => {
    setPairState('waiting');
    setPairMessage('Opening your browser to sign in…');
    try {
      await invoke<string>(Invokes.SyncPairBegin, { discoveryUrl: pairUrl });
      setPairMessage('Finish signing in — this screen updates automatically.');
    } catch (err) {
      setPairState('error');
      setPairMessage(String(err));
    }
  };

  useEffect(() => {
    if (appSettings?.sync) {
      if (ignoreSyncRef.current === appSettings.sync) {
        ignoreSyncRef.current = null;
        return;
      }
      updateForm(appSettings.sync);
    }
  }, [appSettings?.sync]);

  const patch = (next: Partial<SyncSettings>) => updateForm((f) => ({ ...f, ...next }));

  const sameSyncConfigIgnoringLowMem = (a: SyncSettings, b: SyncSettings): boolean =>
    a.enabled === b.enabled &&
    a.endpoint === b.endpoint &&
    a.bucket === b.bucket &&
    a.region === b.region &&
    a.forcePathStyle === b.forcePathStyle &&
    a.uploadRequiresUnmetered === b.uploadRequiresUnmetered &&
    a.uploadRequiresCharging === b.uploadRequiresCharging &&
    a.cacheSizeGb === b.cacheSizeGb &&
    a.previewBudgetGb === b.previewBudgetGb &&
    a.previewPrefetchMonths === b.previewPrefetchMonths &&
    a.autoWatchDcim === b.autoWatchDcim &&
    a.workerBackfill === b.workerBackfill &&
    a.watchedMediaBuckets.length === b.watchedMediaBuckets.length &&
    a.watchedMediaBuckets.every((bucket, idx) => bucket === b.watchedMediaBuckets[idx]);

  const persist = () => {
    const submitted = { ...formRef.current };
    const submittedBase = (getCommittedAppSettings() ?? useSettingsStore.getState().appSettings)?.sync ?? DEFAULT_SYNC;
    return enqueueSave(async () => {
      setReconfigError('');
      const committedSync = (getCommittedAppSettings() ?? useSettingsStore.getState().appSettings)?.sync;
      const latestBase = committedSync ?? DEFAULT_SYNC;
      if (!sameSyncConfigIgnoringLowMem(submittedBase, latestBase)) {
        updateForm(latestBase);
        setReconfigError(
          'Sync settings changed while this save was queued (for example from pairing); review the updated values before saving again.',
        );
        return;
      }
      const snapshot: SyncSettings =
        committedSync && 'lowMemoryMode' in committedSync
          ? { ...submitted, lowMemoryMode: committedSync.lowMemoryMode }
          : submitted;
      try {
        await persistSyncSettings(snapshot);
      } catch (err) {
        setReconfigError(`Failed to save sync settings: ${String(err)}`);
        return;
      }
      try {
        await configure(snapshot);
      } catch (err) {
        await refreshStatus();
        setReconfigError(`Settings saved, but engine reconfiguration failed: ${String(err)}`);
        return;
      }
      await refreshStatus();
    });
  };

  const saveCreds = async () => {
    setSavingCreds(true);
    try {
      await setCredentials(accessKey, secretKey);
      setAccessKey('');
      setSecretKey('');
      await refreshStatus();
    } finally {
      setSavingCreds(false);
    }
  };

  // Per-device DCIM watch list (user decision 2026-10-07: device-local,
  // folder picker — never a synced comma string). "Add folder" lists the
  // device's actual MediaStore buckets via sync_list_media_buckets.
  const openPicker = async () => {
    setPickerOpen(true);
    setPickerBuckets(null);
    try {
      const buckets = await invoke<string[]>(Invokes.SyncListMediaBuckets);
      setPickerBuckets(buckets);
    } catch {
      setPickerBuckets([]);
    }
  };

  const addWatched = (name: string) => {
    const n = name.trim();
    if (!n) return;
    updateForm((f) =>
      f.watchedMediaBuckets.includes(n) ? f : { ...f, watchedMediaBuckets: [...f.watchedMediaBuckets, n] },
    );
    setPickerOpen(false);
    setPickerManual('');
  };

  const removeWatched = (name: string) => {
    updateForm((f) => ({
      ...f,
      watchedMediaBuckets: f.watchedMediaBuckets.filter((b) => b !== name),
    }));
  };

  const credsConfigured = status?.credentialsConfigured ?? false;
  const isAndroid = useIsAndroid();
  const autoDetectedLabel = status?.lowMemoryAutoDetected
    ? 'Auto (Active on this device)'
    : 'Auto (Off on this device)';
  const lowMemSelectValue = form.lowMemoryMode === true ? 'on' : form.lowMemoryMode === false ? 'off' : 'auto';

  const onLowMemoryChange = (raw: string) => {
    const lowMemoryMode = raw === 'on' ? true : raw === 'off' ? false : null;
    setLowMemError('');
    return enqueueSave(async () => {
      const latest = getCommittedAppSettings() ?? useSettingsStore.getState().appSettings;
      if (!latest) {
        updateForm((f) => ({ ...f, lowMemoryMode }));
        return;
      }
      const nextSavedSync: SyncSettings = { ...(latest.sync ?? DEFAULT_SYNC), lowMemoryMode };
      try {
        await persistSyncSettings(nextSavedSync);
        updateForm((f) => ({ ...f, lowMemoryMode }));
        await refreshStatus();
      } catch (err) {
        setLowMemError(String(err));
      }
    });
  };

  return (
    <div className="flex flex-col gap-6">
      <section className="flex flex-col gap-2">
        <div className="flex items-center justify-between gap-3">
          <h3 className="text-text-primary font-medium">Low-memory / Chromebook mode</h3>
          <select
            aria-label="Low-memory / Chromebook mode"
            value={lowMemSelectValue}
            disabled={savingSettings}
            onChange={(e) => void onLowMemoryChange(e.target.value)}
            className="px-2 py-1 rounded-md bg-bg-primary border border-border-color/40 text-text-primary text-sm disabled:opacity-50"
          >
            <option value="auto">{autoDetectedLabel}</option>
            <option value="on">On</option>
            <option value="off">Off</option>
          </select>
        </div>
        {lowMemError && <p className="text-red-400 text-xs">Failed to save Low-RAM setting: {lowMemError}</p>}
        <p className="text-text-secondary text-sm">
          Edits 2560 px smart previews instead of full RAWs, disables background neighbor preloading, caps
          CPU/GPU/WebKit caches, and releases editor memory when returning to the library. Exports still render from
          full originals.
        </p>
      </section>

      <section className="flex flex-col gap-3">
        <h3 className="text-text-primary font-medium">Pair with cloud</h3>
        <p className="text-text-secondary text-sm">
          Have a pairing service? Enter its URL and sign in — endpoint, bucket, and credentials are configured for you.
        </p>
        <Field label="Pairing service URL" value={pairUrl} onChange={setPairUrl} placeholder="rrc.example.com" />
        <button
          className="self-start px-3 py-1.5 rounded-md bg-accent text-button-text disabled:opacity-50"
          disabled={!pairUrl || pairState === 'waiting' || pairState === 'applying'}
          onClick={() => void beginPair()}
        >
          Pair with cloud
        </button>
        {pairMessage && (
          <p
            className={`text-sm ${
              pairState === 'error' ? 'text-red-400' : pairState === 'done' ? 'text-green-400' : 'text-text-secondary'
            }`}
          >
            {pairMessage}
          </p>
        )}
      </section>

      {isAndroid && <DockSection />}

      <section className="flex flex-col gap-3">
        <h3 className="text-text-primary font-medium">Cloud Sync</h3>
        <label className="flex items-center justify-between">
          <span className="text-text-secondary">Enable sync</span>
          <input type="checkbox" checked={form.enabled} onChange={(e) => patch({ enabled: e.target.checked })} />
        </label>
        <Field
          label="Endpoint"
          value={form.endpoint}
          onChange={(v) => patch({ endpoint: v })}
          placeholder="https://garage.example"
        />
        <Field label="Bucket" value={form.bucket} onChange={(v) => patch({ bucket: v })} />
        <Field label="Region" value={form.region} onChange={(v) => patch({ region: v })} placeholder="garage" />
        <NumField label="Cache budget (GB)" value={form.cacheSizeGb} onChange={(v) => patch({ cacheSizeGb: v })} />
        <NumField
          label="Preview budget (GB)"
          value={form.previewBudgetGb}
          onChange={(v) => patch({ previewBudgetGb: v })}
        />
        <label className="flex items-center justify-between">
          <span className="text-text-secondary">Auto-watch DCIM</span>
          <input
            type="checkbox"
            checked={form.autoWatchDcim}
            onChange={(e) => patch({ autoWatchDcim: e.target.checked })}
          />
        </label>
        <div className="flex flex-col gap-1">
          <span className="text-text-secondary text-sm">Watched camera-roll folders (this device)</span>
          {form.watchedMediaBuckets.length === 0 && (
            <p className="text-text-secondary text-xs">None — new photos are not auto-imported.</p>
          )}
          {form.watchedMediaBuckets.map((b) => (
            <div
              key={b}
              className="flex items-center justify-between px-2 py-1 rounded-md bg-bg-primary border border-border-color/40"
            >
              <span className="text-text-primary text-sm">{b}</span>
              <button
                className="text-text-secondary hover:text-red-400 px-2"
                onClick={() => removeWatched(b)}
                aria-label={`Stop watching ${b}`}
              >
                ✕
              </button>
            </div>
          ))}
          <button
            className="self-start px-3 py-1 rounded-md bg-surface border border-border-color/40 text-text-primary text-sm"
            onClick={() => void openPicker()}
          >
            Add folder…
          </button>
          {pickerOpen && (
            <div className="flex flex-col gap-1 mt-1 p-2 rounded-md bg-bg-primary border border-border-color/40">
              <span className="text-text-secondary text-xs">
                {pickerBuckets === null ? 'Loading folders…' : 'Folders with photos on this device:'}
              </span>
              {(pickerBuckets ?? [])
                .filter((b) => !form.watchedMediaBuckets.includes(b))
                .map((b) => (
                  <button
                    key={b}
                    className="text-left px-2 py-1 rounded hover:bg-surface text-text-primary text-sm"
                    onClick={() => addWatched(b)}
                  >
                    {b}
                  </button>
                ))}
              {pickerBuckets !== null &&
                pickerBuckets.filter((b) => !form.watchedMediaBuckets.includes(b)).length === 0 && (
                  <p className="text-text-secondary text-xs">No other folders found.</p>
                )}
              <div className="flex gap-2 items-center mt-1">
                <input
                  type="text"
                  value={pickerManual}
                  placeholder="Folder name…"
                  onChange={(e) => setPickerManual(e.target.value)}
                  className="flex-1 px-2 py-1 rounded-md bg-surface border border-border-color/40 text-text-primary text-sm"
                />
                <button
                  className="px-2 py-1 rounded-md bg-accent text-button-text text-sm disabled:opacity-50"
                  disabled={!pickerManual.trim()}
                  onClick={() => addWatched(pickerManual)}
                >
                  Add
                </button>
                <button
                  className="px-2 py-1 rounded-md bg-surface border border-border-color/40 text-text-secondary text-sm"
                  onClick={() => {
                    setPickerOpen(false);
                    setPickerManual('');
                  }}
                >
                  Cancel
                </button>
              </div>
            </div>
          )}
        </div>
        <label className="flex items-center justify-between">
          <span className="text-text-secondary">Worker backfill (this device)</span>
          <input
            type="checkbox"
            checked={form.workerBackfill}
            onChange={(e) => patch({ workerBackfill: e.target.checked })}
          />
        </label>
        <button
          className="self-start px-3 py-1.5 rounded-md bg-accent text-button-text disabled:opacity-50"
          disabled={savingSettings}
          onClick={() => void persist()}
        >
          Save & reconfigure
        </button>
        {reconfigError && <p className="text-red-400 text-xs">{reconfigError}</p>}
      </section>

      <section className="flex flex-col gap-3">
        <h3 className="text-text-primary font-medium">Credentials</h3>
        <p className="text-text-secondary text-sm">
          {credsConfigured ? 'Credentials are configured (stored locally, never shown).' : 'No credentials configured.'}
        </p>
        <Field label="Access key" value={accessKey} onChange={setAccessKey} />
        <Field label="Secret key" value={secretKey} onChange={setSecretKey} type="password" />
        <button
          className="self-start px-3 py-1.5 rounded-md bg-surface border border-border-color/40 text-text-primary disabled:opacity-50"
          disabled={savingCreds || !accessKey || !secretKey}
          onClick={() => void saveCreds()}
        >
          Save credentials
        </button>
      </section>

      <DeviceManagementPanel />
      <RecentlyDeletedView />
      <DiagnosticsSection />
    </div>
  );
}

function Field({
  label,
  value,
  onChange,
  placeholder,
  type = 'text',
}: {
  label: string;
  value: string;
  onChange: (v: string) => void;
  placeholder?: string;
  type?: string;
}) {
  return (
    <label className="flex flex-col gap-1">
      <span className="text-text-secondary text-sm">{label}</span>
      <input
        type={type}
        value={value}
        placeholder={placeholder}
        onChange={(e) => onChange(e.target.value)}
        className="px-2 py-1 rounded-md bg-bg-primary border border-border-color/40 text-text-primary"
      />
    </label>
  );
}

function NumField({ label, value, onChange }: { label: string; value: number; onChange: (v: number) => void }) {
  return (
    <label className="flex items-center justify-between gap-2">
      <span className="text-text-secondary text-sm">{label}</span>
      <input
        type="number"
        value={value}
        min={0}
        onChange={(e) => onChange(Number(e.target.value) || 0)}
        className="w-24 px-2 py-1 rounded-md bg-bg-primary border border-border-color/40 text-text-primary"
      />
    </label>
  );
}
