import { AppSettings } from '../types/settings';

export type SettingsUpdater =
  AppSettings | Partial<AppSettings> | ((latest: AppSettings) => AppSettings | Partial<AppSettings>);

let settingsTaskChain: Promise<void> = Promise.resolve();
const MAX_SNAPSHOT_HISTORY = 64;
const snapshotHistory: AppSettings[] = [];
const syncVersions = new WeakMap<object, number>();
let nextSyncVersion = 0;

/**
 * Records an `AppSettings` snapshot published to Zustand so callers that still
 * pass `{ ...capturedSettings, changedKey }` after an await diff against the
 * snapshot they captured rather than overwriting fields updated in between.
 */
export const recordSettingsSnapshot = (settings: AppSettings | null): void => {
  if (!settings) return;
  if (settings.sync && typeof settings.sync === 'object' && !syncVersions.has(settings.sync)) {
    nextSyncVersion += 1;
    syncVersions.set(settings.sync, nextSyncVersion);
  }
  const existingIdx = snapshotHistory.indexOf(settings);
  if (existingIdx !== -1) {
    snapshotHistory.splice(existingIdx, 1);
  }
  snapshotHistory.push(settings);
  if (snapshotHistory.length > MAX_SNAPSHOT_HISTORY) {
    snapshotHistory.shift();
  }
};

const countDiffs = (a: AppSettings, b: AppSettings): number => {
  let diffs = 0;
  const keys = new Set([...Object.keys(a), ...Object.keys(b)]) as Set<keyof AppSettings>;
  for (const key of keys) {
    if (!Object.is(a[key], b[key])) {
      diffs += 1;
    }
  }
  return diffs;
};

const resolveBaseSnapshot = (current: AppSettings | null, next: AppSettings): AppSettings | null => {
  let best = current;
  let bestDiffs = current ? countDiffs(current, next) : Number.POSITIVE_INFINITY;
  for (let i = snapshotHistory.length - 1; i >= 0; i -= 1) {
    const candidate = snapshotHistory[i];
    const diffs = countDiffs(candidate, next);
    if (diffs < bestDiffs) {
      best = candidate;
      bestDiffs = diffs;
      if (bestDiffs <= 1) break;
    }
  }
  return best;
};

const isFullAppSettings = (value: AppSettings | Partial<AppSettings>): value is AppSettings =>
  typeof (value as AppSettings).theme === 'string' && Array.isArray((value as AppSettings).rootFolders);

/**
 * Serializes every `AppSettings` write (`useSettingsStore.handleSettingsChange`,
 * `SyncSettingsSection` saves, and `SyncPairComplete`) through a single shared
 * queue so concurrent settings updates apply patches onto the latest state
 * instead of overwriting each other in Zustand or on disk.
 */
export const enqueueSettingsTask = <T>(task: () => Promise<T>): Promise<T> => {
  const run = settingsTaskChain.then(task, task);
  settingsTaskChain = run.then(
    () => undefined,
    () => undefined,
  );
  return run;
};

export const stripSearchCriteria = (settings: AppSettings): Omit<AppSettings, 'searchCriteria'> => {
  const { searchCriteria: _searchCriteria, ...settingsToSave } = settings as AppSettings & {
    searchCriteria?: unknown;
  };
  return settingsToSave;
};

export const computeSettingsPatch = (
  current: AppSettings | null,
  update: SettingsUpdater,
): ((latest: AppSettings | null) => AppSettings | null) => {
  if (typeof update === 'function') {
    return (latest) => {
      const target = latest ?? current;
      if (!target) return null;
      const produced = update(target);
      return isFullAppSettings(produced) ? produced : { ...target, ...produced };
    };
  }

  if (!isFullAppSettings(update)) {
    return (latest) => {
      const target = latest ?? current;
      if (!target) return null;
      return { ...target, ...update };
    };
  }

  const base = resolveBaseSnapshot(current, update);
  if (!base) {
    return () => update;
  }

  const changed: Partial<AppSettings> = {};
  const nextKeys = Object.keys(update) as Array<keyof AppSettings>;
  for (const key of nextKeys) {
    if (!Object.is(update[key], base[key])) {
      (changed as Record<keyof AppSettings, unknown>)[key] = update[key];
    }
  }
  const deleted = (Object.keys(base) as Array<keyof AppSettings>).filter((key) => !(key in update));

  return (latest) => {
    if (!latest) {
      return update;
    }
    const merged: AppSettings = { ...latest, ...changed };
    // Never regress `sync` to an older published `SyncSettings` object if a
    // stale full snapshot slipped past base detection.
    if (
      'sync' in changed &&
      latest.sync &&
      changed.sync &&
      typeof latest.sync === 'object' &&
      typeof changed.sync === 'object'
    ) {
      const latestVer = syncVersions.get(latest.sync);
      const changedVer = syncVersions.get(changed.sync);
      if (latestVer !== undefined && changedVer !== undefined && changedVer < latestVer) {
        merged.sync = latest.sync;
      }
    }
    for (const key of deleted) {
      delete (merged as unknown as Record<string, unknown>)[key as string];
    }
    return merged;
  };
};
