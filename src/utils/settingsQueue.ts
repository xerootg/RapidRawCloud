import type { AppSettings } from '../types/settings';

export type SettingsUpdater =
  AppSettings | Partial<AppSettings> | ((latest: AppSettings) => AppSettings | Partial<AppSettings>);

const BASE_SNAPSHOT = Symbol('rrcloud.settingsBase');

type StampedSettings = AppSettings & {
  [BASE_SNAPSHOT]?: AppSettings;
};

interface PendingSettingsPatch {
  id: number;
  apply: (base: AppSettings) => AppSettings;
  initialFallback?: AppSettings;
}

export interface StagedSettingsUpdate {
  optimistic: AppSettings | null;
  computeNextCommitted: () => AppSettings | null;
  markCommitted: (saved: AppSettings) => AppSettings | null;
  retainAsUnsavedDraft: () => AppSettings | null;
  discardPending: () => AppSettings | null;
}

let settingsTaskChain: Promise<void> = Promise.resolve();
let committedSettings: AppSettings | null = null;
let unsavedPatches: PendingSettingsPatch[] = [];
let pendingPatches: PendingSettingsPatch[] = [];
let nextPatchId = 0;

const syncVersions = new WeakMap<object, number>();
let nextSyncVersion = 0;

/**
 * Stamps an `AppSettings` object published to Zustand with an enumerable Symbol
 * pointing to itself (`[BASE_SNAPSHOT] = stamped`). Object spread
 * (`{ ...appSettings, changedField }`) copies own enumerable Symbols onto the
 * derived object while `Object.keys` and `JSON.stringify` ignore Symbols, so
 * every full-snapshot caller automatically supplies its exact base snapshot
 * without guessing from historical values.
 */
export const stampSettingsSnapshot = (settings: AppSettings | null): AppSettings | null => {
  if (!settings) return null;
  if (settings.sync && typeof settings.sync === 'object' && !syncVersions.has(settings.sync)) {
    nextSyncVersion += 1;
    syncVersions.set(settings.sync, nextSyncVersion);
  }
  const existing = (settings as StampedSettings)[BASE_SNAPSHOT];
  if (existing === settings) {
    return settings;
  }
  const stamped = { ...settings } as StampedSettings;
  Object.defineProperty(stamped, BASE_SNAPSHOT, {
    value: stamped,
    enumerable: true,
    configurable: true,
    writable: true,
  });
  return stamped;
};

const isFullAppSettings = (value: AppSettings | Partial<AppSettings>): value is AppSettings =>
  typeof (value as AppSettings).theme === 'string' && Array.isArray((value as AppSettings).rootFolders);

const recomputeOptimisticSettings = (): AppSettings | null => {
  let acc: AppSettings | null = committedSettings;
  if (!acc) {
    const firstWithFallback =
      unsavedPatches.find((p) => p.initialFallback !== undefined) ??
      pendingPatches.find((p) => p.initialFallback !== undefined);
    if (!firstWithFallback?.initialFallback) {
      return null;
    }
    acc = firstWithFallback.initialFallback;
  }
  for (const patch of unsavedPatches) {
    acc = patch.apply(acc);
  }
  for (const patch of pendingPatches) {
    acc = patch.apply(acc);
  }
  return stampSettingsSnapshot(acc);
};

const removePendingPatch = (id: number): void => {
  pendingPatches = pendingPatches.filter((p) => p.id !== id);
};

/**
 * Replaces the last known disk-committed `AppSettings` snapshot (e.g. on initial
 * `LoadSettings`) while keeping any already-queued optimistic patches layered
 * on top.
 */
export const setCommittedAppSettings = (settings: AppSettings | null): AppSettings | null => {
  committedSettings = stampSettingsSnapshot(settings);
  unsavedPatches = [];
  if (!committedSettings) {
    pendingPatches = [];
    return null;
  }
  return recomputeOptimisticSettings();
};

/**
 * Returns the last snapshot confirmed on disk (without unpersisted optimistic
 * edits), used by `SyncSettingsSection` when persisting `sync` inside the
 * shared save queue.
 */
export const getCommittedAppSettings = (): AppSettings | null => committedSettings;

/**
 * Advances `committedSettings.sync` after a direct `SaveSettings` /
 * `SyncPairComplete` write succeeds, returning the recomputed optimistic
 * `AppSettings` with any newer queued UI edits preserved on top.
 */
export const commitSyncSettings = (nextSync: AppSettings['sync']): AppSettings | null => {
  if (!committedSettings) return null;
  committedSettings = stampSettingsSnapshot({ ...committedSettings, sync: nextSync });
  return recomputeOptimisticSettings();
};

/**
 * Serializes every `AppSettings` write (`useSettingsStore.handleSettingsChange`,
 * `SyncSettingsSection` saves, and `SyncPairComplete`) through a single shared
 * queue so concurrent settings updates apply patches onto the latest committed
 * disk state instead of overwriting each other in Zustand or on disk.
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
    [BASE_SNAPSHOT]?: unknown;
  };
  delete (settingsToSave as StampedSettings)[BASE_SNAPSHOT];
  return settingsToSave;
};

const buildDeltaApplicator = (
  changed: Partial<AppSettings>,
  deleted: Array<keyof AppSettings>,
  protectStaleSync: boolean,
): ((base: AppSettings) => AppSettings) => {
  const frozenChanged: Partial<AppSettings> = { ...changed };
  const frozenDeleted = [...deleted];
  return (latest: AppSettings): AppSettings => {
    const merged: AppSettings = { ...latest, ...frozenChanged };
    if (
      protectStaleSync &&
      'sync' in frozenChanged &&
      latest.sync &&
      frozenChanged.sync &&
      typeof latest.sync === 'object' &&
      typeof frozenChanged.sync === 'object'
    ) {
      const latestVer = syncVersions.get(latest.sync);
      const changedVer = syncVersions.get(frozenChanged.sync);
      if (latestVer !== undefined && changedVer !== undefined && changedVer < latestVer) {
        merged.sync = latest.sync;
      }
    }
    for (const key of frozenDeleted) {
      delete (merged as unknown as Record<string, unknown>)[key as string];
    }
    return merged;
  };
};

const diffSnapshots = (
  base: AppSettings,
  next: AppSettings,
): { changed: Partial<AppSettings>; deleted: Array<keyof AppSettings> } => {
  const changed: Partial<AppSettings> = {};
  const nextKeys = Object.keys(next) as Array<keyof AppSettings>;
  for (const key of nextKeys) {
    if (!Object.is(next[key], base[key])) {
      (changed as Record<keyof AppSettings, unknown>)[key] = next[key];
    }
  }
  const deleted = (Object.keys(base) as Array<keyof AppSettings>).filter((key) => !(key in next));
  return { changed, deleted };
};

/**
 * Evaluates `update` strictly ONCE against the current optimistic state to
 * freeze a deterministic key delta, appends that delta to `pendingPatches`, and
 * returns the recomputed optimistic state plus queue lifecycle hooks that keep
 * `committedSettings` (disk) separate from Zustand's optimistic projection.
 */
export const stageSettingsUpdate = (
  currentOptimistic: AppSettings | null,
  update: SettingsUpdater,
  explicitBase?: AppSettings | null,
): StagedSettingsUpdate | null => {
  const currentBase = currentOptimistic ?? committedSettings;
  let apply: (base: AppSettings) => AppSettings;
  let initialFallback: AppSettings | undefined;

  if (typeof update === 'function') {
    if (!currentBase) {
      return null;
    }
    const produced = update(currentBase);
    if (isFullAppSettings(produced)) {
      const { changed, deleted } = diffSnapshots(currentBase, produced);
      apply = buildDeltaApplicator(changed, deleted, false);
    } else {
      apply = buildDeltaApplicator(produced, [], false);
    }
  } else if (!isFullAppSettings(update)) {
    if (!currentBase) {
      return null;
    }
    apply = buildDeltaApplicator(update, [], false);
  } else {
    const stampedBase = (update as StampedSettings)[BASE_SNAPSHOT];
    const hasExactBase = Boolean(explicitBase) || Boolean(stampedBase && stampedBase !== update);
    const diffBase = explicitBase ?? (stampedBase && stampedBase !== update ? stampedBase : null) ?? currentBase;
    if (!diffBase) {
      initialFallback = update;
      apply = () => ({ ...update });
    } else {
      const { changed, deleted } = diffSnapshots(diffBase, update);
      apply = buildDeltaApplicator(changed, deleted, !hasExactBase);
    }
  }

  nextPatchId += 1;
  const id = nextPatchId;
  const entry: PendingSettingsPatch = { id, apply, initialFallback };
  pendingPatches = [...pendingPatches, entry];
  const optimistic = recomputeOptimisticSettings();

  let foldedUnsavedIds: Set<number> = new Set();

  return {
    optimistic,
    computeNextCommitted: () => {
      foldedUnsavedIds = new Set(unsavedPatches.map((p) => p.id));
      let acc: AppSettings | null = committedSettings;
      if (!acc) {
        const firstWithFallback =
          unsavedPatches.find((p) => p.initialFallback !== undefined) ?? (entry.initialFallback ? entry : undefined);
        if (!firstWithFallback?.initialFallback) {
          return null;
        }
        acc = firstWithFallback.initialFallback;
      }
      for (const patch of unsavedPatches) {
        acc = patch.apply(acc);
      }
      acc = entry.apply(acc);
      return stampSettingsSnapshot(acc);
    },
    markCommitted: (saved: AppSettings) => {
      committedSettings = stampSettingsSnapshot(saved);
      if (foldedUnsavedIds.size > 0) {
        unsavedPatches = unsavedPatches.filter((p) => !foldedUnsavedIds.has(p.id));
      }
      removePendingPatch(id);
      return recomputeOptimisticSettings();
    },
    retainAsUnsavedDraft: () => {
      removePendingPatch(id);
      unsavedPatches = [...unsavedPatches, entry];
      return recomputeOptimisticSettings();
    },
    discardPending: () => {
      removePendingPatch(id);
      return recomputeOptimisticSettings();
    },
  };
};
