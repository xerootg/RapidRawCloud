import { AppSettings } from '../types/settings';

export type SettingsUpdater =
  AppSettings | Partial<AppSettings> | ((latest: AppSettings) => AppSettings | Partial<AppSettings>);

const BASE_SNAPSHOT = Symbol('rrcloud.settingsBase');

type StampedSettings = AppSettings & {
  [BASE_SNAPSHOT]?: AppSettings;
};

let settingsTaskChain: Promise<void> = Promise.resolve();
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
    [BASE_SNAPSHOT]?: unknown;
  };
  delete (settingsToSave as StampedSettings)[BASE_SNAPSHOT];
  return settingsToSave;
};

export const computeSettingsPatch = (
  current: AppSettings | null,
  update: SettingsUpdater,
  explicitBase?: AppSettings | null,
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

  const stampedBase = (update as StampedSettings)[BASE_SNAPSHOT];
  const base = explicitBase ?? (stampedBase && stampedBase !== update ? stampedBase : null) ?? current;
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
