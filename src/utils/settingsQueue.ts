import { AppSettings } from '../types/settings';

let settingsTaskChain: Promise<void> = Promise.resolve();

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
  base: AppSettings | null,
  next: AppSettings,
): ((latest: AppSettings | null) => AppSettings) => {
  if (!base) {
    return () => next;
  }
  const changed: Partial<AppSettings> = {};
  const nextKeys = Object.keys(next) as Array<keyof AppSettings>;
  for (const key of nextKeys) {
    if (next[key] !== base[key]) {
      (changed as Record<keyof AppSettings, unknown>)[key] = next[key];
    }
  }
  const deleted = (Object.keys(base) as Array<keyof AppSettings>).filter((key) => !(key in next));
  return (latest) => {
    if (!latest) {
      return next;
    }
    const merged: AppSettings = { ...latest, ...changed };
    for (const key of deleted) {
      delete (merged as unknown as Record<string, unknown>)[key as string];
    }
    return merged;
  };
};
