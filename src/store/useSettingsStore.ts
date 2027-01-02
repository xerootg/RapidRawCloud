import { create } from 'zustand';
import { invoke } from '@tauri-apps/api/core';
import { platform } from '@tauri-apps/plugin-os';
import { AppSettings } from '../types/settings';
import { SupportedTypes } from '../types/library';
import { Invokes } from '../types/invokes';
import { DEFAULT_THEME_ID } from '../utils/themes';
import {
  enqueueSettingsTask,
  setCommittedAppSettings,
  SettingsUpdater,
  stageSettingsUpdate,
  stampSettingsSnapshot,
  stripSearchCriteria,
} from '../utils/settingsQueue';

interface SettingsState {
  appSettings: AppSettings | null;
  theme: string;
  supportedTypes: SupportedTypes | null;
  osPlatform: string;

  // Actions
  initPlatform: () => void;
  setAppSettings: (settings: AppSettings | null) => void;
  setTheme: (theme: string) => void;
  setSupportedTypes: (types: SupportedTypes | null) => void;
  handleSettingsChange: (update: SettingsUpdater) => Promise<void>;
}

export const useSettingsStore = create<SettingsState>((set, get) => ({
  appSettings: null,
  theme: DEFAULT_THEME_ID,
  supportedTypes: null,
  osPlatform: '',

  initPlatform: () => {
    try {
      set({ osPlatform: platform() });
    } catch (_err) {
      set({ osPlatform: '' });
    }
  },

  setAppSettings: (settings) => {
    set({ appSettings: setCommittedAppSettings(stampSettingsSnapshot(settings)) });
  },

  setTheme: (theme) => set({ theme }),

  setSupportedTypes: (types) => set({ supportedTypes: types }),

  handleSettingsChange: async (update: SettingsUpdater) => {
    if (!update) {
      console.error('handleSettingsChange was called with null settings. Aborting save operation.');
      return;
    }

    const staged = stageSettingsUpdate(get().appSettings, update);
    if (!staged) return;

    if (staged.optimistic) {
      if (staged.optimistic.theme && staged.optimistic.theme !== get().theme) {
        set({ theme: staged.optimistic.theme });
      }
      set({ appSettings: staged.optimistic });
    }

    await enqueueSettingsTask(async () => {
      const nextCommitted = staged.computeNextCommitted();
      if (!nextCommitted) {
        const reconciled = staged.discardPending();
        if (reconciled) {
          set({ appSettings: reconciled });
        }
        return;
      }
      const settingsToSave = stripSearchCriteria(nextCommitted) as any;
      try {
        await invoke(Invokes.SaveSettings, { settings: settingsToSave });
        const reconciled = staged.markCommitted(nextCommitted);
        if (reconciled) {
          if (reconciled.theme && reconciled.theme !== get().theme) {
            set({ theme: reconciled.theme });
          }
          set({ appSettings: reconciled });
        }
      } catch (err) {
        console.error('Failed to save settings:', err);
        const reconciled = staged.retainAsUnsavedDraft();
        if (reconciled) {
          if (reconciled.theme && reconciled.theme !== get().theme) {
            set({ theme: reconciled.theme });
          }
          set({ appSettings: reconciled });
        }
      }
    });
  },
}));
