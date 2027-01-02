import { create } from 'zustand';
import { invoke } from '@tauri-apps/api/core';
import { platform } from '@tauri-apps/plugin-os';
import { AppSettings } from '../types/settings';
import { SupportedTypes } from '../types/library';
import { Invokes } from '../types/invokes';
import { DEFAULT_THEME_ID } from '../utils/themes';
import {
  computeSettingsPatch,
  enqueueSettingsTask,
  SettingsUpdater,
  stampSettingsSnapshot,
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
    set({ appSettings: stampSettingsSnapshot(settings) });
  },

  setTheme: (theme) => set({ theme }),

  setSupportedTypes: (types) => set({ supportedTypes: types }),

  handleSettingsChange: async (update: SettingsUpdater) => {
    if (!update) {
      console.error('handleSettingsChange was called with null settings. Aborting save operation.');
      return;
    }

    const applyPatch = computeSettingsPatch(get().appSettings, update);
    const optimistic = stampSettingsSnapshot(applyPatch(get().appSettings));
    if (optimistic) {
      if (optimistic.theme && optimistic.theme !== get().theme) {
        set({ theme: optimistic.theme });
      }
      set({ appSettings: optimistic });
    }

    await enqueueSettingsTask(async () => {
      const merged = stampSettingsSnapshot(applyPatch(get().appSettings));
      if (!merged) return;
      if (merged.theme && merged.theme !== get().theme) {
        set({ theme: merged.theme });
      }
      set({ appSettings: merged });
      const { searchCriteria: _searchCriteria, ...settingsToSave } = merged as any;
      try {
        await invoke(Invokes.SaveSettings, { settings: settingsToSave });
      } catch (err) {
        console.error('Failed to save settings:', err);
      }
    });
  },
}));
