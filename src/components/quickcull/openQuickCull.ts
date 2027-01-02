import { invoke } from '@tauri-apps/api/core';
import { useLibraryStore } from '../../store/useLibraryStore';
import { useQuickCullStore } from '../../store/useQuickCullStore';
import { CullBurst, QuickCullInvokes, isUndecided } from '../../types/quickCull';
import { Overrides, TimelineEntry, adoptLateGroups, newestFirst, parseOverrides } from './burstQueue';

/**
 * Opening Quick Cull: snapshot the library view into a timeline, ask the backend for bursts (briefly), load the
 * grouping corrections remembered on this device, and hand all three to the store.
 */

/**
 * The one localStorage key Quick Cull owns: `{ v: 1, marks: Overrides, hintSeen: boolean }`. Device-local on
 * purpose, like `useLibraryLayoutStore`: grouping corrections are a view preference, not photo metadata, so they
 * write nothing to sidecars and do not sync.
 */
const PREFS_KEY = 'rrcloud.quickCull.v1';

/** How long opening waits for burst detection before going ahead with single photos only. */
const BURST_WAIT_MS = 1500;

interface Prefs {
  overrides: Overrides;
  hintSeen: boolean;
}

/** Missing, corrupt or foreign data reads as "no corrections, hint not seen". */
export const loadPrefs = (): Prefs => {
  try {
    const raw: unknown = JSON.parse(localStorage.getItem(PREFS_KEY) ?? 'null');
    const o = typeof raw === 'object' && raw !== null ? (raw as { marks?: unknown; hintSeen?: unknown }) : {};
    return { overrides: parseOverrides(o.marks), hintSeen: o.hintSeen === true };
  } catch {
    return { overrides: {}, hintSeen: false };
  }
};

const savePrefs = (prefs: Prefs) => {
  try {
    localStorage.setItem(PREFS_KEY, JSON.stringify({ v: 1, marks: prefs.overrides, hintSeen: prefs.hintSeen }));
  } catch (e) {
    // Storage full or disabled: the correction still holds for this session.
    console.warn('quick cull: could not remember grouping corrections:', e);
  }
};

export const saveOverrides = (overrides: Overrides) => savePrefs({ ...loadPrefs(), overrides });
export const markHintSeen = () => savePrefs({ ...loadPrefs(), hintSeen: true });

/**
 * Burst detection is a nicety, never a gate: a failure, or an answer slower than `BURST_WAIT_MS`, opens Quick Cull
 * with single photos only. Logged, no toast. On a slow answer `late` is the call still running: the first open on a
 * large library is expected to overrun, and its answer is used for the cards not yet reached (see `openQuickCull`).
 */
const detectBursts = async (paths: string[]): Promise<{ groups: CullBurst[]; late: Promise<CullBurst[]> | null }> => {
  if (paths.length < 2) return { groups: [], late: null };
  let timer = 0;
  const timeout = new Promise<'timeout'>((resolve) => {
    timer = window.setTimeout(() => resolve('timeout'), BURST_WAIT_MS);
  });
  const call = invoke<CullBurst[]>(QuickCullInvokes.Bursts, { paths }).then((r) => (Array.isArray(r) ? r : []));
  try {
    const result = await Promise.race([call, timeout]);
    if (result === 'timeout') {
      console.warn(`quick cull: burst detection took over ${BURST_WAIT_MS} ms; opening with single photos`);
      return { groups: [], late: call };
    }
    return { groups: result, late: null };
  } catch (e) {
    console.warn('quick cull: burst detection failed; opening with single photos:', e);
    return { groups: [], late: null };
  } finally {
    window.clearTimeout(timer);
  }
};

export async function openQuickCull() {
  const candidates = useLibraryStore
    .getState()
    .imageList.filter((i) => !i.is_video)
    .map((i) => i.path);
  const { groups: autoGroups, late } = await detectBursts(candidates);

  // Read the library again: it may have changed while detection ran.
  const { imageList, imageRatings } = useLibraryStore.getState();
  const timeline: TimelineEntry[] = [...imageList]
    .sort(newestFirst)
    .map((i) => ({ path: i.path, undecided: isUndecided(imageRatings[i.path] || 0, i.flag ?? null) }));
  useQuickCullStore.getState().open(timeline, autoGroups, loadPrefs().overrides);

  // The slow answer, when it lands: regroup the cards still ahead, if this same session is still open. The card on
  // screen and everything behind it are left alone, so nothing moves under the user's thumb.
  late
    ?.then((groups) => {
      const s = useQuickCullStore.getState();
      if (s.isOpen && s.timeline === timeline && groups.length > 0) s.set(adoptLateGroups(s, groups));
    })
    .catch((e) => console.warn('quick cull: burst detection failed:', e));
}
