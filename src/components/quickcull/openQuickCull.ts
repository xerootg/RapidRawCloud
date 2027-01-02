import { invoke } from '@tauri-apps/api/core';
import { useLibraryStore } from '../../store/useLibraryStore';
import { useQuickCullStore } from '../../store/useQuickCullStore';
import { CullBurst, QuickCullInvokes, isUndecided } from '../../types/quickCull';
import {
  MAX_BURST_REQUEST,
  Overrides,
  TimelineEntry,
  adoptLateGroups,
  mergeBurstAnswers,
  newestFirst,
  parseOverrides,
  partitionBurstRequests,
} from './burstQueue';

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
 * Every burst in `paths`, asked for in as many `cull_bursts` calls as the backend's per-call cap needs (one, for
 * all but very large libraries), one after the other so a phone is not asked to hash several folders at once. A
 * call that fails costs only its own photos their burst cards.
 */
const requestBursts = async (paths: string[], modified: (path: string) => number): Promise<CullBurst[]> => {
  const answers: CullBurst[][] = [];
  for (const request of partitionBurstRequests(paths, MAX_BURST_REQUEST, modified)) {
    try {
      const answer = await invoke<CullBurst[]>(QuickCullInvokes.Bursts, { paths: request });
      if (Array.isArray(answer)) answers.push(answer);
    } catch (e) {
      console.warn('quick cull: burst detection failed; those photos stay single:', e);
    }
  }
  return mergeBurstAnswers(answers, modified);
};

/**
 * Burst detection is a nicety, never a gate: a failure, or an answer slower than `BURST_WAIT_MS`, opens Quick Cull
 * with single photos only. Logged, no toast. On a slow answer `late` is the call still running: the first open on a
 * large library is expected to overrun, and its answer is used for the cards not yet reached (see `openQuickCull`).
 */
const detectBursts = async (
  paths: string[],
  modified: (path: string) => number,
): Promise<{ groups: CullBurst[]; late: Promise<CullBurst[]> | null }> => {
  if (paths.length < 2) return { groups: [], late: null };
  let timer = 0;
  const timeout = new Promise<'timeout'>((resolve) => {
    timer = window.setTimeout(() => resolve('timeout'), BURST_WAIT_MS);
  });
  const call = requestBursts(paths, modified);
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
  const candidates = useLibraryStore.getState().imageList.filter((i) => !i.is_video);
  const modifiedAt = new Map(candidates.map((i) => [i.path, i.modified]));
  const { groups: autoGroups, late } = await detectBursts(
    candidates.map((i) => i.path),
    (path) => modifiedAt.get(path) ?? 0,
  );

  // Read the library again: it may have changed while detection ran.
  const { imageList, imageRatings } = useLibraryStore.getState();
  // The user moved to another folder or album while detection ran (the new view shares no photo with the one Cull was
  // tapped on, or is still loading): do not open on a view they did not ask to cull. The button is live again.
  if (candidates.length > 0 && !imageList.some((i) => modifiedAt.has(i.path))) return;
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
