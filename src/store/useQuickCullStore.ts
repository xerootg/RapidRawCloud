import { create } from 'zustand';
import { Overrides, Session, TimelineEntry, buildItems, entryFrame } from '../components/quickcull/burstQueue';
import { CullBurst } from '../types/quickCull';

/**
 * Quick Cull session state. The queue part (`Session`: cards, cursor, undo stack, counters, grouping corrections) is
 * defined and changed by the pure functions in `components/quickcull/burstQueue.ts`; this store only holds it, plus
 * the overlay's own UI state.
 */
interface QuickCullState extends Session {
  isOpen: boolean;
  /** Focus-compare pins (max 3), flipped at a shared zoom/pan point. Single photos only. */
  pinned: string[];
  compareIndex: number;
  /** The "Fix group" bottom sheet. In the store so the Android back handler can close it. */
  sheet: boolean;
  open: (timeline: TimelineEntry[], autoGroups: CullBurst[], overrides: Overrides) => void;
  close: () => void;
  set: (partial: Partial<QuickCullState> | ((s: QuickCullState) => Partial<QuickCullState>)) => void;
}

export const MAX_PINS = 3;

export const useQuickCullStore = create<QuickCullState>((set) => ({
  isOpen: false,
  timeline: [],
  autoGroups: [],
  overrides: {},
  items: [],
  index: 0,
  frame: 0,
  undo: [],
  kept: 0,
  archived: 0,
  verdicts: {},
  pinned: [],
  compareIndex: 0,
  sheet: false,
  open: (timeline, autoGroups, overrides) => {
    const items = buildItems(timeline, autoGroups, overrides);
    const undecided = new Set(timeline.filter((e) => e.undecided).map((e) => e.path));
    set({
      isOpen: true,
      timeline,
      autoGroups,
      overrides,
      items,
      index: 0,
      frame: entryFrame(items[0], (p) => undecided.has(p)),
      undo: [],
      kept: 0,
      archived: 0,
      verdicts: {},
      pinned: [],
      compareIndex: 0,
      sheet: false,
    });
  },
  close: () => set({ isOpen: false, pinned: [], compareIndex: 0, sheet: false }),
  set: (partial) => set(partial),
}));
