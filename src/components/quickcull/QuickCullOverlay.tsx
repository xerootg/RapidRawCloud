import { useCallback, useEffect, useLayoutEffect, useMemo, useRef, useState } from 'react';
import { invoke } from '@tauri-apps/api/core';
import { toast } from 'react-toastify';
import {
  Archive,
  ArrowRight,
  Check,
  ChevronLeft,
  ChevronRight,
  ChevronUp,
  CloudDownload,
  Group,
  Maximize,
  Minimize,
  Pin,
  PinOff,
  Undo2,
  Wrench,
  X,
} from 'lucide-react';
import { useLibraryStore } from '../../store/useLibraryStore';
import { useProcessStore } from '../../store/useProcessStore';
import { MAX_PINS, useQuickCullStore } from '../../store/useQuickCullStore';
import { ImageFile } from '../../types/library';
import {
  CullDecision,
  CullSnapshot,
  QuickCullInvokes,
  frameStateOf,
  isUndecided,
  targetFor,
} from '../../types/quickCull';
import BurstFilmstrip from './BurstFilmstrip';
import BurstFixSheet from './BurstFixSheet';
import {
  CullItem,
  Cursor,
  MAX_BURST_FRAMES,
  Overrides,
  Revisions,
  Shown,
  dissolve,
  entryFrame,
  itemPaths,
  mergeItems,
  nextUndecidedFrame,
  recordDecision,
  recordLeave,
  recordRegroup,
  revisionOf,
  showsAnother,
  splitAt,
  takeOut,
  touch,
  undoLastStep,
  undoPins,
} from './burstQueue';
import { loadPrefs, markHintSeen, saveOverrides } from './openQuickCull';
import { FIT, Size, ZOOM_EPS, fitSize, rescaleView } from './viewport';
import { useCullGestures } from './useCullGestures';
import { preloadLocal, useBestSource } from './useBestSource';

/**
 * Quick Cull: full-screen, one image at a time. Swipe right = keep (≥ 3★), left = archive (Reject), up = skip.
 * Undo restores the exact pre-swipe `{rating, flag}`. Decisions are upstream's own rating/flag, written atomically by
 * `cull_apply`; the Reject flag syncs (§2.5) and upstream's "exclude rejected" filter hides archived images.
 *
 * A run of near-identical frames is one **burst card** (same screen, not a sub-mode): a filmstrip of its frames,
 * flipped with the chevrons, the strip or the keyboard at a zoom point that stays on the same spot of the picture.
 * The swipes mean the same as on a single photo but act on the frame on screen: right keeps it and stays, left
 * archives it and moves to the next undecided frame, up leaves the burst ("Later") writing nothing. "Next" leaves it
 * too. Looking at a frame never picks it. Grouping can be corrected by hand ("Fix group", "Group with next"); the
 * queue, the corrections and the single undo stack all live in `burstQueue.ts`.
 *
 * Fork-owned and self-contained: while open it captures the keyboard (so upstream shortcuts don't fire underneath)
 * and wraps the Android back handler, so no upstream hook needs to know it exists.
 */

const snapshotOf = (path: string): CullSnapshot => {
  const { imageList, imageRatings } = useLibraryStore.getState();
  const image = imageList.find((i) => i.path === path);
  return { rating: imageRatings[path] || 0, flag: image?.flag ?? null };
};

const applyOptimistic = (path: string, v: CullSnapshot) =>
  useLibraryStore.getState().setLibrary((state) => ({
    imageRatings: { ...state.imageRatings, [path]: v.rating },
    imageList: state.imageList.map((i: ImageFile) => (i.path === path ? { ...i, flag: v.flag } : i)),
  }));

/**
 * Writes queued per photo. A burst frame can be kept and archived (or undone) in quick succession, and unordered
 * `cull_apply` calls could land the older value last: the disk would say Kept while the screen says Archived. So each
 * path has one chain: writes run in the order they were made, `saved` is the last value known to be on disk, and only
 * the newest write for a path may roll the screen back on failure, to `saved`, never to an earlier optimistic value
 * that may itself have failed.
 */
const writes = new Map<string, { chain: Promise<void>; saved: CullSnapshot; seq: number }>();

const persist = (path: string, v: CullSnapshot, before: CullSnapshot) => {
  const entry = writes.get(path) ?? { chain: Promise.resolve(), saved: before, seq: 0 };
  writes.set(path, entry);
  const seq = ++entry.seq;
  entry.chain = entry.chain.then(async () => {
    try {
      const failed: string[] = await invoke(QuickCullInvokes.Apply, {
        entries: [{ path, rating: v.rating, flag: v.flag }],
      });
      if (failed.length > 0) throw new Error('write failed');
      entry.saved = v;
    } catch (e) {
      if (seq === entry.seq) {
        applyOptimistic(path, entry.saved);
        toast.error(`Quick Cull: could not save decision (${e})`);
      }
    }
    if (seq === entry.seq) writes.delete(path);
  });
};

/** "Is this path undecided right now", over one snapshot of the library (built once per action, not per frame). */
const undecidedNow = () => {
  const { imageList, imageRatings } = useLibraryStore.getState();
  const flags = new Map(imageList.map((i) => [i.path, i.flag ?? null]));
  return (path: string) => isUndecided(imageRatings[path] || 0, flags.get(path) ?? null);
};

/** The photo a card leads with when it is only being preloaded. */
const leadPath = (item: CullItem) => (item.kind === 'single' ? item.path : item.paths[0]);

/** Swipes are ignored for this long after a burst card appears: a swipe already in motion must not land on it. */
const BURST_SWIPE_GUARD_MS = 350;
/** Filmstrip thumbnails are requested for this many frames either side of the shown one. */
const STRIP_WINDOW = 20;
/**
 * How long a burst card may go on showing the previous frame while the selected one loads. Past this the stage
 * shows the selected frame's file name instead, so what is on screen is the photo a decision would be written to.
 */
const FRAME_LAG_MS = 800;
/** How long the "nothing was changed" note stays up after a keep or archive was held back. */
const HELD_NOTE_MS = 2500;

/** The card key the stage's `<img>` is mounted under: one per burst card, one per photo otherwise. */
const burstCardKey = (index: number) => `burst-${index}`;

/** A decision's photo and queue position, plus the two checks that it is still the decision the user made. */
interface Target extends Cursor {
  path: string;
  /** The photo's action count when the decision was made (`Revisions`). */
  rev: number;
  /** The stage was still showing another frame of the burst. */
  lagging: boolean;
}

const isStub = (image?: ImageFile) => !!image && (image.is_cloud_placeholder || image.sync_state === 'stub');

export default function QuickCullOverlay() {
  const { isOpen, timeline, items, index, frame, pinned, compareIndex, kept, archived, undo, sheet, close, set } =
    useQuickCullStore();
  const imageList = useLibraryStore((s) => s.imageList);
  const imageRatings = useLibraryStore((s) => s.imageRatings);
  const rootRef = useRef<HTMLDivElement>(null);
  const stageRef = useRef<HTMLDivElement>(null);
  const [stage, setStage] = useState<Size>({ w: 0, h: 0 });
  const [natural, setNatural] = useState<Size>({ w: 3, h: 2 });
  const [requested, setRequested] = useState<'local' | 'full' | 'render'>('local');
  const [hint, setHint] = useState(false);
  const pointerPos = useRef({ x: 0, y: 0 });
  const swipeLockUntil = useRef(0);
  const revisions = useRef<Revisions>(new Map());
  // What the stage shows. The ref is what a decision checks (a key can arrive before React has rendered the frame
  // it selected); the state copy is what rendering reads.
  const shownRef = useRef<Shown | null>(null);
  const [shown, setShown] = useState<Shown | null>(null);
  const markShown = useCallback((next: Shown | null) => {
    shownRef.current = next;
    setShown(next);
  }, []);
  // The frame a keep or archive was last held back on, for the "still loading" note. A new object each time, so
  // a repeated attempt restarts the note's clock.
  const [held, setHeld] = useState<{ path: string } | null>(null);

  const comparing = pinned.length >= 2;
  const item = items[index];
  // Compare shows pinned single photos, so the burst UI is off while it is up.
  const burst = !comparing && item?.kind === 'burst' ? item : null;
  const shownFrame = burst ? Math.min(frame, burst.paths.length - 1) : 0;
  const cursorPath = burst ? burst.paths[shownFrame] : item?.kind === 'single' ? item.path : null;
  const currentPath = comparing ? pinned[compareIndex % pinned.length] : cursorPath;
  const byPath = useMemo(() => new Map(imageList.map((i) => [i.path, i])), [imageList]);
  const image = currentPath ? byPath.get(currentPath) : undefined;
  const done = !comparing && index >= items.length;
  const nextItem = items[index + 1];
  const canAdd = !!item && !!nextItem && itemPaths(item).length + itemPaths(nextItem).length <= MAX_BURST_FRAMES;
  // The queue runs newest first and the strip oldest first, so the next photo normally lands at the strip's left
  // end. The "Add" tile goes where the photo will appear.
  const timelineAt = useMemo(() => new Map(timeline.map((e, i) => [e.path, i])), [timeline]);
  const addAt =
    burst && nextItem && (timelineAt.get(leadPath(nextItem)) ?? 0) < (timelineAt.get(burst.paths[0]) ?? 0)
      ? 'end'
      : 'start';

  const { thumb, best, loading, settled } = useBestSource(isOpen ? currentPath : null, requested);
  const src = best?.url ?? thumb;
  const fit = fitSize(natural, stage);

  const stateOf = useCallback(
    (path: string) => frameStateOf(imageRatings[path] || 0, byPath.get(path)?.flag ?? null),
    [imageRatings, byPath],
  );

  // Stage size tracking. Also re-runs when the "all caught up" screen comes or goes, or the bars change height.
  useEffect(() => {
    if (!isOpen || !stageRef.current) return;
    const el = stageRef.current;
    const ro = new ResizeObserver(() => setStage({ w: el.clientWidth, h: el.clientHeight }));
    ro.observe(el);
    setStage({ w: el.clientWidth, h: el.clientHeight });
    return () => ro.disconnect();
  }, [isOpen]);

  // Request thumbnails + warm local previews for what comes next.
  // `update_thumbnail_queue` pops from the back (LIFO), so push in reverse so
  // the current photo is popped first and lookahead frames follow in order.
  useEffect(() => {
    if (!isOpen) return;
    const ahead = items.slice(index, index + 5).map(leadPath);
    if (!burst) {
      if (ahead.length) invoke(QuickCullInvokes.UpdateThumbnailQueue, { paths: [...ahead].reverse() }).catch(() => {});
      preloadLocal(ahead.slice(1, 3));
      return;
    }
    // Burst: the shown frame first, then the strip outwards from it (only tiles that have no thumbnail yet, so
    // scrubbing does not re-queue the same window on every frame), then the cards that follow.
    const { thumbnails, mediumThumbnails } = useProcessStore.getState();
    const wanted = [burst.paths[shownFrame]];
    for (let d = 1; d <= STRIP_WINDOW; d++) {
      for (const p of [burst.paths[shownFrame + d], burst.paths[shownFrame - d]]) {
        if (p && !thumbnails?.[p] && !mediumThumbnails?.[p]) wanted.push(p);
      }
    }
    wanted.push(...ahead.slice(1));
    invoke(QuickCullInvokes.UpdateThumbnailQueue, { paths: wanted.reverse() }).catch(() => {});
    // The two frames ahead, and the one behind for flipping back.
    preloadLocal(
      [burst.paths[shownFrame + 1], burst.paths[shownFrame + 2], burst.paths[shownFrame - 1]].filter(Boolean),
    );
  }, [isOpen, items, index, burst, shownFrame]);

  /** The photo an action is about and where it sits in the queue, as it stood when the action was made. */
  const targetNow = useCallback((): Target | null => {
    const s = useQuickCullStore.getState();
    const inCompare = s.pinned.length >= 2;
    const current = s.items[s.index];
    const frame = current?.kind === 'burst' ? Math.min(s.frame, current.paths.length - 1) : 0;
    const path = inCompare ? s.pinned[s.compareIndex % s.pinned.length] : (itemPaths(current)[frame] ?? null);
    if (!path) return null;
    const lagging =
      !inCompare && current?.kind === 'burst' && showsAnother(shownRef.current, burstCardKey(s.index), path);
    return { path, index: s.index, frame, rev: revisionOf(revisions.current, path), lagging };
  }, []);

  const decide = useCallback(
    (decision: CullDecision, target = targetNow()) => {
      if (!target) return;
      const s = useQuickCullStore.getState();
      const inCompare = s.pinned.length >= 2;
      const { path } = target;
      const current = s.items[target.index];
      // A swipe's target was fixed when the finger lifted, a moment before this runs. It still holds if the photo
      // is where it was and the queue is still on its card (flipping to another frame or pin in between changes
      // nothing). If the queue changed or moved on under it, the swipe is dropped rather than applied to a
      // different photo, or a second time to one that a key or another swipe decided during the fly-off. Position
      // cannot see everything: Keep on a burst frame stays on the frame, so the photo's action count is checked
      // too, and a swipe overtaken by a newer keep, archive or undo of the same photo is dropped.
      if (
        (inCompare
          ? !s.pinned.includes(path)
          : target.index !== s.index || itemPaths(current)[target.frame] !== path) ||
        target.rev !== revisionOf(revisions.current, path)
      ) {
        return;
      }
      // The picture on screen was still the previous frame of the burst: a keep or archive would be written to a
      // photo the user was not looking at. Hold it back and say so; leaving the burst writes nothing and goes ahead.
      if (target.lagging && decision !== 'skip') {
        setHeld({ path });
        return;
      }
      setHeld(null);
      touch(revisions.current, path);
      const onBurst = !inCompare && current?.kind === 'burst' ? current : null;
      const pins = s.pinned.filter((p) => p !== path);
      const unpin = { pinned: pins, compareIndex: pins.length ? s.compareIndex % pins.length : 0, sheet: false };
      const stay: Cursor = inCompare
        ? { index: s.index, frame: s.frame }
        : { index: target.index, frame: target.frame };
      const onCard = current?.kind === 'single' && current.path === path && target.index === s.index;
      // Outside compare, move past the card; in compare the queue position is unchanged unless the decided image is
      // the one under the cursor.
      const leaveCard = (): Cursor =>
        inCompare && !onCard
          ? stay
          : { index: target.index + 1, frame: entryFrame(s.items[target.index + 1], undecidedNow()) };

      if (decision === 'skip') {
        // On a burst this is "Later": the whole burst is left, nothing is written for its undecided frames.
        set({ ...recordLeave(s, leaveCard(), path, inCompare), ...unpin });
        return;
      }
      const before = snapshotOf(path);
      const after = targetFor(decision, before);
      const changed = after.rating !== before.rating || after.flag !== before.flag;
      if (changed || !onBurst) {
        applyOptimistic(path, after);
        persist(path, after, before);
      }
      let to: Cursor;
      if (onBurst) {
        // Keeping never leaves the card. Archiving moves on to the next frame that still needs a decision.
        to =
          decision === 'archive'
            ? { index: target.index, frame: nextUndecidedFrame(onBurst.paths, target.frame, undecidedNow()) }
            : stay;
        // Keeping a kept frame (or archiving an archived one) writes nothing, so there is nothing to undo.
        if (!changed) {
          set(to);
          return;
        }
      } else {
        to = leaveCard();
      }
      set({ ...recordDecision(s, path, decision, before, to, inCompare), ...unpin });
    },
    [targetNow, set],
  );

  /** "Next" (and the end of "Later"): leave the card; undecided frames stay undecided and return next session. */
  const leave = useCallback(() => decide('skip'), [decide]);

  const undoLast = useCallback(() => {
    const s = useQuickCullStore.getState();
    const result = undoLastStep(s);
    if (!result) return;
    const { step, patch } = result;
    if (step.kind === 'decide') {
      const now = snapshotOf(step.path);
      applyOptimistic(step.path, step.before);
      persist(step.path, step.before, now);
    } else if (step.kind === 'regroup') {
      saveOverrides(step.before);
    }
    // In compare the screen shows a pin, not the cursor's card: bring the photo undo came back to on screen.
    const back = itemPaths((patch.items ?? s.items)[patch.index ?? s.index])[patch.frame ?? s.frame];
    // A swipe still flying off must not land on a photo whose last step has just been taken back.
    if (step.kind === 'decide') touch(revisions.current, step.path);
    touch(revisions.current, back);
    set({ ...patch, ...undoPins(s.pinned, step, back, MAX_PINS), sheet: false });
  }, [set]);

  const goFrame = useCallback(
    (to: number) =>
      set((s) => {
        const current = s.items[s.index];
        if (current?.kind !== 'burst') return {};
        return { frame: Math.min(current.paths.length - 1, Math.max(0, to)) };
      }),
    [set],
  );
  const stepFrame = useCallback((by: number) => goFrame(useQuickCullStore.getState().frame + by), [goFrame]);

  // Grouping corrections. Each writes nothing to photos, is one undo step, and is remembered on this device.
  const regroup = useCallback(
    (build: (overrides: Overrides, paths: string[], frame: number, next: string[]) => [Overrides, string | null]) => {
      const s = useQuickCullStore.getState();
      const paths = itemPaths(s.items[s.index]);
      const next = itemPaths(s.items[s.index + 1]);
      if (paths.length === 0) return;
      const [overrides, prefer] = build(s.overrides, paths, Math.min(s.frame, paths.length - 1), next);
      if (overrides === s.overrides) {
        set({ sheet: false });
        return;
      }
      saveOverrides(overrides);
      set({ ...recordRegroup(s, overrides, [...paths, ...next], prefer, undecidedNow()), sheet: false });
    },
    [set],
  );
  const splitHere = useCallback(() => regroup((o, paths, f) => [splitAt(o, paths, f), paths[f]]), [regroup]);
  // After taking a frame out, stay with the rest of the burst — unless the photo taken out comes first in the queue
  // and is still undecided: then it is shown first, so it is not skipped (`focusCursor`).
  const takeOutFrame = useCallback(
    () => regroup((o, paths, f) => [takeOut(o, paths[f]), paths[f + 1] ?? paths[f - 1] ?? null]),
    [regroup],
  );
  const notABurst = useCallback(() => regroup((o, paths, f) => [dissolve(o, paths), paths[f]]), [regroup]);
  // "Add next photo" lands on the photo that came in, so it is plain what was added. "Group with next" (from a
  // single photo) stays on the photo the user was looking at.
  const addNext = useCallback(
    () =>
      regroup((o, paths, f, next) => {
        if (next.length === 0) return [o, null];
        if (paths.length + next.length > MAX_BURST_FRAMES) {
          toast.info(`A burst holds at most ${MAX_BURST_FRAMES} photos`);
          return [o, null];
        }
        const undecided = undecidedNow();
        const arrived = next.find(undecided) ?? next[0];
        return [mergeItems(o, paths, next), paths.length > 1 ? arrived : paths[f]];
      }),
    [regroup],
  );

  const flip = useCallback(() => {
    if (comparing) set((s) => ({ compareIndex: (s.compareIndex + 1) % s.pinned.length }));
  }, [comparing, set]);

  const togglePin = useCallback(() => {
    // Pins are for single photos; a burst card has its own frame-by-frame compare.
    if (!currentPath || burst) return;
    set((s) => {
      if (s.pinned.includes(currentPath)) {
        const pins = s.pinned.filter((p) => p !== currentPath);
        return { pinned: pins, compareIndex: 0 };
      }
      if (s.pinned.length >= MAX_PINS) {
        toast.info(`Compare holds ${MAX_PINS} images`);
        return {};
      }
      // Pinning advances so the next photo can be pinned too — but not onto a burst card, where pins are hidden
      // and a lone pin could be neither seen nor removed.
      const to = s.items[s.index + 1]?.kind === 'burst' ? s.index : Math.min(s.index + 1, s.items.length);
      return { pinned: [...s.pinned, currentPath], index: to, frame: entryFrame(s.items[to], undecidedNow()) };
    });
  }, [currentPath, burst, set]);

  const gestures = useCullGestures({
    stage,
    fit,
    natural,
    swipeEnabled: !done,
    // The target is read now, at pointer-up; the decision lands after the fly-off animation.
    onSwipe: (o) => {
      const target = targetNow();
      return () => decide(o, target);
    },
    // A plain tap flips compare pins; on a burst card `flip` does nothing.
    onTap: flip,
    swipeLockUntil,
    // Keeping a burst frame stays on it, so the picture must not fly off as if the next one were coming.
    keepStays: !!burst,
    // The frame chevrons sit where a thumb starts a swipe: a swipe from one is a swipe, a tap steps a frame.
    controlAt: (target) => {
      const el = target instanceof Element ? target.closest<HTMLElement>('[data-frame-step]') : null;
      const by = Number(el?.dataset.frameStep);
      return el && by ? () => stepFrame(by) : null;
    },
  });
  const { view, swipe, reset, zoomTo, oneToOne } = gestures;

  // New image: back to the cheapest source.
  useEffect(() => setRequested('local'), [currentPath]);

  // New card: back to fit — except in compare, where the shared zoom point is the point. A burst is one card, so
  // moving between its frames keeps the zoom and pan (`rescaleView` in the image's onLoad holds the spot).
  const cardKey = burst ? burstCardKey(index) : (currentPath ?? '');
  useEffect(() => {
    if (!comparing) reset();
  }, [cardKey, comparing, reset]);

  // What the stage shows, kept in step with the card. A photo with no preview shows its file name, and so does a
  // card already showing names: both count as showing the photo. A new card starts with nothing shown.
  const named = !src || (shown?.named === true && shown.card === cardKey);
  const lagging = !!currentPath && !named && showsAnother(shown, cardKey, currentPath);
  useLayoutEffect(() => {
    if (!isOpen) {
      if (shownRef.current) markShown(null);
      return;
    }
    if (!currentPath) return;
    if (named) markShown({ card: cardKey, path: currentPath, named: true });
    else if (shownRef.current && shownRef.current.card !== cardKey) markShown(null);
  }, [isOpen, cardKey, currentPath, named, markShown]);
  // The note for a held-back decision does not wait on `lagging`: a swipe is judged when the finger lifts and
  // reported after the fly-off, by which time the frame may have loaded. It stays up for a fixed time, and goes
  // when the frame changes or a decision goes through, so it never turns up later with nothing pressed.
  useEffect(() => setHeld(null), [currentPath]);
  useEffect(() => {
    if (!held) return;
    const timer = window.setTimeout(() => setHeld(null), HELD_NOTE_MS);
    return () => window.clearTimeout(timer);
  }, [held]);
  // The selected frame is taking long: stop showing the previous one and name the selected one instead.
  useEffect(() => {
    if (!lagging || !currentPath) return;
    const timer = window.setTimeout(() => markShown({ card: cardKey, path: currentPath, named: true }), FRAME_LAG_MS);
    return () => window.clearTimeout(timer);
  }, [lagging, cardKey, currentPath, markShown]);

  // A burst card has just appeared: hold off swipes briefly, and show the one-time hint the first time ever.
  const onBurstCard = isOpen && !!burst;
  useLayoutEffect(() => {
    if (onBurstCard) swipeLockUntil.current = performance.now() + BURST_SWIPE_GUARD_MS;
  }, [onBurstCard, index]);
  useEffect(() => {
    const first = onBurstCard && !loadPrefs().hintSeen;
    setHint(first);
    if (first) markHintSeen();
  }, [onBurstCard, index]);

  // Keyboard (capture phase, swallow everything so upstream shortcuts don't fire under the overlay).
  useEffect(() => {
    if (!isOpen) return;
    let spaceRestore: typeof FIT | null = null;
    const onKey = (e: KeyboardEvent) => {
      e.stopPropagation();
      const mod = e.metaKey || e.ctrlKey;
      const k = e.key;
      const handled = () => e.preventDefault();
      if (sheet) {
        // The "Fix group" sheet is up: Escape closes it and nothing reaches the card underneath, but Tab, Enter
        // and Space keep their default so the sheet's own rows work from the keyboard.
        if (k === 'Escape') {
          handled();
          set({ sheet: false });
        }
        return;
      }
      if (k === 'Escape') {
        handled();
        if (comparing) set({ pinned: [], compareIndex: 0 });
        else close();
      } else if ((mod && k.toLowerCase() === 'z') || k === 'Backspace') {
        handled();
        undoLast();
      } else if (k === 'ArrowRight' || k.toLowerCase() === 'k') {
        handled();
        decide('keep');
      } else if (k === 'ArrowLeft' || k.toLowerCase() === 'a') {
        handled();
        decide('archive');
      } else if (k === 'ArrowUp') {
        handled();
        decide('skip');
      } else if (k === 'ArrowDown' || k === ']') {
        handled();
        if (burst) stepFrame(1);
      } else if (k === '[') {
        handled();
        if (burst) stepFrame(-1);
      } else if (k === 'Enter') {
        // On a burst card Enter is "Next", once per press: a held key must not also leave the card after it has
        // pressed a "Fix group" row, or run through several bursts. Anywhere else it keeps its default for a
        // focused button of this overlay ("Done", "Undo last"), and is swallowed for anything focused underneath.
        if (burst) {
          handled();
          if (!e.repeat) leave();
        } else if (!rootRef.current?.contains(document.activeElement)) handled();
      } else if (k.toLowerCase() === 'g' && !mod) {
        handled();
        if (burst) set({ sheet: true });
        else if (!comparing && !done) addNext();
      } else if (k === 'Tab') {
        // Tab and P (compare) do nothing on a burst card.
        handled();
        flip();
      } else if (k.toLowerCase() === 'p') {
        handled();
        togglePin();
      } else if (k.toLowerCase() === 'f') {
        handled();
        setRequested('full');
      } else if (k.toLowerCase() === 'z' || k === '0') {
        handled();
        if (view.s > ZOOM_EPS) reset();
        else zoomTo(oneToOne);
      } else if (k === ' ' && !e.repeat && !spaceRestore) {
        handled();
        spaceRestore = view;
        const r = stageRef.current?.getBoundingClientRect();
        const p = r
          ? { x: pointerPos.current.x - r.left - r.width / 2, y: pointerPos.current.y - r.top - r.height / 2 }
          : { x: 0, y: 0 };
        zoomTo(Math.max(oneToOne, view.s), p);
      }
    };
    const onKeyUp = (e: KeyboardEvent) => {
      e.stopPropagation();
      if (e.key === ' ' && spaceRestore) {
        gestures.setView(spaceRestore);
        spaceRestore = null;
      }
    };
    window.addEventListener('keydown', onKey, true);
    window.addEventListener('keyup', onKeyUp, true);
    return () => {
      window.removeEventListener('keydown', onKey, true);
      window.removeEventListener('keyup', onKeyUp, true);
    };
  }, [
    isOpen,
    comparing,
    burst,
    done,
    sheet,
    view,
    oneToOne,
    decide,
    leave,
    stepFrame,
    addNext,
    undoLast,
    flip,
    togglePin,
    close,
    reset,
    zoomTo,
    set,
    gestures,
  ]);

  // Android back gesture closes the "Fix group" sheet, then compare, then the overlay (never undoes). A burst card
  // is not a step in this chain: back on a burst closes Quick Cull, as on a single photo.
  useEffect(() => {
    if (!isOpen) return;
    const w = window as Window & { __handleAndroidBack?: () => void };
    const previous = w.__handleAndroidBack;
    w.__handleAndroidBack = () => {
      const s = useQuickCullStore.getState();
      if (s.sheet) s.set({ sheet: false });
      else if (s.pinned.length >= 2) s.set({ pinned: [], compareIndex: 0 });
      else s.close();
    };
    return () => {
      w.__handleAndroidBack = previous;
    };
  }, [isOpen]);

  if (!isOpen) return null;

  const progress = items.length ? Math.min(index + 1, items.length) : 0;
  const frameState = burst && currentPath ? stateOf(currentPath) : 'undecided';
  const tint = Math.min(1, Math.abs(swipe.dx) / Math.max(1, stage.w * 0.35));
  const stub = isStub(image);
  const fileName = currentPath ? (currentPath.split(/[\\/]/).pop() ?? currentPath) : '';
  const smallPreview = !!best && Math.max(best.w, best.h) < 3000 && !stub && image?.is_raw;
  const sourceLabel = best
    ? `${best.kind === 'thumbnail' ? 'thumbnail' : best.kind} · ${Math.max(best.w, best.h)}px`
    : thumb
      ? 'thumbnail · 1280px'
      : settled && !loading
        ? 'no preview'
        : 'loading…';

  return (
    // The stage takes whatever height the bars leave, but never less than `min-h-[120px]`: in a window too short
    // for that (a phone's split screen) the overlay scrolls, by dragging on a bar, rather than clipping the buttons.
    <div
      ref={rootRef}
      className="fixed inset-0 z-[100] bg-black text-white flex flex-col select-none overflow-x-hidden overflow-y-auto"
      role="dialog"
      aria-modal
    >
      {/* Top bar */}
      <div
        className={`flex items-center ${burst ? 'gap-2' : 'gap-3'} px-3 py-2 text-sm shrink-0`}
        style={{ paddingTop: 'max(0.5rem, env(safe-area-inset-top))' }}
      >
        <button
          className="min-h-11 min-w-11 flex items-center justify-center rounded-full hover:bg-white/10 shrink-0"
          onClick={close}
          aria-label="Close Quick Cull"
        >
          <X size={20} />
        </button>
        <span className="tabular-nums shrink-0">
          {comparing
            ? `Compare ${(compareIndex % pinned.length) + 1}/${pinned.length}`
            : `${progress} / ${items.length}`}
        </span>
        {burst && (
          <span className="tabular-nums min-w-0 truncate text-white/80">
            Burst · frame {shownFrame + 1} / {burst.paths.length}
          </span>
        )}
        <span className="text-green-400 tabular-nums shrink-0">✓ {kept}</span>
        <span className="text-amber-400 tabular-nums shrink-0">▣ {archived}</span>
        {/* On a burst card the top bar is full on a phone; the file name and source show from tablet width up. */}
        <span
          className={`ml-auto items-center gap-1.5 min-w-0 text-white/50 text-xs ${burst ? 'hidden sm:flex' : 'flex'}`}
        >
          {fileName && <span className="truncate">{fileName}</span>}
          {fileName && <span className="shrink-0">·</span>}
          <span className="shrink-0">{sourceLabel}</span>
        </span>
        {!done && !burst && (
          <button
            className={`p-2 rounded-full hover:bg-white/10 ${currentPath && pinned.includes(currentPath) ? 'text-sky-400' : ''}`}
            onClick={togglePin}
            aria-label="Pin for focus compare (P)"
            title="Pin for focus compare (P)"
          >
            {currentPath && pinned.includes(currentPath) ? <PinOff size={18} /> : <Pin size={18} />}
          </button>
        )}
      </div>

      {/* Stage */}
      <div
        ref={stageRef}
        className="relative flex-1 min-h-[120px] overflow-hidden touch-none"
        onPointerMoveCapture={(e) => (pointerPos.current = { x: e.clientX, y: e.clientY })}
        {...(done ? {} : gestures.handlers)}
      >
        {done ? (
          <div className="absolute inset-0 flex flex-col items-center justify-center gap-4 text-center px-6">
            <p className="text-2xl font-medium">All caught up</p>
            <p className="text-white/70">
              Kept {kept} · Archived {archived}
            </p>
            <div className="flex gap-3">
              {undo.length > 0 && (
                <button className="px-4 py-2 rounded-lg bg-white/10" onClick={undoLast}>
                  Undo last
                </button>
              )}
              <button className="px-4 py-2 rounded-lg bg-white text-black" onClick={close}>
                Done
              </button>
            </div>
          </div>
        ) : (
          <div
            className="absolute inset-0"
            style={{
              transform: `translate(${swipe.dx}px, ${swipe.dy}px) rotate(${(swipe.dx / Math.max(1, stage.w)) * 12}deg)`,
              transition: swipe.animating ? 'transform 170ms ease-out' : 'none',
            }}
          >
            {src && (
              <img
                // One element for a whole burst: the frame on screen stays up until the next one has decoded, so
                // flipping does not flash.
                key={cardKey}
                src={src}
                alt=""
                draggable={false}
                onLoad={(e) => {
                  // A load reported for a source that has since been replaced is not this photo's picture: the
                  // element still holds (and shows) the one before until the new source is ready.
                  const el = e.currentTarget;
                  if (currentPath && (!el.currentSrc || el.currentSrc === el.src)) {
                    markShown({ card: cardKey, path: currentPath });
                  }
                  // Hold the zoomed spot when this source fits the stage at another size than the last one.
                  const next = { w: e.currentTarget.naturalWidth, h: e.currentTarget.naturalHeight };
                  gestures.setView((v) => (v.s > ZOOM_EPS ? rescaleView(v, fit, fitSize(next, stage), stage) : v));
                  setNatural(next);
                }}
                // A picture that cannot be decoded gives way to the file name rather than to the frame before it.
                onError={() => currentPath && markShown({ card: cardKey, path: currentPath, named: true })}
                className="absolute left-1/2 top-1/2 max-w-none pointer-events-none"
                style={{
                  // Hidden, not unmounted, while the file name stands in for it: it has to go on loading.
                  visibility: named ? 'hidden' : 'visible',
                  width: fit.w,
                  height: fit.h,
                  transform: `translate(-50%, -50%) translate(${view.tx}px, ${view.ty}px) scale(${view.s})`,
                  imageRendering: view.s > 3 ? 'pixelated' : 'auto',
                }}
              />
            )}
            {named && (
              <div className="absolute inset-0 flex flex-col items-center justify-center gap-3 px-6 text-center">
                {fileName && <p className="text-sm font-medium text-white/80 break-all">{fileName}</p>}
                {!src && settled && !loading ? (
                  <>
                    <p className="text-xs text-white/50">
                      {stub ? 'No cloud preview published for this file yet' : 'No local preview available'}
                    </p>
                    {stub && (
                      <button
                        className="flex items-center gap-2 px-4 py-2 rounded-xl bg-sky-500/20 text-sky-300 text-sm"
                        onPointerDown={(e) => e.stopPropagation()}
                        onClick={() => setRequested('full')}
                      >
                        <CloudDownload size={18} />
                        Load full original
                      </button>
                    )}
                  </>
                ) : (
                  <p className="text-xs text-white/50">Loading preview…</p>
                )}
              </div>
            )}
            {swipe.dx !== 0 && (
              <div
                className={`absolute top-6 ${swipe.dx > 0 ? 'left-6 text-green-400 border-green-400' : 'right-6 text-amber-400 border-amber-400'} border-4 rounded-xl px-4 py-1 text-2xl font-bold`}
                style={{ opacity: tint }}
              >
                {swipe.dx > 0 ? 'KEEP' : 'ARCHIVE'}
              </div>
            )}
            {swipe.dy < -20 && (
              <div className="absolute top-6 left-1/2 -translate-x-1/2 text-white/80 text-xl font-bold whitespace-nowrap">
                {burst ? 'LATER (BURST)' : 'SKIP'}
              </div>
            )}
          </div>
        )}
        {burst && (
          <>
            <button
              className="absolute left-1 top-1/2 -translate-y-1/2 h-20 w-12 flex items-center justify-center rounded-xl bg-black/40 aria-disabled:opacity-25"
              // Presses go through the stage's gesture machine (`controlAt`); a click with no pointer behind it
              // (keyboard, assistive tech) lands here. Not `disabled`: a swipe must be able to start on it.
              data-frame-step={-1}
              onClick={(e) => e.detail === 0 && stepFrame(-1)}
              aria-disabled={shownFrame === 0}
              aria-label="Previous frame ([)"
            >
              <ChevronLeft size={32} />
            </button>
            <button
              className="absolute right-1 top-1/2 -translate-y-1/2 h-20 w-12 flex items-center justify-center rounded-xl bg-black/40 aria-disabled:opacity-25"
              data-frame-step={1}
              onClick={(e) => e.detail === 0 && stepFrame(1)}
              aria-disabled={shownFrame >= burst.paths.length - 1}
              aria-label="Next frame (])"
            >
              <ChevronRight size={32} />
            </button>
            <div className="absolute bottom-2 left-2 flex items-center gap-1.5 text-xs pointer-events-none">
              {frameState === 'kept' && (
                <span className="flex items-center gap-1 rounded-md bg-black/60 px-2 py-0.5 text-green-400">
                  <Check size={12} strokeWidth={3} /> Kept
                </span>
              )}
              {frameState === 'archived' && (
                <span className="flex items-center gap-1 rounded-md bg-black/60 px-2 py-0.5 text-amber-400">
                  <Archive size={12} /> Archived
                </span>
              )}
              {(burst.manual || !burst.verified) && (
                <span className="rounded-md bg-black/60 px-2 py-0.5 text-white/60">
                  {burst.manual ? 'Grouped by you' : 'Grouped by time'}
                </span>
              )}
            </div>
            {view.s > ZOOM_EPS && (
              // Zoom is held across the frames of a burst and swipes are off while zoomed, so the way back to fit
              // must be a visible control, not only a double-tap. It sits left of the "next frame" chevron's column,
              // which it would cover on a short stage.
              <button
                className="absolute top-2 right-14 min-h-11 px-3 flex items-center gap-1.5 rounded-xl bg-black/60 text-sm"
                onPointerDown={(e) => e.stopPropagation()}
                onClick={reset}
                aria-label="Fit picture to screen (Z)"
              >
                <Minimize size={18} />
                Fit
              </button>
            )}
            {hint && (
              <div
                className="absolute inset-x-2 bottom-10 mx-auto max-w-md flex items-center gap-2 rounded-xl bg-neutral-800/95 pl-3 pr-1 py-1 text-sm"
                onPointerDown={(e) => e.stopPropagation()}
              >
                <span className="flex-1">Burst: similar shots together. Swipe right on the ones to keep.</span>
                <button className="min-h-11 px-3 rounded-lg bg-white/10 shrink-0" onClick={() => setHint(false)}>
                  OK
                </button>
              </div>
            )}
          </>
        )}
        {held?.path === currentPath && (
          <div
            className="absolute top-3 left-1/2 -translate-x-1/2 rounded-md bg-black/70 px-3 py-1 text-sm whitespace-nowrap pointer-events-none"
            role="status"
          >
            This frame was still loading. Nothing was changed.
          </div>
        )}
        {loading && <div className="absolute bottom-3 left-1/2 -translate-x-1/2 text-xs text-white/70">Loading…</div>}
      </div>

      {/* Burst card: filmstrip. */}
      {burst && (
        <>
          <BurstFilmstrip
            paths={burst.paths}
            frame={shownFrame}
            stateOf={stateOf}
            onSelect={goFrame}
            onAdd={canAdd ? addNext : null}
            addAt={addAt}
          />
        </>
      )}

      {/* The rows under the picture. Stacked normally; in a short window (a phone on its side) they share one row
          when there is the width for it, which gives the height back to the picture. */}
      {!done && (
        <div
          className="flex flex-col shrink-0 [@media(max-height:480px)]:flex-row [@media(max-height:480px)]:flex-wrap [@media(max-height:480px)]:items-end [@media(max-height:480px)]:justify-center"
          style={{ paddingBottom: 'max(0.75rem, env(safe-area-inset-bottom))' }}
        >
          {/* Burst card: "Fix group" and the wide "Next". */}
          {burst && (
            <div className="flex items-stretch gap-2 px-3 pt-1 shrink-0 [@media(max-height:480px)]:flex-1 [@media(max-height:480px)]:min-w-60">
              <button
                className="min-h-12 px-3 flex items-center gap-1.5 rounded-xl bg-white/10 text-sm whitespace-nowrap"
                onClick={() => set({ sheet: true })}
                aria-label="Fix group (G)"
              >
                <Wrench size={18} />
                Fix group
              </button>
              <button
                className="min-h-12 flex-1 flex items-center justify-center gap-2 rounded-xl bg-white text-black font-medium"
                onClick={leave}
                aria-label="Next (Enter)"
              >
                Next
                <ArrowRight size={18} />
              </button>
            </div>
          )}

          {/* Single photo: start a burst by hand. */}
          {!comparing && !burst && (
            <div className="flex justify-end px-3 shrink-0">
              <button
                className="min-h-11 px-3 flex items-center gap-1.5 rounded-xl bg-white/10 text-sm whitespace-nowrap disabled:opacity-30"
                onClick={addNext}
                disabled={!canAdd}
                aria-label="Group with next photo (G)"
                title="Show this photo and the next one together as a burst"
              >
                <Group size={18} />
                Group with next
              </button>
            </div>
          )}

          {/* Bottom bar. On a burst card it is tighter, so five buttons stay on one row of a 360 px phone. */}
          <div
            className={`flex items-center justify-center ${
              burst ? 'gap-2 whitespace-nowrap [&>button]:px-2 [&>button]:min-w-11' : 'gap-4'
            } px-3 pt-3 shrink-0`}
          >
            <button
              className="flex flex-col items-center gap-1 px-4 py-2 rounded-xl bg-amber-500/20 text-amber-300"
              onClick={() => decide('archive')}
              aria-label="Archive (←)"
            >
              <Archive size={22} />
              <span className="text-xs">Archive</span>
            </button>
            <button
              className="flex flex-col items-center gap-1 px-3 py-2 rounded-xl bg-white/10 disabled:opacity-30"
              onClick={undoLast}
              disabled={undo.length === 0}
              aria-label="Undo (Ctrl+Z)"
            >
              <Undo2 size={20} />
              <span className="text-xs">Undo</span>
            </button>
            <button
              className="flex flex-col items-center gap-1 px-3 py-2 rounded-xl bg-white/10"
              onClick={() => decide('skip')}
              aria-label={burst ? 'Later: leave this burst (↑)' : 'Skip (↑)'}
            >
              <ChevronUp size={20} />
              <span className="text-xs">{burst ? 'Later' : 'Skip'}</span>
            </button>
            {stub && best?.kind !== 'full' && (
              <button
                className="flex flex-col items-center gap-1 px-3 py-2 rounded-xl bg-sky-500/20 text-sky-300"
                onClick={() => setRequested('full')}
                aria-label="Load full original (downloads it)"
                title="Downloads the original from the cloud (F)"
              >
                <CloudDownload size={20} />
                <span className="text-xs">Load full</span>
              </button>
            )}
            {smallPreview && best?.kind !== 'render' && (
              <button
                className="flex flex-col items-center gap-1 px-3 py-2 rounded-xl bg-sky-500/20 text-sky-300"
                onClick={() => setRequested('render')}
                aria-label="Render full resolution"
                title="This raw's embedded preview is small; render the original at full resolution"
              >
                <Maximize size={20} />
                <span className="text-xs">Full res</span>
              </button>
            )}
            <button
              className="flex flex-col items-center gap-1 px-4 py-2 rounded-xl bg-green-500/20 text-green-300"
              onClick={() => decide('keep')}
              aria-label="Keep (→)"
            >
              <Check size={22} />
              <span className="text-xs">Keep</span>
            </button>
          </div>
        </div>
      )}

      {sheet && burst && (
        <BurstFixSheet
          frameNumber={shownFrame + 1}
          frameCount={burst.paths.length}
          canAdd={canAdd}
          onSplit={splitHere}
          onTakeOut={takeOutFrame}
          onDissolve={notABurst}
          onAdd={addNext}
          onClose={() => set({ sheet: false })}
        />
      )}
    </div>
  );
}
