import type { CullBurst, CullSnapshot } from '../../types/quickCull';

/**
 * Pure queue logic for Quick Cull's burst cards: building the queue from the library order, the detected bursts and
 * the user's hand corrections; the corrections themselves; and the undo bookkeeping. No React, no DOM, no Tauri, and
 * only type imports, so Node can run `bench/quickcull-burst-queue.test.mjs` against this file directly.
 *
 * Vocabulary: the **timeline** is every image of the library view, newest first (the order single photos are culled
 * in). An **item** is one card: a single photo, or a burst whose frames run oldest first. **Overrides** are the
 * user's corrections to the detected grouping, one small mark per path.
 */

export interface TimelineEntry {
  path: string;
  /** Undecided when Quick Cull opened. Frozen for the session so deciding never reshuffles the queue. */
  undecided: boolean;
}

export type CullItem =
  { kind: 'single'; path: string } | { kind: 'burst'; paths: string[]; verified: boolean; manual: boolean };

/**
 * Hand corrections, one mark per path: `SOLO` (always a single photo) or a positive group number (grouped with every
 * other path carrying the same number). A marked path leaves its detected burst; unmarked paths keep the detection.
 * Marks never reference each other, so any subset of them (a trimmed or partly stale store) still means something.
 */
export type Overrides = Record<string, number>;
export const SOLO = 0;

/** Same cap as the backend's detection, so a hand-built burst cannot outgrow the filmstrip either. */
export const MAX_BURST_FRAMES = 200;
/** Bound on remembered corrections; the oldest marks are dropped first. */
export const MAX_OVERRIDES = 2000;

const collator = new Intl.Collator('en', { numeric: true });

/**
 * Queue order: newest first. Burst frames often share one whole-second timestamp, so ties fall back to the name,
 * compared number-aware (`_10` after `_9`) and reversed, which keeps a same-second burst in shooting order.
 */
export const newestFirst = (a: { path: string; modified: number }, b: { path: string; modified: number }) =>
  b.modified - a.modified || collator.compare(b.path, a.path) || (a.path < b.path ? 1 : a.path > b.path ? -1 : 0);

const markOf = (overrides: Overrides, path: string): number | undefined =>
  Object.hasOwn(overrides, path) ? overrides[path] : undefined;

/**
 * Timeline + detected bursts + corrections → the cards, in queue order.
 *
 * - A burst sits where its first undecided frame would have been as a single photo, and holds **all** its frames
 *   (decided ones too, so they can be compared).
 * - A burst needs two or more frames and at least one undecided; otherwise its undecided frames are single photos
 *   and its decided frames are not queued, exactly as before bursts existed.
 * - Inside a detected burst the backend's frame order wins over the timeline's (it compares names more carefully).
 */
export function buildItems(timeline: TimelineEntry[], autoGroups: CullBurst[], overrides: Overrides): CullItem[] {
  // Capture rank: oldest = 0. First occurrence wins should a path ever be listed twice.
  const rank = new Map<string, number>();
  timeline.forEach((e, i) => {
    if (!rank.has(e.path)) rank.set(e.path, timeline.length - 1 - i);
  });

  const groupOf = new Map<string, string>();
  const groups = new Map<string, { paths: string[]; verified: boolean; manual: boolean }>();
  const join = (key: string, path: string, verified: boolean, manual: boolean) => {
    let g = groups.get(key);
    if (!g) groups.set(key, (g = { paths: [], verified, manual }));
    g.paths.push(path);
    groupOf.set(path, key);
  };

  for (const path of rank.keys()) {
    const mark = markOf(overrides, path);
    if (mark === undefined) continue;
    if (mark === SOLO) groupOf.set(path, '');
    else join(`m${mark}`, path, true, true);
  }

  const inAuto = new Set<string>();
  autoGroups.forEach((g, gi) => {
    const members = g.paths.filter((p) => rank.has(p) && !inAuto.has(p) && !!inAuto.add(p));
    // Deal the members' own timeline slots back out in the backend's order.
    const slots = members.map((p) => rank.get(p)!).sort((a, b) => a - b);
    members.forEach((p, k) => rank.set(p, slots[k]));
    for (const p of members) if (!groupOf.has(p)) join(`a${gi}`, p, g.verified, false);
  });

  const items: CullItem[] = [];
  const emitted = new Set<string>();
  for (const e of timeline) {
    if (!e.undecided) continue;
    const key = groupOf.get(e.path);
    const g = key ? groups.get(key) : undefined;
    if (key && g && g.paths.length >= 2) {
      if (emitted.has(key)) continue;
      emitted.add(key);
      const paths = [...g.paths].sort((a, b) => rank.get(a)! - rank.get(b)!);
      items.push({ kind: 'burst', paths, verified: g.verified, manual: g.manual });
    } else if (!emitted.has(`p${e.path}`)) {
      emitted.add(`p${e.path}`);
      items.push({ kind: 'single', path: e.path });
    }
  }
  return items;
}

export const itemPaths = (item: CullItem | undefined): string[] =>
  !item ? [] : item.kind === 'single' ? [item.path] : item.paths;

// ---------------------------------------------------------------------------------------------------------------
// Corrections. Each returns a new Overrides (or the same object when there is nothing to do).
// ---------------------------------------------------------------------------------------------------------------

const freshGroup = (overrides: Overrides) => Object.values(overrides).reduce((max, v) => Math.max(max, v), 0) + 1;

const trim = (overrides: Overrides): Overrides => {
  const keys = Object.keys(overrides);
  if (keys.length <= MAX_OVERRIDES) return overrides;
  const next: Overrides = {};
  for (const k of keys.slice(keys.length - MAX_OVERRIDES)) next[k] = overrides[k];
  return next;
};

const mark = (overrides: Overrides, paths: string[], value: number): Overrides => {
  const next = { ...overrides };
  for (const p of paths) {
    delete next[p]; // re-insert at the end: most recently corrected is dropped last
    next[p] = value;
  }
  return trim(next);
};

/** "Split here": the frame at `frame` and the ones after it become their own group. */
export const splitAt = (overrides: Overrides, paths: string[], frame: number): Overrides => {
  if (frame <= 0 || frame >= paths.length) return overrides;
  const tail = paths.slice(frame);
  return mark(overrides, tail, tail.length >= 2 ? freshGroup(overrides) : SOLO);
};

/** "Take this photo out": it becomes a single photo. */
export const takeOut = (overrides: Overrides, path: string): Overrides => mark(overrides, [path], SOLO);

/** "Not a burst": every frame becomes a single photo. */
export const dissolve = (overrides: Overrides, paths: string[]): Overrides => mark(overrides, paths, SOLO);

/** "Add next photo" / "Group with next": both cards' frames become one group. */
export const mergeItems = (overrides: Overrides, a: string[], b: string[]): Overrides => {
  if (a.length === 0 || b.length === 0 || a.length + b.length > MAX_BURST_FRAMES) return overrides;
  return mark(overrides, [...a, ...b], freshGroup(overrides));
};

/** Tolerant read of stored corrections: anything that is not a `path → small whole number` entry is ignored. */
export const parseOverrides = (raw: unknown): Overrides => {
  const out: Overrides = {};
  if (typeof raw !== 'object' || raw === null || Array.isArray(raw)) return out;
  for (const [path, value] of Object.entries(raw)) {
    if (path && typeof value === 'number' && Number.isSafeInteger(value) && value >= 0) out[path] = value;
  }
  return trim(out);
};

// ---------------------------------------------------------------------------------------------------------------
// Frames
// ---------------------------------------------------------------------------------------------------------------

/** Frame a card opens on: a burst's first (oldest) undecided frame. */
export const entryFrame = (item: CullItem | undefined, undecided: (path: string) => boolean): number =>
  item?.kind === 'burst' ? Math.max(0, item.paths.findIndex(undecided)) : 0;

/** Next undecided frame after `from`, wrapping round to the earlier ones; `from` itself when there is none. */
export const nextUndecidedFrame = (paths: string[], from: number, undecided: (path: string) => boolean): number => {
  for (let k = 1; k < paths.length; k++) {
    const i = (from + k) % paths.length;
    if (undecided(paths[i])) return i;
  }
  return from;
};

// ---------------------------------------------------------------------------------------------------------------
// Session + undo bookkeeping
// ---------------------------------------------------------------------------------------------------------------

export type Verdict = 'keep' | 'archive';

/** Card and frame a step happened on; undo puts the user back there. */
export interface Cursor {
  index: number;
  frame: number;
}

/**
 * One reversible step. Everything the user can do is one of these, on one stack:
 * - `decide`: a keep/archive write; `before` is the exact prior `{rating, flag}` so undo restores bit-for-bit, and
 *   `prev` is what this session had already decided for the path (a frame can be re-decided inside a burst);
 * - `leave`: moving on without writing (Skip, Later, Next);
 * - `regroup`: a correction; `before` is the whole prior set of marks.
 *
 * `pin` marks a step made on a focus-compare pin. The step took the photo out of the pins, so undo has to put it
 * back for the photo to be on screen again (`undoPins`).
 */
export type UndoStep =
  | {
      kind: 'decide';
      at: Cursor;
      path: string;
      verdict: Verdict;
      before: CullSnapshot;
      prev: Verdict | null;
      pin?: boolean;
    }
  | { kind: 'leave'; at: Cursor; pin?: boolean }
  | { kind: 'regroup'; at: Cursor; before: Overrides };

export interface Session {
  /** Snapshot taken at open, so decided images never reshuffle under the user's thumb. */
  timeline: TimelineEntry[];
  autoGroups: CullBurst[];
  overrides: Overrides;
  items: CullItem[];
  index: number;
  frame: number;
  undo: UndoStep[];
  kept: number;
  archived: number;
  /** This session's latest decision per path; the counters are always its tally. */
  verdicts: Record<string, Verdict>;
}

const bump = (s: Pick<Session, 'kept' | 'archived'>, verdict: Verdict | null, by: number) => ({
  kept: s.kept + (verdict === 'keep' ? by : 0),
  archived: s.archived + (verdict === 'archive' ? by : 0),
});

/**
 * Where `path` is in the queue: the card under `fallback` when it holds the path, otherwise the card that does,
 * otherwise `fallback` itself. An undo step is anchored here rather than at the queue cursor because the two can
 * differ: in focus-compare the photo on screen is a pin while the cursor has already moved on to a later card, and
 * undoing a decision on the pin has to come back to the pin.
 */
export const cursorOf = (items: CullItem[], path: string | null | undefined, fallback: Cursor): Cursor => {
  if (!path) return fallback;
  const here = itemPaths(items[fallback.index]).indexOf(path);
  if (here >= 0) return { index: fallback.index, frame: here };
  for (let index = 0; index < items.length; index++) {
    const frame = itemPaths(items[index]).indexOf(path);
    if (frame >= 0) return { index, frame };
  }
  return fallback;
};

/** A keep/archive of `path`. Undo returns to that photo's own card and frame; `to` is where the queue goes now. */
export const recordDecision = (
  s: Session,
  path: string,
  verdict: Verdict,
  before: CullSnapshot,
  to: Cursor,
  pin = false,
): Partial<Session> => {
  const prev = Object.hasOwn(s.verdicts, path) ? s.verdicts[path] : null;
  const at = cursorOf(s.items, path, { index: s.index, frame: s.frame });
  return {
    undo: [...s.undo, { kind: 'decide', at, path, verdict, before, prev, ...(pin ? { pin } : {}) }],
    verdicts: { ...s.verdicts, [path]: verdict },
    ...bump(bump(s, prev, -1), verdict, 1),
    ...to,
  };
};

/** Moving on without writing. `path` is the photo that was on screen when it is not the one under the cursor. */
export const recordLeave = (s: Session, to: Cursor, path?: string | null, pin = false): Partial<Session> => ({
  undo: [
    ...s.undo,
    { kind: 'leave', at: cursorOf(s.items, path, { index: s.index, frame: s.frame }), ...(pin ? { pin } : {}) },
  ],
  ...to,
});

/**
 * Where the cursor goes after a regroup: the earliest card holding any of the `members` that were on screen, so a
 * correction can never skip past a photo that still needs a decision. Single photos on the way to `prefer`'s card
 * that are already decided (`undecided` says no) are stepped over: dissolving a burst must not make the user pass
 * the frames they kept or archived a moment ago a second time. `prefer` picks the frame when it is in the card
 * landed on.
 */
export const focusCursor = (
  items: CullItem[],
  members: string[],
  prefer: string | null,
  fallback: Cursor,
  undecided: (path: string) => boolean = () => true,
): Cursor => {
  const wanted = new Set(members);
  let index = items.findIndex((item) => itemPaths(item).some((p) => wanted.has(p)));
  if (index < 0) return { index: Math.min(fallback.index, items.length), frame: 0 };
  const target = prefer === null ? -1 : items.findIndex((item) => itemPaths(item).includes(prefer));
  while (index < target) {
    const item = items[index];
    if (item.kind !== 'single' || undecided(item.path)) break;
    index++;
  }
  const paths = itemPaths(items[index]);
  const at = prefer === null ? -1 : paths.indexOf(prefer);
  return { index, frame: at >= 0 ? at : Math.min(fallback.frame, paths.length - 1) };
};

export const recordRegroup = (
  s: Session,
  overrides: Overrides,
  members: string[],
  prefer: string | null,
  undecided?: (path: string) => boolean,
): Partial<Session> => {
  const at = { index: s.index, frame: s.frame };
  const items = buildItems(s.timeline, s.autoGroups, overrides);
  return {
    undo: [...s.undo, { kind: 'regroup', at, before: s.overrides }],
    overrides,
    items,
    ...focusCursor(items, members, prefer, at, undecided),
  };
};

const sameItem = (a: CullItem | undefined, b: CullItem | undefined) =>
  !!a && !!b && a.kind === b.kind && itemPaths(a).join('\n') === itemPaths(b).join('\n');

/**
 * Burst detection answered after Quick Cull had already opened with single photos. Every card the session can still
 * come back to stays exactly as it is; only the cards beyond are regrouped. "Can come back to" is more than the
 * cards up to the cursor: undo returns to the card a step was made on, and that card can lie ahead of the cursor
 * (a decision on a compare pin leaves the cursor where it was going, and undoing a later one moves it back). So the
 * session is walked through each state undo can still reach (now, and the marks before each regroup still on the
 * stack), and in each the cards up to the furthest one the cursor or a step points at are protected: a detected
 * burst loses their frames. Returns an empty patch when there is nothing to adopt, or a protected card would not
 * come out the same.
 */
export const adoptLateGroups = (s: Session, groups: CullBurst[]): Partial<Session> => {
  if (s.autoGroups.length > 0) return {};
  const states = [{ overrides: s.overrides, items: s.items, reach: s.index }];
  for (let i = s.undo.length - 1; i >= 0; i--) {
    const step = s.undo[i];
    if (step.kind === 'regroup') {
      // Its `at` is the cursor under the marks it replaced, which is the state undoing it goes back to.
      states.push({ overrides: step.before, items: buildItems(s.timeline, [], step.before), reach: step.at.index });
    } else {
      const state = states[states.length - 1];
      state.reach = Math.max(state.reach, step.at.index);
    }
  }
  const seen = new Set(states.flatMap((state) => state.items.slice(0, state.reach + 1).flatMap(itemPaths)));
  const autoGroups = groups
    .map((g) => ({ verified: g.verified, paths: g.paths.filter((p) => !seen.has(p)) }))
    .filter((g) => g.paths.length >= 2);
  if (autoGroups.length === 0) return {};
  let adopted: CullItem[] = s.items;
  for (const [n, state] of states.entries()) {
    const items = buildItems(s.timeline, autoGroups, state.overrides);
    const kept = Math.min(state.reach + 1, state.items.length);
    for (let i = 0; i < kept; i++) if (!sameItem(items[i], state.items[i])) return {};
    if (n === 0) adopted = items;
  }
  return { autoGroups, items: adopted };
};

/**
 * Pops the last step. Returns the state patch plus the step, so the caller can put back what lives outside the
 * session (the photo's rating/flag for `decide`, the stored marks for `regroup`). Null when there is nothing to undo.
 */
export const undoLastStep = (s: Session): { patch: Partial<Session>; step: UndoStep } | null => {
  const step = s.undo.at(-1);
  if (!step) return null;
  const patch: Partial<Session> = { undo: s.undo.slice(0, -1), ...step.at };
  if (step.kind === 'decide') {
    const verdicts = { ...s.verdicts };
    if (step.prev) verdicts[step.path] = step.prev;
    else delete verdicts[step.path];
    Object.assign(patch, { verdicts }, bump(bump(s, step.verdict, -1), step.prev, 1));
  } else if (step.kind === 'regroup') {
    patch.overrides = step.before;
    patch.items = buildItems(s.timeline, s.autoGroups, step.before);
  }
  return { patch, step };
};

/**
 * The focus-compare pins after an undo that put the cursor on `path`. While two or more photos are pinned the
 * screen shows a pin, not the card under the cursor, so an undo that only moved the cursor would change nothing
 * the user can see. The photo undo came back to is therefore made the one on screen:
 * - it is still a pin: compare turns to it;
 * - the undone step was made on a pin (`step.pin`) and took it out: it is pinned again, while there are other pins
 *   for it to rejoin and room among them (`maxPins`);
 * - otherwise compare ends, so the card under the cursor is what is shown.
 * Null when the pins stay as they are.
 */
export const undoPins = (
  pinned: string[],
  step: UndoStep,
  path: string | null | undefined,
  maxPins: number,
): { pinned: string[]; compareIndex: number } | null => {
  const at = path ? pinned.indexOf(path) : -1;
  if (at >= 0) return pinned.length >= 2 ? { pinned, compareIndex: at } : null;
  const wasPin = step.kind !== 'regroup' && step.pin === true;
  if (path && wasPin && pinned.length >= 1 && pinned.length < maxPins) {
    return { pinned: [...pinned, path], compareIndex: pinned.length };
  }
  return pinned.length >= 2 ? { pinned: [], compareIndex: 0 } : null;
};

// ---------------------------------------------------------------------------------------------------------------
// Guards on a decision: is it still the one the user made, and was it made looking at the right picture
// ---------------------------------------------------------------------------------------------------------------

/**
 * How many times each photo has been acted on (kept, archived, skipped, or had a step undone). A swipe notes its
 * photo's count when the finger lifts and lands after the fly-off; if the count moved in between, something newer
 * (a Keep press, an undo) has spoken for that photo and the swipe is dropped. The queue position alone cannot tell:
 * Keep on a burst frame stays on the frame.
 */
export type Revisions = Map<string, number>;
export const revisionOf = (revs: Revisions, path: string): number => revs.get(path) ?? 0;
export const touch = (revs: Revisions, path: string | null | undefined) => {
  if (path) revs.set(path, revisionOf(revs, path) + 1);
};

/**
 * What the stage is showing: the photo `path` on the card `card`. `named` when it shows that photo's file name
 * instead of a picture (no preview, or one that is taking long), which counts as showing it.
 */
export interface Shown {
  card: string;
  path: string;
  named?: boolean;
}

/**
 * True while the card's picture is still another photo's. A burst is one `<img>` and keeps the frame it had up
 * until the next one has decoded, so for a moment the frame selected and the frame seen differ; a keep or archive
 * made then would be written to a photo the user is not looking at. A card that has shown nothing yet is not
 * "another photo": nothing misleading is on screen.
 */
export const showsAnother = (shown: Shown | null, card: string, path: string): boolean =>
  !!shown && shown.card === card && shown.path !== path;

// ---------------------------------------------------------------------------------------------------------------
// Burst detection requests
// ---------------------------------------------------------------------------------------------------------------

/** Most paths one `cull_bursts` call accepts (`MAX_BURST_PATHS` in `src-tauri/src/sync/cull_burst.rs`). */
export const MAX_BURST_REQUEST = 20_000;

const bucket = (paths: string[], keyOf: (path: string) => string): string[][] => {
  const buckets = new Map<string, string[]>();
  for (const p of paths) {
    const key = keyOf(p);
    const b = buckets.get(key);
    if (b) b.push(p);
    else buckets.set(key, [p]);
  }
  return [...buckets.values()];
};

const folderEnd = (path: string) => Math.max(path.lastIndexOf('/'), path.lastIndexOf('\\')) + 1;
const folderOf = (path: string) => path.slice(0, folderEnd(path));

/** The backend's series within a folder (`parse_name`): the name without its trailing digits, and the extension. */
const seriesOf = (path: string) => {
  const name = path.slice(folderEnd(path));
  const dot = name.lastIndexOf('.');
  const [stem, extension] = dot > 0 ? [name.slice(0, dot), name.slice(dot + 1)] : [name, ''];
  return `${stem.replace(/\d+$/, '')}\n${extension.toLowerCase()}`;
};

/**
 * Splits a library view into `cull_bursts` requests of at most `cap` paths. The backend only ever groups frames of
 * one series (same folder, name prefix and extension), so a series must not be cut across two requests:
 * - folders are kept whole and packed into requests in the order they first appear;
 * - a folder larger than `cap` is divided by series instead;
 * - **the one limit:** a single series larger than `cap` is put in capture order (the library's `modified` time,
 *   then name, the order `newestFirst` reverses) and cut every `cap` photos. Sorting first matters: cut in list
 *   order, each request would hold a scattered subset of the series and the backend, which links neighbours up to
 *   a few counter steps apart, would answer with interleaved bursts. Sorted, each request is one stretch of the
 *   shoot, so a burst that happens to straddle a cut comes back as two cards, which "Add next photo" joins.
 */
export const partitionBurstRequests = (
  paths: string[],
  cap = MAX_BURST_REQUEST,
  modified: (path: string) => number = () => 0,
): string[][] => {
  const units: string[][] = [];
  for (const folder of bucket(paths, folderOf)) {
    if (folder.length <= cap) units.push(folder);
    else {
      for (const series of bucket(folder, seriesOf)) {
        if (series.length <= cap) {
          units.push(series);
          continue;
        }
        const oldestFirst = series
          .map((path) => ({ path, modified: modified(path) }))
          .sort((a, b) => newestFirst(b, a))
          .map((e) => e.path);
        for (let i = 0; i < oldestFirst.length; i += cap) units.push(oldestFirst.slice(i, i + cap));
      }
    }
  }
  const requests: string[][] = [];
  for (const unit of units) {
    const open = requests[requests.length - 1];
    if (open && open.length + unit.length <= cap) for (const p of unit) open.push(p);
    else requests.push([...unit]);
  }
  return requests;
};

/**
 * The answers to those requests as one list, in the order a single call gives: by each burst's first frame, oldest
 * first. `modified` is the library's own time for a path, the same clock `newestFirst` orders the queue by. One
 * answer is passed through untouched.
 */
export const mergeBurstAnswers = (answers: CullBurst[][], modified: (path: string) => number): CullBurst[] => {
  if (answers.length <= 1) return answers[0] ?? [];
  const first = (g: CullBurst) => ({ path: g.paths[0] ?? '', modified: modified(g.paths[0] ?? '') });
  return answers.flat().sort((a, b) => newestFirst(first(b), first(a)));
};
