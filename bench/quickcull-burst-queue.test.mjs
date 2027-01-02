// Tests for Quick Cull's pure burst logic. No test runner is installed in this repo, so this runs on Node's own
// (Node 22.18+ / 24+ strips the TypeScript types on import):
//
//   node --test bench/quickcull-burst-queue.test.mjs
//
// Not part of CI. It lives in bench/ rather than beside the code because knip.json lists bench/*.mjs as entry
// points; under src/ knip reports it as an unused file.
import assert from 'node:assert/strict';
import test from 'node:test';
import {
  MAX_BURST_FRAMES,
  MAX_BURST_REQUEST,
  MAX_OVERRIDES,
  SOLO,
  adoptLateGroups,
  buildItems,
  cursorOf,
  dissolve,
  entryFrame,
  focusCursor,
  itemPaths,
  mergeBurstAnswers,
  mergeItems,
  newestFirst,
  nextUndecidedFrame,
  parseOverrides,
  partitionBurstRequests,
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
} from '../src/components/quickcull/burstQueue.ts';
import { rescaleView } from '../src/components/quickcull/viewport.ts';

// Timeline helper: names newest first; a trailing "!" marks a photo that was already decided at open.
const tl = (...names) => names.map((n) => ({ path: n.replace('!', ''), undecided: !n.endsWith('!') }));
const single = (path) => ({ kind: 'single', path });
const burst = (paths, verified = true, manual = false) => ({ kind: 'burst', paths, verified, manual });
const session = (timeline, autoGroups = [], overrides = {}) => ({
  timeline,
  autoGroups,
  overrides,
  items: buildItems(timeline, autoGroups, overrides),
  index: 0,
  frame: 0,
  undo: [],
  kept: 0,
  archived: 0,
  verdicts: {},
});
const apply = (s, patch) => ({ ...s, ...patch });
const UNRATED = { rating: 0, flag: null };

test('newestFirst: newest first, same-second frames in reverse shooting order, number-aware', () => {
  const files = [
    { path: '/a/DSC_9.NEF', modified: 100 },
    { path: '/a/DSC_10.NEF', modified: 100 },
    { path: '/a/DSC_8.NEF', modified: 100 },
    { path: '/a/OLD.NEF', modified: 50 },
    { path: '/a/NEW.NEF', modified: 200 },
  ];
  assert.deepEqual(
    [...files].sort(newestFirst).map((f) => f.path),
    ['/a/NEW.NEF', '/a/DSC_10.NEF', '/a/DSC_9.NEF', '/a/DSC_8.NEF', '/a/OLD.NEF'],
  );
});

test('buildItems: without bursts the queue is the undecided photos in timeline order', () => {
  assert.deepEqual(buildItems(tl('e', 'd!', 'c', 'b!', 'a'), [], {}), [single('e'), single('c'), single('a')]);
});

test('buildItems: a burst sits at its first undecided frame and holds all frames, oldest first', () => {
  const items = buildItems(tl('f', 'e!', 'd', 'c', 'b!', 'a'), [{ paths: ['b', 'c', 'd', 'e'], verified: false }], {});
  assert.deepEqual(items, [single('f'), burst(['b', 'c', 'd', 'e'], false), single('a')]);
});

test('buildItems: a fully decided burst is not queued; frames missing from the library are dropped', () => {
  assert.deepEqual(buildItems(tl('c', 'b!', 'a!'), [{ paths: ['a', 'b'], verified: true }], {}), [single('c')]);
  // Only one frame of the burst is in this view: it is a single photo.
  assert.deepEqual(buildItems(tl('b', 'a'), [{ paths: ['zz', 'a'], verified: true }], {}), [single('b'), single('a')]);
});

test('buildItems: the backend frame order wins inside a detected burst', () => {
  // Timeline (newest first) would give a, b, c oldest-first; the backend says b is the oldest.
  const items = buildItems(tl('c', 'b', 'a'), [{ paths: ['b', 'a', 'c'], verified: true }], {});
  assert.deepEqual(items, [burst(['b', 'a', 'c'])]);
});

test('buildItems: a path listed in two detected bursts belongs to the first only', () => {
  const items = buildItems(
    tl('d', 'c', 'b', 'a'),
    [
      { paths: ['a', 'b'], verified: true },
      { paths: ['b', 'c', 'd'], verified: true },
    ],
    {},
  );
  assert.deepEqual(items, [burst(['c', 'd']), burst(['a', 'b'])]);
});

test('overrides: take a photo out, and the rest stays a burst', () => {
  const auto = [{ paths: ['a', 'b', 'c'], verified: true }];
  const o = takeOut({}, 'b');
  assert.deepEqual(o, { b: SOLO });
  assert.deepEqual(buildItems(tl('c', 'b', 'a'), auto, o), [burst(['a', 'c']), single('b')]);
});

test('overrides: split here makes the shown frame and the later ones their own group', () => {
  const auto = [{ paths: ['a', 'b', 'c', 'd'], verified: false }];
  const paths = ['a', 'b', 'c', 'd'];
  const o = splitAt({}, paths, 2);
  assert.deepEqual(buildItems(tl('d', 'c', 'b', 'a'), auto, o), [
    burst(['c', 'd'], true, true),
    burst(['a', 'b'], false),
  ]);
  // Splitting off the last frame alone makes it a single photo; splitting at the first frame is a no-op.
  assert.deepEqual(buildItems(tl('d', 'c', 'b', 'a'), auto, splitAt({}, paths, 3)), [
    single('d'),
    burst(['a', 'b', 'c'], false),
  ]);
  const same = {};
  assert.equal(splitAt(same, paths, 0), same);
  // Splitting after the first frame leaves that one alone as a single photo.
  assert.deepEqual(buildItems(tl('d', 'c', 'b', 'a'), auto, splitAt({}, paths, 1)), [
    burst(['b', 'c', 'd'], true, true),
    single('a'),
  ]);
});

test('overrides: not a burst shows every undecided frame as a single photo', () => {
  const auto = [{ paths: ['a', 'b', 'c'], verified: true }];
  assert.deepEqual(buildItems(tl('c', 'b!', 'a'), auto, dissolve({}, ['a', 'b', 'c'])), [single('c'), single('a')]);
});

test('overrides: group two single photos, then add a whole burst, then split twice', () => {
  const timeline = tl('e', 'd', 'c', 'b', 'a');
  const auto = [{ paths: ['a', 'b'], verified: true }];
  let o = mergeItems({}, ['e'], ['d']);
  assert.deepEqual(buildItems(timeline, auto, o), [burst(['d', 'e'], true, true), single('c'), burst(['a', 'b'])]);
  o = mergeItems(o, ['d', 'e'], ['c']);
  o = mergeItems(o, ['c', 'd', 'e'], ['a', 'b']);
  assert.deepEqual(buildItems(timeline, auto, o), [burst(['a', 'b', 'c', 'd', 'e'], true, true)]);
  // Group numbers stay distinct, so a second split does not glue parts back together.
  o = splitAt(o, ['a', 'b', 'c', 'd', 'e'], 3);
  o = splitAt(o, ['a', 'b', 'c'], 1);
  assert.deepEqual(buildItems(timeline, auto, o), [
    burst(['d', 'e'], true, true),
    burst(['b', 'c'], true, true),
    single('a'),
  ]);
});

test('overrides: a burst cannot be grown past the frame cap', () => {
  const many = Array.from({ length: MAX_BURST_FRAMES }, (_, i) => `p${i}`);
  const o = {};
  assert.equal(mergeItems(o, many, ['one-more']), o);
  assert.notEqual(mergeItems(o, many.slice(1), ['one-more']), o);
});

test('overrides: marks for photos outside this library view are kept but change nothing here', () => {
  const o = mergeItems({ '/other/x': SOLO, '/other/y': 7, '/other/z': 7 }, ['a'], ['b']);
  assert.equal(o['/other/y'], 7);
  assert.equal(o.a, 8);
  assert.deepEqual(buildItems(tl('b', 'a'), [], o), [burst(['a', 'b'], true, true)]);
});

test('parseOverrides: corrupt or foreign data reads as no corrections; size is bounded', () => {
  for (const bad of [undefined, null, 'x', 5, [], [1, 2]]) assert.deepEqual(parseOverrides(bad), {});
  assert.deepEqual(parseOverrides({ a: 0, b: 3, c: -1, d: 1.5, e: '2', f: null, g: {}, '': 1 }), { a: 0, b: 3 });
  const big = Object.fromEntries(Array.from({ length: MAX_OVERRIDES + 10 }, (_, i) => [`/p/${i}`, 0]));
  const parsed = parseOverrides(big);
  assert.equal(Object.keys(parsed).length, MAX_OVERRIDES);
  // The oldest marks go first.
  assert.equal(Object.hasOwn(parsed, '/p/0'), false);
  assert.equal(Object.hasOwn(parsed, `/p/${MAX_OVERRIDES + 9}`), true);
});

test('frames: a burst opens on its first undecided frame; archive moves to the next undecided, wrapping', () => {
  const open = new Set(['b', 'd']);
  const undecided = (p) => open.has(p);
  assert.equal(entryFrame(burst(['a', 'b', 'c', 'd']), undecided), 1);
  assert.equal(entryFrame(burst(['a', 'c']), undecided), 0);
  assert.equal(entryFrame(single('a'), undecided), 0);
  assert.equal(entryFrame(undefined, undecided), 0);
  assert.equal(nextUndecidedFrame(['a', 'b', 'c', 'd'], 1, undecided), 3);
  assert.equal(nextUndecidedFrame(['a', 'b', 'c', 'd'], 3, undecided), 1);
  assert.equal(nextUndecidedFrame(['a', 'c'], 1, undecided), 1);
});

test('focusCursor: lands on the earliest card holding any of the members', () => {
  const items = [single('x'), single('c'), burst(['a', 'b']), single('y')];
  assert.deepEqual(focusCursor(items, ['a', 'b', 'c'], 'b', { index: 1, frame: 2 }), { index: 1, frame: 0 });
  assert.deepEqual(focusCursor(items, ['a', 'b'], 'b', { index: 1, frame: 0 }), { index: 2, frame: 1 });
  assert.deepEqual(focusCursor(items, ['a', 'b'], null, { index: 1, frame: 5 }), { index: 2, frame: 1 });
  assert.deepEqual(focusCursor(items, ['gone'], null, { index: 9, frame: 3 }), { index: 4, frame: 0 });
});

test('focusCursor: steps over already-decided single photos on the way to the preferred card, never undecided ones', () => {
  // "Not a burst" on f1..f4 while showing f2; the queue is newest first.
  const items = [single('f4'), single('f3'), single('f2'), single('f1')];
  const all = ['f1', 'f2', 'f3', 'f4'];
  const at = { index: 0, frame: 1 };
  // f4 and f3 were decided a moment ago: land on the photo that was on screen.
  assert.deepEqual(
    focusCursor(items, all, 'f2', at, (p) => p === 'f2' || p === 'f1'),
    { index: 2, frame: 0 },
  );
  // f3 still needs a decision: stop there rather than skip it.
  assert.deepEqual(
    focusCursor(items, all, 'f2', at, (p) => p !== 'f4'),
    { index: 1, frame: 0 },
  );
  // "Take this photo out" of the newest frame: decided -> the rest of the burst; undecided -> the photo itself.
  const taken = [single('f4'), burst(['f1', 'f2', 'f3'])];
  assert.deepEqual(
    focusCursor(taken, all, 'f3', at, () => false),
    { index: 1, frame: 2 },
  );
  assert.deepEqual(
    focusCursor(taken, all, 'f3', at, () => true),
    { index: 0, frame: 0 },
  );
});

test('adoptLateGroups: a late detection answer regroups only the cards ahead of the cursor', () => {
  const timeline = tl('g', 'f', 'e', 'd', 'c', 'b', 'a');
  const late = [
    { paths: ['e', 'f', 'g'], verified: true },
    { paths: ['a', 'b', 'c'], verified: false },
  ];
  // On the second card (f): g and f have been shown as single photos and stay that way.
  const s = { ...session(timeline), index: 1 };
  const patch = adoptLateGroups(s, late);
  assert.deepEqual(patch.items, [single('g'), single('f'), single('e'), single('d'), burst(['a', 'b', 'c'], false)]);
  assert.deepEqual(patch.autoGroups, [{ paths: ['a', 'b', 'c'], verified: false }]);
  // Later regroups and undos rebuild from the adopted groups and get the same cards.
  assert.deepEqual(buildItems(timeline, patch.autoGroups, {}), patch.items);
  // At the very start everything ahead regroups, except the card on screen.
  assert.deepEqual(adoptLateGroups(session(timeline), late).items, [
    single('g'),
    burst(['e', 'f']),
    single('d'),
    burst(['a', 'b', 'c'], false),
  ]);
  // Nothing to adopt: past the end, no groups, or groups already there.
  assert.deepEqual(adoptLateGroups({ ...session(timeline), index: 7 }, late), {});
  assert.deepEqual(adoptLateGroups(s, []), {});
  assert.deepEqual(adoptLateGroups(session(timeline, late), late), {});
});

test('adoptLateGroups: cards the undo stack still points at are protected, also ahead of the cursor', () => {
  // Focus-compare: "g" and "f" were pinned (cursor moved on to "e"), both were decided on the pins, then the
  // decision on "g" was undone, which put the cursor back on card 0 with the step for "f" (card 1) still to undo.
  const timeline = tl('g', 'f', 'e', 'd');
  let s = { ...session(timeline), index: 2 };
  s = apply(s, recordDecision(s, 'f', 'keep', UNRATED, { index: 2, frame: 0 }, true));
  s = apply(s, recordDecision(s, 'g', 'keep', UNRATED, { index: 2, frame: 0 }, true));
  s = apply(s, undoLastStep(s).patch);
  assert.deepEqual([s.index, s.undo.length, s.undo[0].at.index], [0, 1, 1]);

  s = apply(s, adoptLateGroups(s, [{ paths: ['d', 'e', 'f'], verified: true }]));
  // "f" stays the single photo on card 1; only the frames beyond it are grouped.
  assert.deepEqual(s.items, [single('g'), single('f'), burst(['d', 'e'])]);
  const { patch, step } = undoLastStep(s);
  assert.equal(itemPaths(s.items[patch.index])[patch.frame], step.path, 'undo lands on the photo it restores');

  // A regroup still on the stack: undoing it goes back to the cards as they were under the earlier marks, so the
  // cards reachable there are protected too. "c" and "b" were grouped by hand on card 1, then the burst was left.
  let r = { ...session(tl('d', 'c', 'b', 'a')), index: 1 };
  r = apply(r, recordRegroup(r, mergeItems(r.overrides, ['c'], ['b']), ['c', 'b'], 'c'));
  assert.deepEqual(r.items, [single('d'), burst(['b', 'c'], true, true), single('a')]);
  r = apply(r, adoptLateGroups(r, [{ paths: ['a', 'b', 'c'], verified: true }]));
  // Nothing left to adopt ("b" and "c" are on a protected card, "a" alone is no burst): the session is unchanged.
  assert.deepEqual(r.autoGroups, []);
  r = apply(r, undoLastStep(r).patch);
  assert.deepEqual(r.items, [single('d'), single('c'), single('b'), single('a')]);
  assert.deepEqual([r.index, r.frame], [1, 0]);

  // With a longer tail the frames beyond the protected cards still group, before and after that undo.
  let t = { ...session(tl('e', 'd', 'c', 'b', 'a')), index: 1 };
  t = apply(t, recordLeave(t, { index: 2, frame: 0 }));
  t = apply(t, recordRegroup(t, takeOut(t.overrides, 'c'), ['c'], 'c'));
  t = apply(t, adoptLateGroups(t, [{ paths: ['a', 'b', 'c', 'd'], verified: true }]));
  assert.deepEqual(t.items, [single('e'), single('d'), single('c'), burst(['a', 'b'])]);
  t = apply(t, undoLastStep(t).patch);
  assert.deepEqual(t.items, [single('e'), single('d'), single('c'), burst(['a', 'b'])]);
  t = apply(t, undoLastStep(t).patch);
  assert.deepEqual([t.index, itemPaths(t.items[t.index])[t.frame]], [1, 'd']);
});

test('revisions: a swipe is dropped when its photo was acted on after the finger lifted', () => {
  const revs = new Map();
  const atPointerUp = revisionOf(revs, 'a');
  assert.equal(atPointerUp, revisionOf(revs, 'a'), 'nothing happened in between: the swipe lands');
  touch(revs, 'b'); // another photo decided meanwhile
  assert.equal(atPointerUp, revisionOf(revs, 'a'));
  touch(revs, 'a'); // Keep pressed on the same frame during the fly-off
  assert.notEqual(atPointerUp, revisionOf(revs, 'a'));
  const afterKeep = revisionOf(revs, 'a');
  touch(revs, 'a'); // ...or its step undone
  assert.notEqual(afterKeep, revisionOf(revs, 'a'));
  touch(revs, null);
  assert.equal(revs.size, 2);
});

test('showsAnother: a decision waits only while the card still shows a different frame', () => {
  assert.equal(showsAnother({ card: 'burst-1', path: 'a' }, 'burst-1', 'b'), true);
  assert.equal(showsAnother({ card: 'burst-1', path: 'b' }, 'burst-1', 'b'), false);
  // The file name standing in for the picture counts as showing the photo; the name of another frame does not.
  assert.equal(showsAnother({ card: 'burst-1', path: 'b', named: true }, 'burst-1', 'b'), false);
  assert.equal(showsAnother({ card: 'burst-1', path: 'a', named: true }, 'burst-1', 'b'), true);
  // Nothing shown yet, or what was shown belongs to another card: nothing misleading is on screen.
  assert.equal(showsAnother(null, 'burst-1', 'b'), false);
  assert.equal(showsAnother({ card: 'burst-0', path: 'a' }, 'burst-1', 'b'), false);
});

test('partitionBurstRequests: requests stay within the cap and never cut a series', () => {
  const names = (folder, prefix, n, ext = 'NEF') =>
    Array.from({ length: n }, (_, i) => `${folder}/${prefix}${String(i + 1).padStart(4, '0')}.${ext}`);
  assert.equal(MAX_BURST_REQUEST, 20000);
  assert.deepEqual(partitionBurstRequests([]), []);
  // The usual case: everything in one request, in the order given.
  const small = [...names('/a', 'DSC_', 3), ...names('/b', 'DSC_', 2)];
  assert.deepEqual(partitionBurstRequests(small), [small]);

  // Folders are packed whole, in first-seen order, also when their photos arrive interleaved.
  const a = names('/a', 'DSC_', 3);
  const b = names('C:\\shots\\b', 'DSC_', 3);
  const c = names('/c', 'DSC_', 2);
  assert.deepEqual(partitionBurstRequests([a[0], b[0], a[1], c[0], b[1], a[2], b[2], c[1]], 5), [a, [...b, ...c]]);

  // A folder over the cap is divided by series: prefix and extension, digits aside, extension case aside.
  const big = [
    ...names('/big', 'DSC_', 3),
    ...names('/big', 'IMG_', 2),
    '/big/DSC_0004.nef',
    ...names('/big', 'DSC_', 2, 'JPG'),
    '/big/notes',
  ];
  const parts = partitionBurstRequests(big, 4);
  assert.deepEqual(parts, [
    ['/big/DSC_0001.NEF', '/big/DSC_0002.NEF', '/big/DSC_0003.NEF', '/big/DSC_0004.nef'],
    ['/big/IMG_0001.NEF', '/big/IMG_0002.NEF', '/big/DSC_0001.JPG', '/big/DSC_0002.JPG'],
    ['/big/notes'],
  ]);
  assert.deepEqual(parts.flat().sort(), [...big].sort(), 'every path is asked about exactly once');

  // The stated limit: one series over the cap is cut every `cap` photos.
  assert.deepEqual(
    partitionBurstRequests(names('/a', 'DSC_', 5), 2).map((r) => r.length),
    [2, 2, 1],
  );
  // ...in capture order, not list order: each request is one stretch of the shoot, so a burst is cut at most in
  // two, never dealt out frame by frame across requests. Time first, then name (numeric) for frames of one second.
  const shot = names('/a', 'DSC_', 6);
  const when = Object.fromEntries(shot.map((p, i) => [p, 100 + Math.floor(i / 2)]));
  const shuffled = [shot[4], shot[0], shot[3], shot[5], shot[1], shot[2]];
  assert.deepEqual(
    partitionBurstRequests(shuffled, 4, (p) => when[p]),
    [shot.slice(0, 4), shot.slice(4)],
  );
  // With no times to go by, name order still keeps neighbours together.
  assert.deepEqual(partitionBurstRequests(shuffled, 4), [shot.slice(0, 4), shot.slice(4)]);
  // A series within the cap is left in the order given, also in a folder that is over it.
  assert.deepEqual(partitionBurstRequests([shot[1], '/a/IMG_0002.NEF', shot[0], '/a/IMG_0001.NEF'], 2), [
    [shot[1], shot[0]],
    ['/a/IMG_0002.NEF', '/a/IMG_0001.NEF'],
  ]);
});

test("mergeBurstAnswers: several answers read as one, ordered by each burst's first frame, oldest first", () => {
  const times = { '/b/DSC_1.NEF': 10, '/a/DSC_7.NEF': 20, '/a/DSC_9.NEF': 20, '/a/DSC_10.NEF': 20 };
  const modified = (p) => times[p] ?? 0;
  const g = (...paths) => ({ paths, verified: true });
  const one = [g('/a/DSC_9.NEF', 'x'), g('/b/DSC_1.NEF', 'y')];
  assert.equal(mergeBurstAnswers([one], modified), one, 'a single answer keeps the backend order untouched');
  assert.deepEqual(mergeBurstAnswers([], modified), []);
  assert.deepEqual(
    mergeBurstAnswers([[g('/a/DSC_10.NEF', 'x'), g('/a/DSC_9.NEF', 'y')], [], [g('/b/DSC_1.NEF', 'z')]], modified).map(
      (b) => b.paths[0],
    ),
    ['/b/DSC_1.NEF', '/a/DSC_9.NEF', '/a/DSC_10.NEF'],
  );
});

test('undo: decisions, re-decisions, leaving and regrouping all unwind on one stack', () => {
  const auto = [{ paths: ['a', 'b', 'c'], verified: true }];
  let s = session(tl('d', 'c', 'b', 'a'), auto);
  assert.deepEqual(s.items, [single('d'), burst(['a', 'b', 'c'])]);
  const history = [s];
  const step = (patch) => history.push((s = apply(s, patch)));

  step(recordDecision(s, 'd', 'keep', UNRATED, { index: 1, frame: 0 })); // single photo: keep, move on
  step(recordDecision(s, 'a', 'keep', UNRATED, { index: 1, frame: 0 })); // burst: keep stays on the frame
  step(recordDecision(s, 'a', 'archive', { rating: 3, flag: null }, { index: 1, frame: 1 })); // re-decide it
  assert.deepEqual([s.kept, s.archived], [1, 1]);
  step(recordRegroup(s, takeOut(s.overrides, 'b'), ['a', 'b', 'c'], 'c')); // take the shown frame out
  assert.deepEqual(s.items, [single('d'), burst(['a', 'c']), single('b')]);
  assert.deepEqual([s.index, s.frame], [1, 1]);
  step(recordLeave(s, { index: 2, frame: 0 })); // Next
  step(recordDecision(s, 'b', 'archive', UNRATED, { index: 3, frame: 0 }));
  assert.deepEqual([s.kept, s.archived, s.index], [1, 2, 3]);

  const kinds = [];
  const befores = [];
  while (s.undo.length) {
    const { patch, step: undone } = undoLastStep(s);
    kinds.push(undone.kind);
    if (undone.kind === 'decide') befores.push(undone.before.rating);
    s = apply(s, patch);
    history.pop();
    // Each undo restores the whole session exactly as it was before that step.
    assert.deepEqual(s, history.at(-1));
  }
  assert.deepEqual(kinds, ['decide', 'leave', 'regroup', 'decide', 'decide', 'decide']);
  // The exact prior rating comes back with each decision, including the re-decided frame's kept rating.
  assert.deepEqual(befores, [0, 3, 0, 0]);
  assert.equal(undoLastStep(s), null);
});

test('undo: a decision or skip on a compare pin comes back to the pin, not to the card under the cursor', () => {
  // Focus-compare: "a" and "b" were pinned and pinning moved the cursor on to "c". The photo on screen is "a".
  const pinnedAhead = { ...session(tl('a', 'b', 'c', 'd')), index: 2 };
  const stay = { index: 2, frame: 0 };

  let s = apply(pinnedAhead, recordDecision(pinnedAhead, 'a', 'archive', UNRATED, stay));
  assert.deepEqual([s.index, s.frame], [2, 0], 'the queue stays where it was going');
  assert.deepEqual(s.undo.at(-1).at, { index: 0, frame: 0 });
  s = apply(s, undoLastStep(s).patch);
  assert.deepEqual([s.index, s.frame, s.archived], [0, 0, 0], 'undo shows the photo that was decided');

  s = apply(pinnedAhead, recordLeave(pinnedAhead, stay, 'b'));
  assert.deepEqual([s.index, s.frame], [2, 0]);
  s = apply(s, undoLastStep(s).patch);
  assert.deepEqual([s.index, s.frame], [1, 0], 'undo of a compare skip shows the skipped pin');

  // Outside compare the acted-on photo is the one under the cursor, and nothing changes.
  const items = [single('d'), burst(['a', 'b', 'c'])];
  assert.deepEqual(cursorOf(items, 'c', { index: 1, frame: 2 }), { index: 1, frame: 2 });
  assert.deepEqual(cursorOf(items, 'b', { index: 0, frame: 0 }), { index: 1, frame: 1 });
  // No photo named, or one that is not queued: the cursor itself.
  assert.deepEqual(cursorOf(items, null, { index: 1, frame: 2 }), { index: 1, frame: 2 });
  assert.deepEqual(cursorOf(items, 'gone', { index: 2, frame: 0 }), { index: 2, frame: 0 });
});

test('undo in compare: the photo undo comes back to is put on screen, not left behind the pins', () => {
  // Three pins, cursor on "d". Archiving "a" leaves ["b", "c"] pinned, so compare stays up.
  const pinnedAhead = { ...session(tl('a', 'b', 'c', 'd')), index: 3 };
  let s = apply(pinnedAhead, recordDecision(pinnedAhead, 'a', 'archive', UNRATED, { index: 3, frame: 0 }, true));
  let { patch, step } = undoLastStep(s);
  assert.equal(step.pin, true);
  assert.deepEqual([patch.index, patch.frame], [0, 0]);
  // "a" is pinned again and is the pin shown.
  assert.deepEqual(undoPins(['b', 'c'], step, 'a', 3), { pinned: ['b', 'c', 'a'], compareIndex: 2 });
  // Two pins: the decision ended compare with "b" left pinned; undo brings compare back on "a".
  assert.deepEqual(undoPins(['b'], step, 'a', 3), { pinned: ['b', 'a'], compareIndex: 1 });
  // The pins were filled up again meanwhile: no room, so compare ends and the card under the cursor is shown.
  assert.deepEqual(undoPins(['b', 'c', 'd'], step, 'a', 3), { pinned: [], compareIndex: 0 });
  // The pins were cleared meanwhile: nothing to rejoin, the card is already what is shown.
  assert.equal(undoPins([], step, 'a', 3), null);
  // A skip on a pin is marked the same way.
  s = apply(pinnedAhead, recordLeave(pinnedAhead, { index: 3, frame: 0 }, 'b', true));
  ({ step } = undoLastStep(s));
  assert.deepEqual(undoPins(['a', 'c'], step, 'b', 3), { pinned: ['a', 'c', 'b'], compareIndex: 2 });

  // A step from before compare (no `pin`): its photo was never pinned, so compare ends rather than hide it.
  s = apply(pinnedAhead, recordDecision(pinnedAhead, 'd', 'keep', UNRATED, { index: 3, frame: 0 }));
  ({ step } = undoLastStep(s));
  assert.equal(step.pin, undefined);
  assert.deepEqual(undoPins(['a', 'b'], step, 'd', 3), { pinned: [], compareIndex: 0 });
  // ...unless it is a pin now: compare turns to it.
  assert.deepEqual(undoPins(['a', 'd', 'b'], step, 'd', 3), { pinned: ['a', 'd', 'b'], compareIndex: 1 });
  // One pin or none: compare is not up, the card is shown, the pins are left alone.
  assert.equal(undoPins(['a'], step, 'd', 3), null);
  assert.equal(undoPins(['d'], step, 'd', 3), null);
});

test('regroup: group with next keeps the photo on screen; add next lands on the photo that came in', () => {
  let s = session(tl('c', 'b', 'a'));
  s = apply(s, recordRegroup(s, mergeItems(s.overrides, ['c'], ['b']), ['c', 'b'], 'c'));
  assert.deepEqual(s.items, [burst(['b', 'c'], true, true), single('a')]);
  assert.deepEqual([s.index, s.frame], [0, 1]);
  s = apply(s, recordRegroup(s, mergeItems(s.overrides, ['b', 'c'], ['a']), ['b', 'c', 'a'], 'a'));
  assert.deepEqual(s.items, [burst(['a', 'b', 'c'], true, true)]);
  assert.deepEqual([s.index, s.frame], [0, 0]);
});

test('rescaleView: the same spot of the picture stays centred when the fitted size changes', () => {
  const stage = { w: 400, h: 400 };
  const from = { w: 400, h: 200 };
  const to = { w: 300, h: 200 };
  const v = rescaleView({ s: 4, tx: -200, ty: 100 }, from, to, stage);
  assert.equal(v.s, 4);
  // Picture point under the stage centre, as a fraction of the picture, before and after.
  const spot = (view, fit) => [0.5 - view.tx / (fit.w * view.s), 0.5 - view.ty / (fit.h * view.s)];
  assert.deepEqual(spot(v, to), spot({ s: 4, tx: -200, ty: 100 }, from));
  // Same fit: unchanged. Unknown previous fit: only clamped.
  assert.deepEqual(rescaleView({ s: 2, tx: 10, ty: 0 }, from, from, stage), { s: 2, tx: 10, ty: 0 });
  assert.deepEqual(rescaleView({ s: 1, tx: 50, ty: 50 }, { w: 0, h: 0 }, to, stage), { s: 1, tx: 0, ty: 0 });
});
