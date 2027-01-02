import { memo, useEffect, useRef } from 'react';
import { Archive, Check, Plus } from 'lucide-react';
import { useProcessStore } from '../../store/useProcessStore';
import { FrameState } from '../../types/quickCull';

/**
 * The burst card's filmstrip: one tile per frame, oldest left. Tap a tile to show that frame; drag a finger along
 * the strip to scrub through frames like a flipbook. The strip never scrolls by touch (that gesture is the scrub);
 * it keeps the shown frame centred by itself, so a long burst is crossed in several strokes.
 *
 * Kept frames carry a green tick; archived frames an amber mark and are dimmed. The "Add" tile pulls the next photo
 * of the queue into the burst, and sits at the end of the strip where that photo will land.
 */

const TILE = 64;
const GAP = 4;
const PITCH = TILE + GAP;
/**
 * A finger must travel this far before a press on a tile turns into a scrub. Above `MIN_STEP`, and not counted as
 * scrub travel, so a tap with a little thumb roll still lands on the tile under the finger.
 */
const SCRUB_SLOP = 12;
/** Smallest finger travel per frame while scrubbing a burst too long to fit on screen. */
const MIN_STEP = 10;

interface Props {
  paths: string[];
  frame: number;
  stateOf: (path: string) => FrameState;
  onSelect: (frame: number) => void;
  /** Null when there is no next photo to add. */
  onAdd: (() => void) | null;
  /** Which end the added photo will land on: the next photo of the queue is normally older, so the left one. */
  addAt: 'start' | 'end';
}

const Tile = memo(function Tile({
  path,
  number,
  current,
  state,
  onActivate,
}: {
  path: string;
  number: number;
  current: boolean;
  state: FrameState;
  onActivate: (frame: number) => void;
}) {
  const thumb = useProcessStore((s) => s.thumbnails?.[path] || s.mediumThumbnails?.[path]);
  const label = state === 'kept' ? ', kept' : state === 'archived' ? ', archived' : '';
  return (
    <button
      type="button"
      tabIndex={-1}
      data-frame={number - 1}
      aria-label={`Frame ${number}${label}`}
      aria-current={current}
      onClick={() => onActivate(number - 1)}
      className={`relative shrink-0 rounded-md overflow-hidden bg-white/10 ${
        current ? 'ring-2 ring-white' : 'ring-1 ring-white/15'
      }`}
      style={{ width: TILE, height: TILE }}
    >
      {thumb ? (
        <img
          src={thumb}
          alt=""
          draggable={false}
          className={`w-full h-full object-cover pointer-events-none ${state === 'archived' ? 'opacity-40' : ''}`}
        />
      ) : (
        <span className="absolute inset-0 flex items-center justify-center text-xs text-white/50 tabular-nums">
          {number}
        </span>
      )}
      {state === 'kept' && (
        <span className="absolute right-0.5 bottom-0.5 rounded-full bg-green-500 text-black p-0.5">
          <Check size={12} strokeWidth={3} />
        </span>
      )}
      {state === 'archived' && (
        <span className="absolute right-0.5 bottom-0.5 rounded-full bg-amber-500 text-black p-0.5">
          <Archive size={12} strokeWidth={2.5} />
        </span>
      )}
    </button>
  );
});

export default function BurstFilmstrip({ paths, frame, stateOf, onSelect, onAdd, addAt }: Props) {
  const scroller = useRef<HTMLDivElement>(null);
  const drag = useRef<{ id: number; x: number; from: number; moved: boolean } | null>(null);
  const lastPointer = useRef(0);

  // Keep the shown frame centred.
  useEffect(() => {
    const el = scroller.current;
    const tile = el?.querySelector<HTMLElement>(`[data-frame="${frame}"]`);
    if (el && tile) el.scrollLeft = tile.offsetLeft - (el.clientWidth - tile.offsetWidth) / 2;
  }, [frame, paths.length]);

  const onPointerDown = (e: React.PointerEvent<HTMLDivElement>) => {
    const tile = (e.target as HTMLElement).closest<HTMLElement>('[data-frame]');
    if (!tile) return;
    e.currentTarget.setPointerCapture(e.pointerId);
    drag.current = { id: e.pointerId, x: e.clientX, from: Number(tile.dataset.frame), moved: false };
  };

  const onPointerMove = (e: React.PointerEvent<HTMLDivElement>) => {
    const d = drag.current;
    if (!d || d.id !== e.pointerId) return;
    const dx = e.clientX - d.x;
    if (!d.moved && Math.abs(dx) < SCRUB_SLOP) return;
    d.moved = true;
    // One tile of travel per frame while the whole burst fits on screen (the finger stays on the shown tile);
    // less for a longer burst, down to `MIN_STEP`, so one stroke covers more of it.
    const width = scroller.current?.clientWidth ?? 0;
    const step = Math.max(MIN_STEP, Math.min(PITCH, width / paths.length));
    const travel = Math.sign(dx) * Math.max(0, Math.abs(dx) - SCRUB_SLOP);
    onSelect(Math.min(paths.length - 1, Math.max(0, d.from + Math.round(travel / step))));
  };

  const onPointerUp = (e: React.PointerEvent<HTMLDivElement>) => {
    const d = drag.current;
    if (!d || d.id !== e.pointerId) return;
    drag.current = null;
    lastPointer.current = performance.now();
    if (!d.moved) onSelect(d.from);
  };

  // Pointer input is handled above; this is for activation that arrives as a bare click (assistive tech), and must
  // not re-select the tile a scrub started on.
  const onTileClick = (i: number) => {
    if (performance.now() - lastPointer.current > 500) onSelect(i);
  };

  const addTile = (
    <button
      type="button"
      className="shrink-0 flex flex-col items-center justify-center gap-0.5 rounded-md border border-dashed border-white/40 text-white/80 disabled:opacity-30"
      style={{ width: TILE, height: TILE }}
      onClick={onAdd ?? undefined}
      disabled={!onAdd}
      aria-label="Add next photo to this burst"
      title={onAdd ? 'Add the next photo in the queue to this burst' : 'No next photo to add'}
    >
      <Plus size={20} />
      <span className="text-xs">Add</span>
    </button>
  );

  return (
    <div
      ref={scroller}
      className="relative flex items-center overflow-x-auto touch-none shrink-0 px-2 py-1 [scrollbar-width:none]"
      style={{ gap: GAP }}
      aria-label="Burst frames"
    >
      {addAt === 'start' && addTile}
      <div
        className="flex shrink-0"
        style={{ gap: GAP }}
        onPointerDown={onPointerDown}
        onPointerMove={onPointerMove}
        onPointerUp={onPointerUp}
        onPointerCancel={() => (drag.current = null)}
      >
        {paths.map((path, i) => (
          <Tile
            key={path}
            path={path}
            number={i + 1}
            current={i === frame}
            state={stateOf(path)}
            onActivate={onTileClick}
          />
        ))}
      </div>
      {addAt === 'end' && addTile}
    </div>
  );
}
