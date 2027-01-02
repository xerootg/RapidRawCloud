import { ReactNode, useEffect, useRef } from 'react';
import { ImageMinus, ImagePlus, Images, Scissors, X } from 'lucide-react';

/**
 * "Fix group": the bottom sheet for correcting a burst by hand. Four plain-language rows, each saying what it does.
 * Nothing here touches a photo: every row only changes how cards are grouped, and Undo reverses it.
 */

interface Props {
  /** Shown frame, 1-based, and the number of frames in the burst. */
  frameNumber: number;
  frameCount: number;
  canAdd: boolean;
  onSplit: () => void;
  onTakeOut: () => void;
  onDissolve: () => void;
  onAdd: () => void;
  onClose: () => void;
}

const Row = ({
  icon,
  title,
  detail,
  onClick,
  disabled,
}: {
  icon: ReactNode;
  title: string;
  detail: string;
  onClick: () => void;
  disabled?: boolean;
}) => (
  <button
    type="button"
    data-row
    className="w-full min-h-[60px] shrink-0 flex items-center gap-3 px-4 py-2 rounded-xl bg-white/10 text-left disabled:opacity-40"
    onClick={onClick}
    disabled={disabled}
  >
    <span className="shrink-0 text-white/80">{icon}</span>
    <span className="min-w-0">
      <span className="block text-base font-medium">{title}</span>
      <span className="block text-xs text-white/60">{detail}</span>
    </span>
  </button>
);

export default function BurstFixSheet({
  frameNumber,
  frameCount,
  canAdd,
  onSplit,
  onTakeOut,
  onDissolve,
  onAdd,
  onClose,
}: Props) {
  const first = frameNumber <= 1;
  // Opened from the keyboard (G) it must be usable from the keyboard: start focus inside the sheet, keep it there,
  // and hand it back on close. Without the trap Shift+Tab reaches the Keep / Archive buttons underneath, where
  // Enter or Space would decide a photo while the sheet is up. The listener is on the window in the capture phase
  // because the overlay's own capture listener stops every key event before it could reach this element.
  const dialog = useRef<HTMLDivElement>(null);
  const rows = useRef<HTMLDivElement>(null);
  useEffect(() => {
    const opener = document.activeElement instanceof HTMLElement ? document.activeElement : null;
    rows.current?.querySelector<HTMLButtonElement>('button[data-row]:not(:disabled)')?.focus();
    const onKey = (e: KeyboardEvent) => {
      const inside = !!dialog.current?.contains(document.activeElement);
      if (e.key === 'Enter' || e.key === ' ') {
        // Focus got out some other way: the key must not press a button under the sheet.
        if (!inside && document.activeElement instanceof HTMLButtonElement) e.preventDefault();
        return;
      }
      if (e.key !== 'Tab') return;
      const stops = [
        ...(dialog.current?.querySelectorAll<HTMLButtonElement>('button:not(:disabled):not([tabindex="-1"])') ?? []),
      ];
      if (stops.length === 0) return;
      const at = stops.indexOf(document.activeElement as HTMLButtonElement);
      const to = e.shiftKey ? (at <= 0 ? stops.length - 1 : at - 1) : at < 0 || at === stops.length - 1 ? 0 : at + 1;
      e.preventDefault();
      stops[to].focus();
    };
    window.addEventListener('keydown', onKey, true);
    return () => {
      window.removeEventListener('keydown', onKey, true);
      if (opener?.isConnected) opener.focus();
    };
  }, []);
  return (
    // `fixed`, not `absolute`: the overlay scrolls in a very short window, and the sheet must cover the screen, not
    // the scrolled content. In a window shorter than the sheet the rows scroll under the header, so Cancel stays
    // in reach and no row is cut off.
    <div ref={dialog} className="fixed inset-0 z-10 flex flex-col justify-end" role="dialog" aria-label="Fix group">
      <button type="button" tabIndex={-1} className="flex-1 bg-black/60" onClick={onClose} aria-label="Close" />
      <div
        ref={rows}
        className="max-h-full overflow-y-auto scroll-pt-16 bg-neutral-900 rounded-t-2xl px-3 flex flex-col gap-2"
        style={{ paddingBottom: 'max(0.75rem, env(safe-area-inset-bottom))' }}
      >
        <div className="sticky top-0 z-10 shrink-0 flex items-center justify-between pl-1 pt-3 bg-neutral-900">
          <p className="text-sm text-white/70">
            Fix group · frame {frameNumber} / {frameCount}
          </p>
          <button
            type="button"
            className="min-h-11 px-3 flex items-center gap-1.5 rounded-lg bg-white/10 text-sm"
            onClick={onClose}
          >
            <X size={18} />
            Cancel
          </button>
        </div>
        <Row
          icon={<Scissors size={22} />}
          title="Split here"
          detail={
            first
              ? 'Go to the photo where the new group should start first.'
              : 'This photo and the ones after it become their own group.'
          }
          onClick={onSplit}
          disabled={first}
        />
        <Row
          icon={<ImageMinus size={22} />}
          title="Take this photo out"
          detail="It becomes a single photo."
          onClick={onTakeOut}
        />
        <Row
          icon={<Images size={22} />}
          title="Not a burst"
          detail="Show all of these as single photos."
          onClick={onDissolve}
        />
        <Row
          icon={<ImagePlus size={22} />}
          title="Add next photo"
          detail={canAdd ? 'Pull the next photo in the queue into this group.' : 'There is no next photo to add.'}
          onClick={onAdd}
          disabled={!canAdd}
        />
        <p className="px-1 text-xs text-white/50">Your photos are not changed. Undo reverses any of these.</p>
      </div>
    </div>
  );
}
