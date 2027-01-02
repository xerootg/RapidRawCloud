import { useMemo, useState } from 'react';
import { Eye, EyeOff, Layers } from 'lucide-react';
import { useLibraryStore } from '../../store/useLibraryStore';
import { FlagStatus } from '../../types/library';
import { isUndecided } from '../../types/quickCull';
import { openQuickCull } from './openQuickCull';

/**
 * Library-header entry point for Quick Cull: shows how many images in the current view are still undecided and opens
 * the overlay on them, newest first. The eye toggle flips upstream's own "exclude rejected" filter, which is how
 * archived (Reject) images disappear from the grid — no fork filter code.
 */
export default function QuickCullButton() {
  const imageList = useLibraryStore((s) => s.imageList);
  const imageRatings = useLibraryStore((s) => s.imageRatings);
  const flagStatus = useLibraryStore((s) => s.filterCriteria.flagStatus);
  const setFilterCriteria = useLibraryStore((s) => s.setFilterCriteria);
  // Opening waits briefly for burst detection; the button is inert meanwhile so a second tap cannot open twice.
  const [opening, setOpening] = useState(false);

  const count = useMemo(
    () => imageList.filter((i) => isUndecided(imageRatings[i.path] || 0, i.flag ?? null)).length,
    [imageList, imageRatings],
  );
  const hidingArchived = flagStatus === FlagStatus.ExcludeRejected;

  const open = () => {
    setOpening(true);
    void openQuickCull().finally(() => setOpening(false));
  };

  return (
    <div className="flex items-center rounded-md bg-surface border border-border-color/30 text-xs select-none">
      <button
        className="flex items-center gap-1.5 px-2 py-1 hover:bg-bg-primary rounded-l-md disabled:opacity-50"
        onClick={open}
        disabled={count === 0 || opening}
        aria-busy={opening}
        title="Quick Cull: swipe right to keep, left to archive"
      >
        <Layers size={14} />
        <span className="text-text-secondary">Cull</span>
        {count > 0 && <span className="text-text-primary font-medium tabular-nums">{count}</span>}
      </button>
      <button
        className="px-1.5 py-1 border-l border-border-color/30 hover:bg-bg-primary rounded-r-md text-text-secondary"
        onClick={() => setFilterCriteria({ flagStatus: hidingArchived ? FlagStatus.All : FlagStatus.ExcludeRejected })}
        title={hidingArchived ? 'Show archived (rejected) images' : 'Hide archived (rejected) images'}
        aria-label={hidingArchived ? 'Show archived images' : 'Hide archived images'}
      >
        {hidingArchived ? <EyeOff size={14} /> : <Eye size={14} />}
      </button>
    </div>
  );
}
