import i18n from 'i18next';
import { toast } from 'react-toastify';
import { useUIStore } from '../store/useUIStore';

/**
 * Fork hook for `useImageLoader`'s load-failure catch (see docs/UPSTREAM_TOUCHES.md).
 *
 * `handleImageSelect` has already flipped `activeView` to `'editor'` before the load runs, so a
 * failure must send the user back to the library: an editor with no image hides the Library chrome
 * (Sources button, rails) behind an empty view.
 *
 * §3.5: the common failure on mobile is a cloud stub that cannot hydrate because the bucket is
 * unreachable. The raw error is a SigV4 transport dump that includes the object URL, so it stays in
 * the console log and the user gets actionable wording instead. Any other failure keeps upstream's
 * toast text.
 */
export function reportImageLoadFailure(err: unknown) {
  if (useUIStore.getState().activeView === 'editor') {
    useUIStore.getState().setUI({ activeView: 'library', slideDirection: 1 });
  }
  if (String(err).includes('transport error')) {
    toast.error(i18n.t('editor.toasts.imageNotDownloaded'), { toastId: 'image-not-downloaded' });
  } else {
    toast.error(`Failed to load image: ${err}`);
  }
}
