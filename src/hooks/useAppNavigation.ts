import { useCallback, useEffect } from 'react';
import { invoke } from '@tauri-apps/api/core';
import { open } from '@tauri-apps/plugin-dialog';
import { dirname, homeDir } from '@tauri-apps/api/path';
import { toast } from 'react-toastify';
import { findAlbum, selectionWith, useLibraryStore } from '../store/useLibraryStore';
import { canvasToolState, useEditorStore } from '../store/useEditorStore';
import { useUIStore } from '../store/useUIStore';
import { useProcessStore } from '../store/useProcessStore';
import { useSettingsStore } from '../store/useSettingsStore';
import { confirmProjectLeave, enterLibrary, routeLibraryOpen } from '../store/videoIntegration';
import { Invokes } from '../types/invokes';
import { LibraryViewMode } from '../types/settings';
import { AlbumItem, ImageFile } from '../types/library';
import { INITIAL_ADJUSTMENTS } from '../utils/adjustments';
import {
  closeEditorSession,
  flushEditorPath,
  isEditorSessionOpen,
  isLowMemoryModeActive,
  leaveEditorSession,
  livePreviewUrls,
  loadImage,
  openEditorSession,
  registerEditorLeave,
} from '../utils/backendPayload';
import { adjustmentsFromMetadata } from '../utils/developDefaults';
import { isSameValue } from '../utils/editHistory';
import { reportImageLoadFailure } from '../utils/imageLoadFailure';
import { globalImageCache, releasePreviewUrl } from '../utils/ImageLRUCache';
import { decodeImage } from '../utils/decodeImage';
import { debouncedSave, debouncedSetHistory } from './useEditorActions';
import { notifyEmbeddedPreview } from './useImageLoader';
import { clearLibrarySelection } from './useLibraryActions';
import { computeSortedLibrary } from './useSortedLibrary';
import { getImmichAlbumImages, isImmichAlbumId } from '../utils/immichApi';

export interface AppNavigationProps {
  clearThumbnailQueue: () => void;
  refs: {
    transformWrapperRef: React.RefObject<any>;
    preloadedDataRef: React.RefObject<any>;
    cachedEditStateRef: React.RefObject<any>;
    selectedImagePathRef: React.RefObject<string | null>;
    isBackendReadyRef: React.RefObject<boolean>;
    latestRenderedJobIdRef: React.RefObject<number>;
    previewJobIdRef: React.RefObject<number>;
    currentResRef: React.RefObject<number>;
    prevAdjustmentsRef: React.RefObject<any>;
  };
}

let exifLoadGeneration = 0;
let imageSelectGeneration = 0;

const EXIF_CHUNK_SIZE = 250;

const lowMemoryActive = () => isLowMemoryModeActive();

const loadExifForImages = async (
  files: ImageFile[],
  expectedFolderPath: string | null,
  sortKey: string,
  setLibrary: (updater: any) => void,
) => {
  const exifSortKeys = ['date_taken', 'iso', 'shutter_speed', 'aperture', 'focal_length'];
  const isExifSortActive = exifSortKeys.includes(sortKey);
  const generation = ++exifLoadGeneration;

  const previousExif = useLibraryStore.getState().exifByPath;
  const knownExif: Record<string, Record<string, string>> = {};
  for (const file of files) {
    const exif = previousExif[file.path] || file.exif;
    if (exif) knownExif[file.path] = exif;
  }

  if (files.length === 0) {
    setLibrary({ imageList: files, exifByPath: knownExif });
    return;
  }

  const paths = files.map((f: ImageFile) => f.path);

  if (isExifSortActive) {
    for (let i = 0; i < paths.length; i += EXIF_CHUNK_SIZE) {
      const chunk = paths.slice(i, i + EXIF_CHUNK_SIZE);
      try {
        const chunkExif: Record<string, Record<string, string>> = await invoke(Invokes.ReadExifForPaths, {
          paths: chunk,
        });
        Object.assign(knownExif, chunkExif);
      } catch (err) {
        console.error('Failed to read EXIF chunk:', err);
      }
    }

    if (generation !== exifLoadGeneration) return;
    setLibrary({ imageList: files, exifByPath: knownExif });
  } else {
    setLibrary({ imageList: files, exifByPath: knownExif });

    setTimeout(() => {
      const fetchExifInChunks = async () => {
        for (let i = 0; i < paths.length; i += EXIF_CHUNK_SIZE) {
          if (generation !== exifLoadGeneration) break;
          if (useLibraryStore.getState().currentFolderPath !== expectedFolderPath) break;

          const chunk = paths.slice(i, i + EXIF_CHUNK_SIZE);
          try {
            const chunkExif: Record<string, Record<string, string>> = await invoke(Invokes.ReadExifForPaths, {
              paths: chunk,
            });
            if (generation !== exifLoadGeneration) break;
            setLibrary((state: any) => ({ exifByPath: { ...state.exifByPath, ...chunkExif } }));
            await new Promise((resolve) => setTimeout(resolve, 50));
          } catch (err) {
            console.error('Failed to read EXIF chunk:', err);
          }
        }
      };
      fetchExifInChunks();
    }, 500);
  }
};

export function useAppNavigation({ clearThumbnailQueue, refs }: AppNavigationProps) {
  const {
    transformWrapperRef,
    preloadedDataRef,
    cachedEditStateRef,
    selectedImagePathRef,
    isBackendReadyRef,
    latestRenderedJobIdRef,
    previewJobIdRef,
    currentResRef,
    prevAdjustmentsRef,
  } = refs;

  const backToLibrary = useCallback(() => {
    // Captured before `enterLibrary()`: closing a video project clears these
    // from editor state without revoking them.
    const previewUrls = livePreviewUrls();
    const projectPath = enterLibrary();
    const { selectedImage, stashHistory } = useEditorStore.getState();
    const { setLibrary } = useLibraryStore.getState();
    const { setUI } = useUIStore.getState();
    const lastActivePath = projectPath ?? selectedImage?.path ?? null;
    const lowMemLeave = lowMemoryActive();
    const tearingDownOccupant = lowMemLeave || Boolean(projectPath);
    if (tearingDownOccupant) {
      // A selection still awaiting its cache lookup or thumbnail decode must
      // not commit (and load editor buffers) after this teardown.
      imageSelectGeneration += 1;
    }
    const leavingSessionId = tearingDownOccupant ? closeEditorSession() : undefined;

    if (!lowMemLeave && !projectPath && selectedImage?.path && cachedEditStateRef.current) {
      globalImageCache.set(selectedImage.path, cachedEditStateRef.current);
    }
    if (transformWrapperRef.current) {
      transformWrapperRef.current.resetTransform(0);
    }

    debouncedSave.flush();
    debouncedSetHistory.flush();

    if (lowMemLeave) {
      if (selectedImage && !selectedImage.isReady) {
        setLibrary({ isViewLoading: false });
      }
      globalImageCache.clear();
      cachedEditStateRef.current = null;
      preloadedDataRef.current = null;
      isBackendReadyRef.current = false;
      selectedImagePathRef.current = null;
      stashHistory();
      // After `globalImageCache.clear()`, so none of them is still protected.
      previewUrls.forEach(releasePreviewUrl);
      useEditorStore.getState().setEditor({
        selectedImage: null,
        finalPreviewUrl: null,
        uncroppedAdjustedPreviewUrl: null,
        originalPreview: null,
        interactivePatch: null,
        histogram: null,
        waveform: null,
        wgpuPhase: 'hidden',
        zoom: 1,
        showOriginal: false,
        previewOverride: null,
      });
    } else {
      if (projectPath) {
        previewUrls.forEach(releasePreviewUrl);
      }
      useEditorStore.getState().setEditor({
        zoom: 1,
        showOriginal: false,
        previewOverride: null,
      });
    }

    // §3.7: hint the sync engine to admit the editor-held sidecar now; under
    // Low-RAM mode (or when closing a video project) `leaveEditor` also drops
    // resident CPU/GPU editor buffers, guarded by `editorSessionId` so a fast
    // reopen is never cleared. In normal mode Back retains the selected photo,
    // so the frontend session stays open and only the flush hint is sent.
    const leavingPath = selectedImage?.path ?? projectPath;
    if (tearingDownOccupant) {
      flushEditorPath(leavingPath, leavingSessionId);
    } else if (leavingPath) {
      flushEditorPath(leavingPath);
    }

    const isStillVisible =
      lastActivePath !== null &&
      computeSortedLibrary(useLibraryStore.getState(), useSettingsStore.getState()).some(
        (img) => img.path === lastActivePath,
      );

    if (isStillVisible) {
      setLibrary({ libraryActivePath: lastActivePath });
    } else if (!projectPath) {
      clearLibrarySelection();
    }
    setUI({ activeView: 'library', slideDirection: 1 });
  }, [refs]);

  const goHome = useCallback(() => {
    if (lowMemoryActive()) {
      backToLibrary();
    } else {
      // Home from the Library with a video project still open closes it here,
      // not through `backToLibrary`: it gets the same leave as every other
      // project close, or its frames and preview URLs remain resident.
      const previewUrls = livePreviewUrls();
      const projectPath = enterLibrary();
      if (projectPath) leaveEditorSession(projectPath, previewUrls);
    }
    useLibraryStore.getState().setLibrary({
      rootPaths: [],
      currentFolderPath: null,
      activeAlbumId: null,
      imageList: [],
      imageRatings: {},
      folderTrees: [],
      multiSelectedPaths: [],
      libraryActivePath: null,
      expandedFolders: new Set(),
    });
    useUIStore.getState().setUI({ isLibraryExportPanelVisible: false });
  }, [backToLibrary]);

  const handleGoHome = useCallback(() => {
    void confirmProjectLeave().then((confirmed) => {
      if (confirmed) goHome();
    });
  }, [goHome]);

  // For leaves that start outside this hook (`leaveEditorToLibrary`).
  useEffect(() => registerEditorLeave(backToLibrary), [backToLibrary]);

  const handleBackToLibrary = useCallback(() => {
    void confirmProjectLeave().then((confirmed) => {
      if (confirmed) backToLibrary();
    });
  }, [backToLibrary]);

  const handleImageSelect = useCallback(
    async (path: string, openInEditor: boolean = true) => {
      // Low-RAM mode: a selection that only follows the Library (a filter
      // exit, a rename) would commit an editor occupant and load its buffers
      // while the Library is showing, with no leave to follow. Its callers
      // move the Library selection themselves, so nothing else is lost.
      const lowMem = lowMemoryActive();
      if (!openInEditor && useUIStore.getState().activeView !== 'editor' && lowMem) return;
      const preRouteUrls = livePreviewUrls();
      const routed = routeLibraryOpen(path, openInEditor);
      const stillLiveAfterRoute = new Set(livePreviewUrls().filter((u): u is string => Boolean(u)));
      preRouteUrls.forEach((url) => {
        if (url && !stillLiveAfterRoute.has(url) && !globalImageCache.isProtected(url)) {
          releasePreviewUrl(url);
        }
      });
      if (routed) return;
      const generation = ++imageSelectGeneration;
      const { selectedImage, isSliderDragging, resetHistory, stashHistory, setEditor } = useEditorStore.getState();
      const { setLibrary } = useLibraryStore.getState();
      const { setUI } = useUIStore.getState();
      const wasEditorVisible = useUIStore.getState().activeView === 'editor';

      if (openInEditor) {
        setUI({ activeView: 'editor' });
      }

      if (selectedImage?.path === path && (!lowMem || wasEditorVisible)) return;

      debouncedSave.flush();
      // §3.7: flush hint for the image we are switching away from.
      if (selectedImage?.path) invoke(Invokes.SyncFlushPath, { path: selectedImage.path }).catch(() => {});

      if (!lowMem && selectedImage?.path && cachedEditStateRef.current) {
        globalImageCache.set(selectedImage.path, cachedEditStateRef.current);
      }

      const cachedThumb = useProcessStore.getState().thumbnails[path];
      const cachedMedium = useProcessStore.getState().mediumThumbnails[path] || cachedThumb;

      const cached = lowMem ? undefined : globalImageCache.get(path);
      const isFrontendCached = Boolean(cached && cached.selectedImage?.isReady);
      const canKeepWgpuLive =
        useSettingsStore.getState().appSettings?.useWgpuRenderer !== false &&
        wasEditorVisible &&
        useEditorStore.getState().wgpuPhase === 'live';
      const isCachedInBackend = canKeepWgpuLive
        ? await invoke<boolean>('is_image_cached', { path }).catch(() => false)
        : false;

      if (generation !== imageSelectGeneration) return;

      const keepWgpuLive = canKeepWgpuLive && isCachedInBackend && useEditorStore.getState().wgpuPhase === 'live';

      if (!keepWgpuLive) {
        await decodeImage((isFrontendCached && cached?.finalPreviewUrl) || cachedMedium);
        if (generation !== imageSelectGeneration) return;
        setEditor({ wgpuPhase: 'hidden' });
      }

      const commitLowMem = lowMem || lowMemoryActive();
      const previousPreviewUrls = commitLowMem ? livePreviewUrls() : [];
      if (commitLowMem) {
        globalImageCache.clear();
        cachedEditStateRef.current = null;
      }

      stashHistory();
      selectedImagePathRef.current = path;
      // The session starts here, where the selection is committed: every
      // `await` above can still abandon it, and a leave during one of them
      // would otherwise close an ID this selection then loads with.
      const sessionId = openEditorSession(path);

      setLibrary({
        multiSelectedPaths: selectionWith(path),
        libraryActivePath: path,
        selectionAnchorPath: path,
      });

      setEditor({
        showOriginal: false,
        activeMaskId: null,
        activeMaskContainerId: null,
        activeAiPatchContainerId: null,
        activeAiSubMaskId: null,
        ...canvasToolState(),
        activeRelightLightId: null,
        previewOverride: null,
      });

      setUI({
        isLibraryExportPanelVisible: false,
        compactEditorPanelHeightOverride: null,
      });

      if (!commitLowMem && isFrontendCached && cached) {
        setEditor({
          selectedImage: {
            ...cached.selectedImage,
            thumbnailUrl: cachedMedium || cached.selectedImage.thumbnailUrl,
          },
          originalSize: cached.originalSize,
          histogram: cached.histogram,
          waveform: cached.waveform,
          finalPreviewUrl: cached.finalPreviewUrl,
          uncroppedAdjustedPreviewUrl: cached.uncroppedPreviewUrl,
        });

        setEditor({ adjustments: cached.adjustments });
        resetHistory(cached.adjustments, path);
        prevAdjustmentsRef.current = { path, adjustments: cached.adjustments };

        setLibrary({ isViewLoading: false });

        latestRenderedJobIdRef.current = previewJobIdRef.current;
        isBackendReadyRef.current = false;
        currentResRef.current = Infinity;

        loadImage(path, sessionId)
          .then((_result: any) => {
            if (!isEditorSessionOpen(sessionId, path) || selectedImagePathRef.current !== path) return;
            isBackendReadyRef.current = true;
            currentResRef.current = 0;
            setEditor((state) => ({
              originalSize: { width: _result.width, height: _result.height },
              displayRevision: state.displayRevision + 1,
            }));
            notifyEmbeddedPreview(_result);
          })
          .catch((err: any) => {
            if (!isEditorSessionOpen(sessionId, path) || selectedImagePathRef.current !== path) return;
            if (String(err).toLowerCase().includes('cancelled')) return;
            console.error('Background load_image failed on cache hit:', err);
            globalImageCache.delete(path);
            if (lowMemoryActive()) {
              backToLibrary();
              reportImageLoadFailure(err);
              return;
            }
            const urls = livePreviewUrls();
            closeEditorSession();
            selectedImagePathRef.current = null;
            setLibrary({ isViewLoading: false });
            reportImageLoadFailure(err);
            setEditor({
              selectedImage: null,
              finalPreviewUrl: null,
              uncroppedAdjustedPreviewUrl: null,
              originalPreview: null,
              interactivePatch: null,
            });
            urls.forEach(releasePreviewUrl);
          });

        invoke(Invokes.LoadMetadata, { path })
          .then((metadata: any) => {
            if (!isEditorSessionOpen(sessionId, path) || selectedImagePathRef.current !== path) return;
            const freshAdjustments = adjustmentsFromMetadata(metadata.adjustments);
            if (!isSliderDragging && !isSameValue(cached.adjustments, freshAdjustments)) {
              setEditor({ adjustments: freshAdjustments });
              resetHistory(freshAdjustments, path);
              prevAdjustmentsRef.current = { path, adjustments: freshAdjustments };
              globalImageCache.set(path, { ...cached, adjustments: freshAdjustments });
            }
          })
          .catch((err) => console.error('Failed background metadata sync on cache hit:', err));

        return;
      }

      isBackendReadyRef.current = true;

      const imageFile = useLibraryStore.getState().imageList.find((img) => img.path === path);
      setEditor({
        selectedImage: {
          exif: null,
          group_id: imageFile?.group_id ?? null,
          height: 0,
          isRaw: false,
          isReady: false,
          metadata: null,
          path,
          thumbnailUrl: cachedMedium,
          width: 0,
        },
        originalSize: { width: 0, height: 0 },
        histogram: null,
        waveform: null,
        uncroppedAdjustedPreviewUrl: null,
        ...(commitLowMem
          ? {
              finalPreviewUrl: null,
              originalPreview: null,
              interactivePatch: null,
            }
          : {}),
      });

      setLibrary({ isViewLoading: true });

      if (commitLowMem) {
        previousPreviewUrls.forEach(releasePreviewUrl);
      } else {
        setEditor((state) => {
          const prev = state.finalPreviewUrl;
          if (prev?.startsWith('blob:') && !globalImageCache.isProtected(prev)) {
            setTimeout(() => {
              if (!globalImageCache.isProtected(prev)) {
                URL.revokeObjectURL(prev);
              }
            }, 250);
          }
          return { finalPreviewUrl: null };
        });

        setEditor((state) => {
          if (state.interactivePatch?.url) URL.revokeObjectURL(state.interactivePatch.url);
          return { interactivePatch: null };
        });
      }
    },
    [refs],
  );

  const handleSelectSubfolder = useCallback(
    async (
      path: string | null,
      isNewRoot = false,
      preloadedImages?: ImageFile[],
      expandParents = true,
      preserveEditor = false,
      skipHistory = false,
    ) => {
      if (!preserveEditor && !(await confirmProjectLeave())) return;
      const { appSettings, handleSettingsChange } = useSettingsStore.getState();
      const { pinnedFolders } = appSettings || { pinnedFolders: [] };
      const { setLibrary, sortCriteria } = useLibraryStore.getState();
      const { setUI } = useUIStore.getState();
      const { setProcess } = useProcessStore.getState();
      const { resetHistory, stashHistory, setEditor } = useEditorStore.getState();
      const libraryViewMode = appSettings?.libraryViewMode;

      if (!skipHistory && path) {
        useLibraryStore.getState().pushNavHistory({ type: 'folder', path });
      }

      // Captured before `enterLibrary()`: closing a video project clears these
      // from editor state without revoking them.
      const previewUrls = preserveEditor ? [] : livePreviewUrls();
      const projectPath = preserveEditor ? null : enterLibrary();

      if (!preserveEditor) {
        // This folder switch ends in the Library. A photo selection still in
        // its cache lookup or thumbnail decode must not commit after it (it
        // would load editor buffers with no leave to follow), so it is
        // dropped here, and so is one started while the await below is
        // pending. A selection that commits during that await is the editor's
        // occupant by the time the teardown below runs and is torn down there.
        imageSelectGeneration += 1;
        await invoke('cancel_thumbnail_generation');
        imageSelectGeneration += 1;
        clearThumbnailQueue();
        setLibrary({ isViewLoading: true, activeAlbumId: null, libraryScrollTop: 0 });
        setProcess({ thumbnails: {}, mediumThumbnails: {} });
        globalImageCache.clear();
        setUI({ activeView: 'library' });
      } else {
        setLibrary({ isViewLoading: true, activeAlbumId: null });
      }

      try {
        const { rootPaths, expandedFolders: currentExpandedFolders } = useLibraryStore.getState();
        let newExpandedFolders = new Set(currentExpandedFolders);

        if (isNewRoot && path) {
          newExpandedFolders = new Set([path]);
          if (useSettingsStore.getState().appSettings) {
            void handleSettingsChange({ lastRootPath: path } as any);
          }
        } else if (path && expandParents) {
          const allRoots = [...(rootPaths || []), ...(pinnedFolders || [])].filter(Boolean) as string[];
          const isInsideRoot = (r: string) =>
            path === r || (path.startsWith(r) && (/[\\/]$/.test(r) || ['/', '\\'].includes(path[r.length])));
          const relevantRoot = allRoots
            .filter(isInsideRoot)
            .reduce<string | undefined>((best, r) => (!best || r.length > best.length ? r : best), undefined);

          if (relevantRoot) {
            const separator = path.includes('/') ? '/' : '\\';
            const parentSeparatorIndex = path.lastIndexOf(separator);

            if (parentSeparatorIndex > -1 && path.length > relevantRoot.length) {
              let current = path.substring(0, parentSeparatorIndex);
              while (current && current.length >= relevantRoot.length) {
                newExpandedFolders.add(current);
                const nextParentIndex = current.lastIndexOf(separator);
                if (nextParentIndex === -1 || current === relevantRoot) break;
                current = current.substring(0, nextParentIndex);
              }
            }
            newExpandedFolders.add(relevantRoot);
          }
        }

        setLibrary({
          currentFolderPath: path,
          expandedFolders: newExpandedFolders,
          ...(preserveEditor ? {} : { imageList: [], multiSelectedPaths: [], libraryActivePath: null }),
        });

        // The teardown always acts on whoever occupies the editor now, read
        // after the await above, and closes that occupant's own session: the
        // path and the token sent in the leave can then never belong to two
        // different photos, and no occupant is left behind in the Library.
        const selectedImage = preserveEditor ? null : useEditorStore.getState().selectedImage;

        if (!preserveEditor && !selectedImage && (projectPath || lowMemoryActive())) {
          // Low-RAM mode: a closed video project or failed/uncommitted photo
          // open leaves no selected path, so still send session teardown.
          leaveEditorSession(projectPath, previewUrls);
        }

        if (selectedImage) {
          const leavingSessionId = closeEditorSession();
          debouncedSave.flush();
          // §3.7: flush hint before tearing down the editor for this image.
          const lowMemLeave = lowMemoryActive();
          if (lowMemLeave) {
            globalImageCache.clear();
            cachedEditStateRef.current = null;
          }
          selectedImagePathRef.current = null;
          if (selectedImage.path) {
            flushEditorPath(selectedImage.path, leavingSessionId);
          }
          stashHistory();
          [...previewUrls, ...livePreviewUrls()].forEach(releasePreviewUrl);
          setEditor({
            selectedImage: null,
            finalPreviewUrl: null,
            uncroppedAdjustedPreviewUrl: null,
            originalPreview: null,
            interactivePatch: null,
            histogram: null,
            waveform: null,
            wgpuPhase: 'hidden',
          });
          setEditor({ adjustments: INITIAL_ADJUSTMENTS });
          resetHistory(INITIAL_ADJUSTMENTS, null);
        }

        const command =
          libraryViewMode === LibraryViewMode.Recursive ? Invokes.ListImagesRecursive : Invokes.ListImagesInDir;

        let files: ImageFile[];
        if (preloadedImages) {
          files = preloadedImages;
        } else {
          files = await invoke(command, { path });
          if (useLibraryStore.getState().currentFolderPath !== path) return;
        }

        const initialRatings: Record<string, number> = {};
        files.forEach((f) => {
          if (f.rating !== undefined) {
            initialRatings[f.path] = f.rating;
          }
        });
        setLibrary({ imageRatings: initialRatings });

        await loadExifForImages(files, path, sortCriteria.key, setLibrary);

        if (!preserveEditor) {
          invoke(Invokes.StartBackgroundIndexing, { folderPath: path }).catch((err) => {
            console.error('Failed to start background indexing:', err);
          });
        }
      } catch (err) {
        console.error('Failed to load folder contents:', err);
        toast.error('Failed to load images from the selected folder.');
      } finally {
        if (useLibraryStore.getState().currentFolderPath === path) {
          useLibraryStore.getState().setLibrary({ isViewLoading: false });
        }
      }
    },
    [clearThumbnailQueue, refs],
  );

  const handleSelectAlbum = useCallback(
    async (albumId: string, albumName: string, imagePaths: string[], preserveEditor = false, skipHistory = false) => {
      if (!preserveEditor && !(await confirmProjectLeave())) return;
      const { setLibrary, sortCriteria } = useLibraryStore.getState();
      const { setUI } = useUIStore.getState();

      if (!skipHistory) {
        useLibraryStore.getState().pushNavHistory({ type: 'album', path: albumId, albumName, images: imagePaths });
      }

      if (!preserveEditor) {
        // Not a bare `enterLibrary()`: an album opened over the editor must
        // send the same leave as Back, or Low-RAM mode keeps its buffers. The
        // leave runs after the await, as in the folder switch: a selection
        // still pending is dropped before it, and one that commits during it
        // is the occupant `backToLibrary()` then tears down with its own
        // session, instead of being hidden behind the Library with its
        // buffers loaded.
        imageSelectGeneration += 1;
        await invoke('cancel_thumbnail_generation');
        backToLibrary();
        clearThumbnailQueue();
        setLibrary({ libraryScrollTop: 0 });
        if (!useEditorStore.getState().selectedImage) {
          globalImageCache.clear();
        }
        setUI({ activeView: 'library' });
      }

      const albumFolderPath = `Album: ${albumName}`;
      const isCurrentAlbum = () => {
        const { currentFolderPath, activeAlbumId } = useLibraryStore.getState();
        return currentFolderPath === albumFolderPath && activeAlbumId === albumId;
      };

      setLibrary({
        isViewLoading: true,
        currentFolderPath: albumFolderPath,
        activeAlbumId: albumId,
      });

      try {
        const files: ImageFile[] = isImmichAlbumId(albumId)
          ? await getImmichAlbumImages(albumId)
          : await invoke(Invokes.GetAlbumImages, { paths: imagePaths });
        if (!isCurrentAlbum()) return true;

        const initialRatings: Record<string, number> = {};
        files.forEach((f) => {
          if (f.rating !== undefined) initialRatings[f.path] = f.rating;
        });

        setLibrary({
          imageRatings: initialRatings,
          ...(preserveEditor ? {} : { multiSelectedPaths: [], libraryActivePath: null }),
        });

        await loadExifForImages(files, albumFolderPath, sortCriteria.key, setLibrary);
        return true;
      } catch (err) {
        console.error('Failed to load album images:', err);
        toast.error(`Failed to load album: ${err}`);
        return false;
      } finally {
        if (isCurrentAlbum()) {
          setLibrary({ isViewLoading: false });
        }
      }
    },
    [clearThumbnailQueue, backToLibrary],
  );

  const revisit = useCallback(
    (targetIndex: number) => {
      const { navHistory, albumTree, setLibrary } = useLibraryStore.getState();
      const target = navHistory[targetIndex];
      if (!target) return;
      setLibrary({ navIndex: targetIndex });

      if (target.type === 'folder') {
        handleSelectSubfolder(target.path, false, undefined, true, false, true);
      } else {
        const album = findAlbum(albumTree, target.path);
        handleSelectAlbum(target.path, album?.name ?? target.albumName!, album?.images ?? target.images!, false, true);
      }
    },
    [handleSelectSubfolder, handleSelectAlbum],
  );

  const handleNavBack = useCallback(async () => revisit(useLibraryStore.getState().navIndex - 1), [revisit]);

  const handleNavForward = useCallback(async () => revisit(useLibraryStore.getState().navIndex + 1), [revisit]);

  const handleOpenContainingFolder = useCallback(
    async (filePath: string) => {
      const folderPath = await dirname(filePath);
      if (!folderPath || useLibraryStore.getState().currentFolderPath === folderPath) return;
      await handleSelectSubfolder(folderPath, false, undefined, true, true);
    },
    [handleSelectSubfolder],
  );

  const handleOpenFolder = useCallback(async () => {
    const isAndroid = useSettingsStore.getState().osPlatform === 'android';

    try {
      let selectedPath = '';
      if (isAndroid) {
        selectedPath = await invoke<string>(Invokes.GetOrCreateInternalLibraryRoot);
      } else {
        const selected = await open({ directory: true, multiple: false, defaultPath: await homeDir() });
        if (typeof selected === 'string') {
          selectedPath = selected;
        }
      }

      if (selectedPath) {
        const { appSettings, handleSettingsChange } = useSettingsStore.getState();
        const { rootPaths, setLibrary } = useLibraryStore.getState();
        if (!rootPaths.includes(selectedPath)) {
          const newRootPaths = [...rootPaths, selectedPath];
          setLibrary({ rootPaths: newRootPaths });

          if (appSettings) {
            void handleSettingsChange({ rootFolders: newRootPaths } as any);
          }

          setLibrary({ isTreeLoading: true });
          try {
            const newTree = await invoke(Invokes.GetFolderTree, {
              path: selectedPath,
              expandedFolders: [selectedPath],
              showImageCounts:
                appSettings?.enableFolderImageCounts || appSettings?.folderTreeSort?.key === 'imageCount',
            });
            setLibrary({ folderTrees: [...useLibraryStore.getState().folderTrees, newTree] });
          } catch (e) {
            toast.error(`Failed to load folder tree: ${e}`);
          } finally {
            setLibrary({ isTreeLoading: false });
          }
        }
        await handleSelectSubfolder(selectedPath, true);
      }
    } catch (err) {
      console.error(isAndroid ? 'Failed to open Android library root:' : 'Failed to open directory dialog:', err);
      toast.error(isAndroid ? 'Failed to open library.' : 'Failed to open folder selection dialog.');
    }
  }, [handleSelectSubfolder]);

  const handleContinueSession = () => {
    const restore = async () => {
      const { appSettings } = useSettingsStore.getState();
      const { setLibrary } = useLibraryStore.getState();

      const rootFolders = appSettings?.rootFolders?.length
        ? appSettings.rootFolders
        : appSettings?.lastRootPath
          ? [appSettings.lastRootPath]
          : [];

      if (rootFolders.length === 0) return;

      const folderState = appSettings?.lastFolderState;
      const pathToSelect = folderState?.currentFolderPath || rootFolders[0];

      setLibrary({ rootPaths: rootFolders });

      if (folderState?.expandedFolders) {
        const newExpandedFolders = new Set<string>(folderState.expandedFolders);
        setLibrary({ expandedFolders: newExpandedFolders });
      } else {
        setLibrary({ expandedFolders: new Set(rootFolders) });
      }

      setLibrary({ isTreeLoading: true });
      try {
        let treesData;
        if (preloadedDataRef.current?.rootPaths?.join() === rootFolders.join() && preloadedDataRef.current.trees) {
          treesData = await preloadedDataRef.current.trees;
          preloadedDataRef.current.trees = undefined;
        } else {
          const expandedArr = folderState?.expandedFolders
            ? Array.from(new Set(folderState.expandedFolders))
            : rootFolders;
          treesData = await invoke(Invokes.GetPinnedFolderTrees, {
            paths: rootFolders,
            expandedFolders: expandedArr,
            showImageCounts: appSettings?.enableFolderImageCounts || appSettings?.folderTreeSort?.key === 'imageCount',
          });
        }
        setLibrary({ folderTrees: treesData });
      } catch (err) {
        console.error('Failed to restore folder trees:', err);
      } finally {
        setLibrary({ isTreeLoading: false });
      }

      let preloadedImages: ImageFile[] | undefined = undefined;
      if (preloadedDataRef.current?.currentPath === pathToSelect && preloadedDataRef.current.images) {
        try {
          preloadedImages = await preloadedDataRef.current.images;
          preloadedDataRef.current.images = undefined;
        } catch (e) {
          console.error('Failed to retrieve preloaded images', e);
        }
      }

      if (pathToSelect && pathToSelect.startsWith('Album: ')) {
        const activeAlbumId = folderState?.activeAlbumId;
        if (activeAlbumId) {
          try {
            const albumTree = await invoke<Array<AlbumItem>>(Invokes.GetAlbums);
            setLibrary({ albumTree });

            const album = findAlbum(albumTree, activeAlbumId);
            if (album) {
              await handleSelectAlbum(album.id, album.name, album.images);
            } else if (
              !isImmichAlbumId(activeAlbumId) ||
              !(await handleSelectAlbum(activeAlbumId, pathToSelect.slice('Album: '.length), []))
            ) {
              await handleSelectSubfolder(rootFolders[0], false, undefined, false);
            }
          } catch (e) {
            console.error('Failed to restore album session:', e);
            await handleSelectSubfolder(rootFolders[0], false, undefined, false);
          }
        } else {
          await handleSelectSubfolder(rootFolders[0], false, undefined, false);
        }
      } else {
        await handleSelectSubfolder(pathToSelect, false, preloadedImages, false);
      }
    };

    restore().catch((err) => {
      console.error('Failed to restore session:', err);
      toast.error('Failed to restore session. A folder may have been moved or deleted.');
      handleGoHome();
      useLibraryStore.getState().setLibrary({ isTreeLoading: false });
    });
  };

  return {
    handleGoHome,
    handleBackToLibrary,
    handleImageSelect,
    handleSelectSubfolder,
    handleSelectAlbum,
    handleOpenFolder,
    handleOpenContainingFolder,
    handleNavBack,
    handleNavForward,
    handleContinueSession,
  };
}
