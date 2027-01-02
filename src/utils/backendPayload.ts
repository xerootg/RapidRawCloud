import { invoke } from '@tauri-apps/api/core';
import { getCurrentWindow } from '@tauri-apps/api/window';
import { useEditorStore } from '../store/useEditorStore';
import { useSettingsStore } from '../store/useSettingsStore';
import { useSyncStore } from '../store/useSyncStore';
import { Invokes } from '../types/invokes';
import { Adjustments } from './adjustments';
import { releasePreviewUrl } from './ImageLRUCache';

const CACHED_EFFECT_MAP_PREFIX = '__cached__:';
const EFFECT_MAP_KEYS = ['lensBlurDepthMap', 'fogDepthMap', 'motionBlurDepthMap', 'relightNormalMap'] as const;
const MAX_TRACKED_EFFECT_MAPS = 16;

const effectMapIds = new Map<string, number>();
let nextEffectMapId = 1;

const getEffectMapId = (value: string): number => {
  let id = effectMapIds.get(value);
  if (id === undefined) {
    id = nextEffectMapId++;
    effectMapIds.set(value, id);
    if (effectMapIds.size > MAX_TRACKED_EFFECT_MAPS) {
      const oldest = effectMapIds.keys().next().value;
      if (oldest !== undefined) effectMapIds.delete(oldest);
    }
  }
  return id;
};

let sentEpoch = 0;
let cacheResets = 0;

export const forgetSentPatches = () => {
  sentEpoch += 1;
  useEditorStore.getState().patchesSentToBackend.clear();
};

const resettingPatchCache = async <T>(command: string, args?: Record<string, unknown>): Promise<T> => {
  forgetSentPatches();
  cacheResets += 1;
  try {
    return await invoke<T>(command, args);
  } finally {
    cacheResets -= 1;
    forgetSentPatches();
  }
};

/**
 * Editor session tokens: the webview half of `EDITOR_SESSION_GATE` in
 * `src-tauri/src/sync/low_memory.rs` (Low-RAM editor teardown).
 *
 * One session is one committed editor occupant: a photo selection, or a still
 * the video editor installs. IDs only ever grow, and every ID has exactly one
 * owner, recorded here together with the path it was opened for:
 *
 * - `openEditorSession` is called at the moment an occupant is committed (not
 *   before any `await` that can still abandon it), so a leave can never close
 *   an ID that nothing owns yet.
 * - `editorSessionFor` is how a reload finds its owner: it returns the open
 *   session only when it was opened for the same path, and otherwise opens a
 *   fresh one. A load therefore never inherits another occupant's token, and
 *   never a closed one.
 * - `closeEditorSession` hands the leave the ID to close and forgets the
 *   owner, so whatever loads next must open a new session. With nothing open
 *   it returns the newest ID ever issued, which the backend has either closed
 *   already or never seen; the leave still tears down, and no later open can
 *   be cancelled by it.
 * - `leaveEditorSession` is the whole leave for a caller that has nothing else
 *   to do at that point (a closed video project): it revokes the preview blob
 *   URLs captured with `livePreviewUrls` before the editor state was cleared
 *   and sends `leaveEditor` with the closed ID.
 * - `leaveEditorAfter` wraps a close that clears editor state (deleting the
 *   open video project) so the URLs are captured before it and the leave is
 *   sent after it.
 * - `leaveEditorToLibrary` is for code outside `useAppNavigation` that ends in
 *   the Library while a photo may still occupy the editor (a project open
 *   that failed): if one does, it runs the registered `backToLibrary`, the
 *   one teardown that owns the editor refs, instead of a second, partial
 *   copy of it.
 *
 * Video frames use the same tokens: `video_seek` and `video_install_frame`
 * are sent `editorSessionFor(path)` of the clip, sequence or adjustment layer
 * they install, read at the point the frame is committed, so a frame decoded
 * for an occupant that has since left is refused by the backend.
 */
interface EditorSession {
  id: number;
  path: string;
}

const SESSION_EPOCH_STRIDE = 1_048_576;

let lastEditorSessionId = 0;
let openSession: EditorSession | null = null;
let resolvedEditorEpoch: number | null = null;
let editorEpochRequest: Promise<number> | null = null;

const isMainEditorWindow = (): boolean => {
  if (typeof window === 'undefined' || !('__TAURI_INTERNALS__' in window)) return false;
  try {
    return getCurrentWindow().label === 'main';
  } catch {
    return false;
  }
};

const ensureEditorEpoch = (): Promise<number> => {
  if (resolvedEditorEpoch !== null) return Promise.resolve(resolvedEditorEpoch);
  if (!isMainEditorWindow()) {
    resolvedEditorEpoch = 0;
    return Promise.resolve(0);
  }
  if (!editorEpochRequest) {
    editorEpochRequest = invoke<number>(Invokes.SyncNextEditorEpoch)
      .catch(() => 0)
      .then((ep) => {
        resolvedEditorEpoch = ep;
        return ep;
      });
  }
  return editorEpochRequest;
};

if (isMainEditorWindow()) {
  void ensureEditorEpoch();
}

const wireEditorSessionId = async (localSessionId: number): Promise<number> => {
  const epoch = resolvedEditorEpoch ?? (await ensureEditorEpoch());
  return epoch * SESSION_EPOCH_STRIDE + localSessionId;
};

export const openEditorSession = (path: string): number => {
  lastEditorSessionId += 1;
  openSession = { id: lastEditorSessionId, path };
  return lastEditorSessionId;
};

export const editorSessionFor = (path: string): number =>
  openSession?.path === path ? openSession.id : openEditorSession(path);

export const currentEditorSessionId = (path: string): number | null =>
  openSession?.path === path ? openSession.id : null;

export const isEditorSessionOpen = (id: number, path: string): boolean =>
  openSession !== null && openSession.id === id && openSession.path === path;

export const isWireEditorSessionOpen = (wireSessionId: number, path: string): boolean =>
  openSession !== null &&
  resolvedEditorEpoch !== null &&
  resolvedEditorEpoch * SESSION_EPOCH_STRIDE + openSession.id === wireSessionId &&
  openSession.path === path;

export const closeEditorSession = (): number => {
  const id = openSession?.id ?? lastEditorSessionId;
  openSession = null;
  return id;
};

/**
 * The blob URLs the editor is showing right now. Capture them before anything
 * clears editor state (closing a video project does, without revoking), then
 * pass each to `releasePreviewUrl`: a URL that is dropped but never revoked
 * keeps its decoded image data resident in WebKit.
 */
export const livePreviewUrls = (): Array<string | null | undefined> => {
  const { finalPreviewUrl, uncroppedAdjustedPreviewUrl, originalPreview, interactivePatch } = useEditorStore.getState();
  return [finalPreviewUrl, uncroppedAdjustedPreviewUrl, originalPreview?.url, interactivePatch?.url];
};

export const flushEditorPath = (path: string | null | undefined, leavingSessionId?: number) => {
  const cleanPath = path && path.length > 0 ? path : null;
  if (leavingSessionId !== undefined) {
    void wireEditorSessionId(leavingSessionId).then((editorSessionId) => {
      invoke(Invokes.SyncFlushPath, { path: cleanPath, leaveEditor: true, editorSessionId }).catch(() => {});
    });
  } else if (cleanPath) {
    invoke(Invokes.SyncFlushPath, { path: cleanPath }).catch(() => {});
  }
};

export const leaveEditorSession = (path: string | null | undefined, previewUrls: Array<string | null | undefined>) => {
  previewUrls.forEach(releasePreviewUrl);
  flushEditorPath(path, closeEditorSession());
};

export const leaveEditorAfter = (path: string | null | undefined, close: () => void) => {
  const previewUrls = livePreviewUrls();
  close();
  leaveEditorSession(path, previewUrls);
};

let editorLeave: (() => void) | null = null;

export const registerEditorLeave = (leave: () => void) => {
  editorLeave = leave;
  return () => {
    if (editorLeave === leave) editorLeave = null;
  };
};

export const isLowMemoryModeActive = (): boolean => {
  const { available, status } = useSyncStore.getState();
  if (available === false) return false;
  const mode = useSettingsStore.getState().appSettings?.sync?.lowMemoryMode;
  if (mode === true) return true;
  if (mode === false) return false;
  if (!status) return false;
  return (status.lowMemoryAutoDetected ?? status.lowMemoryActive) === true;
};

export const leaveEditorToLibrary = () => {
  if (useEditorStore.getState().selectedImage) editorLeave?.();
};

export const loadImage = async <T>(path: string, sessionId: number) =>
  resettingPatchCache<T>(Invokes.LoadImage, {
    path,
    sessionId: await wireEditorSessionId(sessionId),
  });

export const invokeApplyAdjustments = async <T>(args: Record<string, unknown>, sessionId: number) =>
  invoke<T>(Invokes.ApplyAdjustments, {
    ...args,
    sessionId: await wireEditorSessionId(sessionId),
  });

export const invokeGenerateUncroppedPreview = async <T>(args: Record<string, unknown>, sessionId: number) =>
  invoke<T>(Invokes.GenerateUncroppedPreview, {
    ...args,
    sessionId: await wireEditorSessionId(sessionId),
  });

export const videoSeek = async <T>(request: Record<string, unknown>, sessionId: number) =>
  invoke<T>(Invokes.VideoSeek, {
    ...request,
    sessionId: await wireEditorSessionId(sessionId),
  });

export const videoInstallFrame = async <T>(sessionId: number, request: Record<string, unknown>) =>
  invoke<T>(Invokes.VideoInstallFrame, {
    sessionId: await wireEditorSessionId(sessionId),
    request,
  });

export const clearSessionCaches = () => resettingPatchCache<void>('clear_session_caches');

export interface AdjustmentsPayload {
  payload: any;
  markSent(): void;
}

export const prepareAdjustmentsPayload = (adjustments: Adjustments): AdjustmentsPayload => {
  const epoch = sentEpoch;
  const { lensBlurDepthMap, fogDepthMap, motionBlurDepthMap, relightNormalMap, aiPatches, ...rest } = adjustments;
  const payload: any = structuredClone(rest);
  payload.aiPatches = Array.isArray(aiPatches)
    ? aiPatches.map(({ patchData, ...patch }: any) => ({ ...structuredClone(patch), patchData }))
    : aiPatches;

  const { patchesSentToBackend } = useEditorStore.getState();
  const newlySent = new Set<string>();

  const effectMaps: Record<string, unknown> = { lensBlurDepthMap, fogDepthMap, motionBlurDepthMap, relightNormalMap };
  const sentEffectMapIds: Record<string, number> = {};
  for (const key of EFFECT_MAP_KEYS) {
    const value = effectMaps[key];
    if (typeof value === 'string' && value.length > 0) {
      const id = getEffectMapId(value);
      const marker = `effectMap:${id}`;
      if (patchesSentToBackend.has(marker)) {
        payload[key] = `${CACHED_EFFECT_MAP_PREFIX}${id}`;
      } else {
        payload[key] = value;
        sentEffectMapIds[key] = id;
        newlySent.add(marker);
      }
    } else if (value !== undefined) {
      payload[key] = value;
    }
  }
  if (Object.keys(sentEffectMapIds).length > 0) {
    payload.effectMapIds = sentEffectMapIds;
  }

  const processSubMasks = (subMasks: any[]) => {
    if (!Array.isArray(subMasks)) return;
    subMasks.forEach((sm: any) => {
      if (sm.id && sm.parameters) {
        const keys = ['mask_data_base64', 'maskDataBase64'];
        let foundMaskData = false;

        for (const key of keys) {
          if (sm.parameters[key] !== undefined && sm.parameters[key] !== null) {
            foundMaskData = true;
            if (patchesSentToBackend.has(sm.id)) {
              sm.parameters[key] = null;
            }
          }
        }
        if (foundMaskData && !patchesSentToBackend.has(sm.id)) {
          newlySent.add(sm.id);
        }
      }
    });
  };

  if (payload.aiPatches && Array.isArray(payload.aiPatches)) {
    payload.aiPatches.forEach((p: any) => {
      if (p.id && p.patchData && !p.isLoading) {
        if (patchesSentToBackend.has(p.id)) {
          p.patchData = null;
        } else {
          newlySent.add(p.id);
        }
      }
      if (p.subMasks) processSubMasks(p.subMasks);
    });
  }

  if (payload.masks && Array.isArray(payload.masks)) {
    payload.masks.forEach((container: any) => {
      if (container.subMasks) processSubMasks(container.subMasks);
    });
  }

  return {
    payload,
    markSent: () => {
      if (epoch !== sentEpoch || cacheResets > 0) return;
      const sent = useEditorStore.getState().patchesSentToBackend;
      newlySent.forEach((id) => sent.add(id));
    },
  };
};

export const samplePreviewArea = async (
  adjustments: Adjustments,
  x: number,
  y: number,
  radius: number,
  hsl: boolean,
) => {
  const { payload, markSent } = prepareAdjustmentsPayload(adjustments);
  const probe = await invoke<ArrayBuffer>(Invokes.SamplePreviewArea, { jsAdjustments: payload, x, y, radius, hsl });
  markSent();
  return new Uint8Array(probe);
};
