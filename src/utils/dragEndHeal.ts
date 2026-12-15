/**
 * Fork hook for App's DndContext `onDragStart` (see docs/UPSTREAM_TOUCHES.md).
 *
 * dnd-kit 6.3.1's PointerSensor attaches its `pointerup`/`pointercancel` listeners to the element
 * the drag started on. On Android touch that element can be re-rendered or the cancel swallowed
 * after activation (reproduced on a Galaxy Tab S11), so dnd-kit never hears the end: its sensor
 * stays attached, its active-drag ref stays set (refusing every new drag), and the `CursorChip`
 * overlay follows every touch forever, across views.
 *
 * Armed at drag start, a capture-phase window listener waits for the next pointer end. dnd-kit's
 * own handlers run in that same dispatch, so a healthy end/cancel has already cleared the drag by
 * the time the deferred check runs and the heal is a no-op. A stuck drag is cancelled, never
 * dropped, so a stray tap cannot start a Move: a synthetic window `visibilitychange` reaches the
 * sensor's window listener (`handleCancel`), which detaches it and fires `onDragCancel`. If no
 * sensor is left to hear it, `reset` clears the app's drag state directly.
 */
export function armDragEndHeal(isDragging: () => boolean, reset: () => void) {
  const heal = () => {
    window.removeEventListener('pointerup', heal, true);
    window.removeEventListener('pointercancel', heal, true);
    window.setTimeout(() => {
      if (!isDragging()) return;
      window.dispatchEvent(new Event('visibilitychange'));
      if (isDragging()) reset();
    }, 0);
  };
  window.addEventListener('pointerup', heal, true);
  window.addEventListener('pointercancel', heal, true);
}
