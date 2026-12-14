import type { ReactNode } from 'react';
import { createPortal } from 'react-dom';
import { AnimatePresence, motion } from 'framer-motion';
import { useModalGate } from '../../../store/useUIStore';
import { modalRoot } from '../../../utils/modalRoot';

interface FolderDrawerProps {
  isOpen: boolean;
  onClose: () => void;
  children: ReactNode;
}

export default function FolderDrawer({ isOpen, onClose, children }: FolderDrawerProps) {
  useModalGate(isOpen, onClose);

  if (typeof document === 'undefined') return null;

  return createPortal(
    <AnimatePresence>
      {isOpen && (
        <div className="fixed inset-0 z-45 flex">
          <motion.div
            className="absolute inset-0 bg-black/60 backdrop-blur-xs"
            initial={{ opacity: 0 }}
            animate={{ opacity: 1 }}
            exit={{ opacity: 0 }}
            transition={{ duration: 0.18 }}
            onClick={onClose}
          />
          <motion.aside
            className="relative z-10 my-2 ml-2 w-[min(88vw,360px)] max-w-full bg-bg-secondary rounded-lg border border-border-color/40 shadow-2xl flex flex-col overflow-hidden"
            initial={{ x: '-105%' }}
            animate={{ x: 0 }}
            exit={{ x: '-105%' }}
            transition={{ type: 'spring', stiffness: 420, damping: 36 }}
          >
            {children}
          </motion.aside>
        </div>
      )}
    </AnimatePresence>,
    modalRoot(),
  );
}
