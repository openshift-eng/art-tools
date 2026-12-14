import React, { useEffect, useRef } from 'react';

export default function AccountDialog({ title, titleId, description, descriptionId, className = '', busy = false, onClose, children }) {
  const dialog = useRef(null);
  useEffect(() => {
    const element = dialog.current;
    const previousFocus = document.activeElement;
    element.showModal();
    element.querySelector('select:not([disabled])')?.focus();
    return () => { element.close(); previousFocus?.focus(); };
  }, []);
  const trapFocus = (event) => {
    if (event.key !== 'Tab') return;
    const controls = [...dialog.current.querySelectorAll('button:not([disabled]), select:not([disabled])')];
    const first = controls[0];
    const last = controls.at(-1);
    if (!first) { event.preventDefault(); return; }
    if (event.shiftKey && document.activeElement === first) { event.preventDefault(); last.focus(); }
    else if (!event.shiftKey && document.activeElement === last) { event.preventDefault(); first.focus(); }
  };
  return <dialog ref={dialog} className={`modal account-dialog ${className}`} aria-labelledby={titleId} aria-describedby={description ? descriptionId : undefined} aria-busy={busy || undefined} onCancel={(event) => {
    event.preventDefault();
    if (!busy) onClose();
  }} onKeyDown={trapFocus}>
    <div className="modal-header"><h2 id={titleId}>{title}</h2><button className="close" type="button" aria-label={`Close ${title.toLowerCase()}`} disabled={busy} onClick={onClose}>×</button></div>
    {description && <p id={descriptionId} className="account-dialog-description">{description}</p>}
    {children}
  </dialog>;
}
