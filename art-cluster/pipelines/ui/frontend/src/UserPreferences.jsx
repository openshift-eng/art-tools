import React, { useEffect, useRef, useState } from 'react';
import { saveDefaultTenant } from './preferences.js';

export function PreferencesDialog({ user, cluster, namespaces, defaultTenant, onSave, onClose, loading = false }) {
  const dialog = useRef(null);
  const [tenant, setTenant] = useState(null);
  const effectiveTenant = namespaces.length === 1 ? namespaces[0] : tenant ?? defaultTenant;
  const [error, setError] = useState('');
  useEffect(() => {
    const element = dialog.current;
    const previousFocus = document.getElementById('user-menu-trigger') || document.activeElement;
    element.showModal();
    return () => { element.close(); previousFocus?.focus(); };
  }, []);
  const trapFocus = (event) => {
    if (event.key !== 'Tab') return;
    const controls = [...dialog.current.querySelectorAll('button:not([disabled]), select:not([disabled])')];
    const first = controls[0];
    const last = controls.at(-1);
    if (event.shiftKey && document.activeElement === first) { event.preventDefault(); last?.focus(); }
    else if (!event.shiftKey && document.activeElement === last) { event.preventDefault(); first?.focus(); }
  };
  const save = (event) => {
    event.preventDefault();
    if (effectiveTenant && !namespaces.includes(effectiveTenant)) {
      setError('That tenant is no longer available. Choose another tenant.');
      return;
    }
    try {
      saveDefaultTenant(window.localStorage, user, cluster, effectiveTenant);
      onSave(effectiveTenant);
    } catch {
      setError('Your browser could not save this preference. Allow site storage and try again.');
    }
  };
  return <dialog ref={dialog} className="modal preferences-dialog" aria-labelledby="preferences-title" aria-describedby="preferences-description" onCancel={onClose} onKeyDown={trapFocus}>
    <div className="modal-header"><div><h2 id="preferences-title">Preferences</h2><p id="preferences-description">Choose how ART Pipelines opens for you.</p></div><button className="close" type="button" aria-label="Close preferences" onClick={onClose}>×</button></div>
    <form onSubmit={save}>
      <div className="modal-body">
        <label className="field"><span id="default-tenant-label" className="field-label">Default tenant</span>
          {namespaces.length > 1 ? <select value={effectiveTenant} onChange={(event) => setTenant(event.target.value)} aria-labelledby="default-tenant-label" aria-describedby="default-tenant-hint" autoFocus>
            <option value="">All accessible tenants</option>
            {namespaces.map((name) => <option key={name} value={name}>{name}</option>)}
          </select> : <span aria-labelledby="default-tenant-label">{loading ? 'Loading tenants…' : namespaces.length === 1 ? effectiveTenant : 'No accessible tenants'}</span>}
          <span id="default-tenant-hint" className="field-hint">Applies when saved and when opening Pipelines without a tenant filter.</span>
        </label>
        <section className="preferences-note"><h3>Your links still take priority</h3><p>Links to a specific tenant or PipelineRun open the linked resource, even when your default is different.</p></section>
        <p className="muted preferences-storage">Saved for your account in this browser. Set it separately on other browsers or devices.</p>
        {error && <p className="preferences-error" role="alert">{error}</p>}
      </div>
      <div className="modal-footer"><button type="button" className="pf-v6-c-button pf-m-secondary" onClick={onClose}>Cancel</button><button type="submit" className="pf-v6-c-button pf-m-primary" disabled={namespaces.length === 0}>Save preferences</button></div>
    </form>
  </dialog>;
}

export function UserMenu({ user, onPreferences, disabled = false }) {
  const [open, setOpen] = useState(false);
  const root = useRef(null);
  const trigger = useRef(null);
  const item = useRef(null);
  useEffect(() => {
    if (!open) return undefined;
    item.current?.focus();
    const outside = (event) => { if (!root.current?.contains(event.target)) setOpen(false); };
    document.addEventListener('pointerdown', outside);
    return () => document.removeEventListener('pointerdown', outside);
  }, [open]);
  const close = () => { setOpen(false); trigger.current?.focus(); };
  return <div className="user-menu" ref={root} onBlur={(event) => {
    if (!event.currentTarget.contains(event.relatedTarget)) setOpen(false);
  }} onKeyDown={(event) => {
    if (event.key === 'Escape') { event.preventDefault(); close(); }
    if (['ArrowDown', 'ArrowUp', 'Home', 'End'].includes(event.key)) {
      event.preventDefault();
      if (open) item.current?.focus(); else setOpen(true);
    }
  }}>
    <button id="user-menu-trigger" ref={trigger} type="button" className="user-menu-trigger" disabled={disabled} aria-label={`User menu for ${user}`} aria-haspopup="menu" aria-expanded={open} aria-controls={open ? 'user-menu-options' : undefined} onClick={() => setOpen(!open)}><span>{user}</span><span aria-hidden="true">▾</span></button>
    {open && <div id="user-menu-options" className="user-menu-options" role="menu" aria-label="User menu"><button ref={item} role="menuitem" type="button" onClick={() => { close(); onPreferences(); }}>Preferences</button></div>}
  </div>;
}
