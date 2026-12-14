import React, { useEffect, useRef, useState } from 'react';
import { saveDefaultTenant } from './preferences.js';
import AccountDialog from './AccountDialog';
import Alert from './CompactAlert';
import TimeDisplay, { useTimePreferences } from './TimeDisplay';

export function PreferencesDialog({ user, cluster, namespaces, defaultTenant, onSave, onClose, loading = false }) {
  const { displayTimezone, setDisplayTimezone, now } = useTimePreferences();
  const [timezone, setTimezone] = useState(displayTimezone);
  const [tenant, setTenant] = useState(null);
  const originalTenant = useRef(defaultTenant);
  const effectiveTenant = namespaces.length === 1 ? namespaces[0] : tenant ?? defaultTenant;
  const [error, setError] = useState('');
  const save = (event) => {
    event.preventDefault();
    if (tenant !== null && effectiveTenant && !namespaces.includes(effectiveTenant)) {
      setError('That tenant is no longer available. Choose another tenant.');
      return;
    }
    let tenantSaved = false;
    try {
      if (tenant !== null) {
        saveDefaultTenant(window.localStorage, user, cluster, effectiveTenant);
        tenantSaved = true;
      }
      window.localStorage.setItem('art-pipelines-timezone', timezone);
      setDisplayTimezone(timezone);
      onSave(tenant === null ? defaultTenant : effectiveTenant, { tenantChanged: tenant !== null && effectiveTenant !== originalTenant.current });
    } catch {
      if (tenantSaved) onSave(effectiveTenant, { partial: true });
      setError(tenantSaved ? 'Default tenant saved. Your browser could not save the time preference. Allow site storage and try again.' : 'Your browser could not save this preference. Allow site storage and try again.');
    }
  };
  return <AccountDialog title="Preferences" titleId="preferences-title" className="preferences-dialog" onClose={onClose}>
    <form onSubmit={save}>
      <div className="modal-body">
        <label className="field"><span id="default-tenant-label" className="field-label">Default tenant</span>
          {namespaces.length > 1 ? <select value={effectiveTenant} onChange={(event) => setTenant(event.target.value)} aria-labelledby="default-tenant-label" autoFocus>
            <option value="">All accessible tenants</option>
            {namespaces.map((name) => <option key={name} value={name}>{name}</option>)}
          </select> : <span aria-labelledby="default-tenant-label">{loading ? 'Loading tenants…' : namespaces.length === 1 ? effectiveTenant : 'No accessible tenants'}</span>}
        </label>
        <label className="field time-preference"><span className="field-label" id="time-display-label">Time display</span>
          <select value={timezone} onChange={(event) => setTimezone(event.target.value)} aria-labelledby="time-display-label">
            <option value="local">Local time · {Intl.DateTimeFormat().resolvedOptions().timeZone}</option>
            <option value="UTC">UTC · Coordinated Universal Time</option>
          </select>
          <span className="field-hint">Applies to all pages. Timestamps include relative ages.</span>
          <span className="time-preference-preview">Preview <TimeDisplay value={now - 7200000} displayTimezone={timezone} /></span>
        </label>
        {error && <Alert variant="danger" title={error} />}
      </div>
      <div className="modal-footer"><button type="button" className="pf-v6-c-button pf-m-secondary" onClick={onClose}>Cancel</button><button type="submit" className="pf-v6-c-button pf-m-primary" disabled={namespaces.length === 0}>Save preferences</button></div>
    </form>
  </AccountDialog>;
}

function MenuIcon({ impersonation = false }) {
  return <svg viewBox="0 0 24 24" fill="none" stroke="currentColor" strokeWidth="1.7" strokeLinecap="round" strokeLinejoin="round" aria-hidden="true">
    {impersonation ? <><circle cx="9" cy="8" r="3" /><path d="M3 21v-3a6 6 0 0 1 12 0v3M16 5a3 3 0 0 1 0 6M21 21v-3a6 6 0 0 0-4-5.65" /></> : <><path d="M4 7h8m6 0h2M4 17h2m6 0h8" /><circle cx="15" cy="7" r="3" /><circle cx="9" cy="17" r="3" /></>}
  </svg>;
}

export function UserMenu({ user, onPreferences, onImpersonate, disabled = false }) {
  const [open, setOpen] = useState(false);
  const root = useRef(null);
  const trigger = useRef(null);
  const initialItem = useRef(0);
  useEffect(() => {
    if (!open) return undefined;
    root.current.querySelectorAll('[role="menuitem"]')[initialItem.current]?.focus();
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
      const items = [...root.current.querySelectorAll('[role="menuitem"]')];
      if (!open) { initialItem.current = ['ArrowUp', 'End'].includes(event.key) && onImpersonate ? 1 : 0; setOpen(true); }
      else {
        const index = items.indexOf(document.activeElement);
        const next = event.key === 'Home' ? 0 : event.key === 'End' ? items.length - 1 : (index + (event.key === 'ArrowUp' ? -1 : 1) + items.length) % items.length;
        items[next]?.focus();
      }
    }
  }}>
    <button id="user-menu-trigger" ref={trigger} type="button" className="user-menu-trigger" disabled={disabled} aria-label={`User menu for ${user}`} aria-haspopup="menu" aria-expanded={open} aria-controls={open ? 'user-menu-options' : undefined} onClick={() => { initialItem.current = 0; setOpen(!open); }}><span className="user-avatar" aria-hidden="true">{user.slice(0, 1).toUpperCase()}</span><span className="user-menu-name">{user}</span><span aria-hidden="true">▾</span></button>
    {open && <div className="user-menu-panel">
      <div className="user-menu-identity"><span className="user-avatar" aria-hidden="true">{user.slice(0, 1).toUpperCase()}</span><div><strong>{user}</strong>{onImpersonate && <span className="user-menu-role">ART member</span>}</div></div>
      <div id="user-menu-options" className="user-menu-options" role="menu" aria-label="User menu">
        <button role="menuitem" type="button" onClick={() => { close(); onPreferences(); }}><MenuIcon /><span>Preferences</span><span className="user-menu-chevron" aria-hidden="true">›</span></button>
        {onImpersonate && <button role="menuitem" type="button" onClick={() => { close(); onImpersonate(); }}><MenuIcon impersonation /><span>Impersonate tenant group</span><span className="user-menu-chevron" aria-hidden="true">›</span></button>}
      </div>
    </div>}
  </div>;
}
