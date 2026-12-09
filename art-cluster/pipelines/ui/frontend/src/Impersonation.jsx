import React, { useRef, useState } from 'react';
import { UserMenu as PreferencesUserMenu } from './UserPreferences';
import { changeImpersonation } from './impersonation';

export function ImpersonationBanner({ session, request }) {
  const [pending, setPending] = useState(false);
  const [error, setError] = useState('');
  if (!session?.canImpersonate || !session.impersonatingGroup) return null;
  return <div className="impersonation-banner" role="status">
    <span>Impersonating: <strong>{session.impersonatingGroup}</strong></span>
    <button type="button" disabled={pending} onClick={async () => {
      setPending(true);
      setError('');
      try { await changeImpersonation(request, session, null); }
      catch (cause) { setError(cause.message); setPending(false); }
    }}>{pending ? 'Stopping…' : 'Stop impersonating'}</button>
    {error && <span role="alert">{error}</span>}
  </div>;
}

export default function UserMenu({ session, request, onPreferences, disabled = false }) {
  const menu = useRef(null);
  const [selection, setSelection] = useState('');
  const [pending, setPending] = useState(false);
  const [error, setError] = useState('');
  if (!session?.canImpersonate) return <PreferencesUserMenu user={session?.user || 'OpenShift user'} onPreferences={onPreferences} disabled={disabled} />;
  const group = session.impersonationGroups.includes(selection) ? selection : session.impersonatingGroup || session.impersonationGroups[0] || '';
  return <details ref={menu} className="user-menu" onKeyDown={(event) => {
    if (event.key === 'Escape') { menu.current.open = false; menu.current.querySelector('summary').focus(); }
  }}>
    <summary id="user-menu-trigger" aria-label={`${session.user} account menu`}><span>{session.user}</span><span aria-hidden="true">▾</span></summary>
    <div className="user-menu-panel">
      <span className="user-menu-caption">Signed in as</span>
      <div className="user-menu-identity"><strong>{session.user}</strong><span>ART member</span></div>
      <button type="button" className="user-preferences-action" onClick={() => { menu.current.open = false; onPreferences(); }}>Preferences</button>
      <form onSubmit={async (event) => {
        event.preventDefault();
        setPending(true);
        setError('');
        try { await changeImpersonation(request, session, group); }
        catch (cause) { setError(cause.message); setPending(false); }
      }}>
        <label>Impersonate tenant group
          <select value={group} onChange={(event) => setSelection(event.target.value)} disabled={pending}>
            {session.impersonationGroups.map((name) => <option key={name} value={name}>{name}</option>)}
          </select>
        </label>
        <p>Impersonate this tenant group’s access.</p>
        <button type="submit" disabled={pending || !session.impersonationGroups.length}>{pending ? 'Starting…' : 'Start impersonating'}</button>
        {error && <p role="alert">{error}</p>}
      </form>
    </div>
  </details>;
}
