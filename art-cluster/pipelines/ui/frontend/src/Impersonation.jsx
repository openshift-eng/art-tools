import React, { useState } from 'react';
import { UserMenu as PreferencesUserMenu } from './UserPreferences';
import { changeImpersonation } from './impersonation';
import AccountDialog from './AccountDialog';
import Alert from './CompactAlert';

export function ImpersonationBanner({ session, request }) {
  const [pending, setPending] = useState(false);
  const [error, setError] = useState('');
  if (!session?.canImpersonate || !session.impersonatingGroup) return null;
  return <>
    <Alert variant="warning" className="impersonation-banner" title={<>Impersonating: <strong>{session.impersonatingGroup}</strong></>} actionLinks={<button type="button" disabled={pending} onClick={async () => {
      setPending(true);
      setError('');
      try { await changeImpersonation(request, session, null); }
      catch (cause) { setError(cause.message); setPending(false); }
    }}>{pending ? 'Stopping…' : 'Stop impersonating'}</button>} />
    {error && <Alert variant="danger" className="impersonation-error" title={error} />}
  </>;
}

export default function UserMenu({ session, request, onPreferences, disabled = false }) {
  const [impersonationOpen, setImpersonationOpen] = useState(false);
  return <>
    <PreferencesUserMenu user={session?.user || 'OpenShift user'} onPreferences={onPreferences} onImpersonate={session?.canImpersonate ? () => setImpersonationOpen(true) : undefined} disabled={disabled} />
    {session?.canImpersonate && impersonationOpen && <ImpersonationDialog session={session} request={request} onClose={() => setImpersonationOpen(false)} />}
  </>;
}

export function ImpersonationDialog({ session, request, onClose }) {
  const [selection, setSelection] = useState('');
  const [pending, setPending] = useState(false);
  const [error, setError] = useState('');
  const group = session.impersonationGroups.includes(selection) ? selection : session.impersonationGroups.includes(session.impersonatingGroup) ? session.impersonatingGroup : session.impersonationGroups[0] || '';
  return <AccountDialog title="Impersonate tenant group" titleId="impersonation-title" description="Preview this group’s access." descriptionId="impersonation-description" busy={pending} onClose={onClose}>
    <form onSubmit={async (event) => {
      event.preventDefault();
      if (pending || !session.impersonationGroups.includes(group)) return;
      setPending(true);
      setError('');
      try { await changeImpersonation(request, session, group); }
      catch (cause) { setError(cause.message); setPending(false); }
    }}>
      <div className="modal-body">
        <label className="field"><span className="field-label">Tenant group</span>
          <select value={group} onChange={(event) => setSelection(event.target.value)} disabled={pending || !session.impersonationGroups.length} autoFocus>
            {session.impersonationGroups.map((name) => <option key={name} value={name}>{name}</option>)}
          </select>
        </label>
        {!session.impersonationGroups.length && <p className="muted">No tenant groups available.</p>}
        {error && <Alert variant="danger" title={error} />}
      </div>
      <div className="modal-footer"><button type="button" className="pf-v6-c-button pf-m-secondary" disabled={pending} onClick={onClose}>Cancel</button><button type="submit" className="pf-v6-c-button pf-m-primary" disabled={pending || !group || !session.impersonationGroups.length}>{pending ? 'Starting…' : 'Start impersonating'}</button></div>
    </form>
  </AccountDialog>;
}
