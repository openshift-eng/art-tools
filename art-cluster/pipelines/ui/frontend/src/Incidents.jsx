import React, { useId, useState } from 'react';
import { Alert, Button, Label, Title } from '@patternfly/react-core';
import { incidentActivityTime, linkifyText, sortIncidentsNewestFirst } from './incidentUtils';

const statusLabels = {
  investigating: 'Investigating',
  identified: 'Identified',
  monitoring: 'Monitoring',
  resolved: 'Resolved',
  deleted: 'Deleted',
};

const severityColors = { danger: 'red', warning: 'orange', info: 'blue' };
const severityLabels = { danger: 'Critical', warning: 'Warning', info: 'Information' };
const emptyForm = { title: '', message: '', severity: 'warning', status: 'investigating', description: '', links: [], showOnBanner: true, updateNote: '' };

export function buildIncidentPayload(form, isUpdate) {
  const payload = { ...form, updateNote: form.updateNote.trim() };
  if (!isUpdate) delete payload.updateNote;
  return payload;
}

function formatDate(value) {
  if (!value) return null;
  const date = new Date(value);
  return Number.isNaN(date.getTime()) ? value : date.toLocaleString(undefined, {
    year: 'numeric', month: 'short', day: 'numeric', hour: 'numeric', minute: '2-digit', timeZoneName: 'short',
  });
}

function formatDuration({ started, resolvedAt }) {
  const minutes = Math.floor((Date.parse(resolvedAt) - Date.parse(started)) / 60000);
  if (!Number.isFinite(minutes) || minutes < 0) return '';
  const days = Math.floor(minutes / 1440);
  const hours = Math.floor(minutes / 60) % 24;
  return [days && `${days}d`, hours && `${hours}h`, minutes % 60 && `${minutes % 60}m`].filter(Boolean).join(' ') || '0m';
}

function LinkedText({ value }) {
  return linkifyText(value).map((part, index) => typeof part === 'string'
    ? part
    : <React.Fragment key={`${part.url}-${index}`}><a href={part.url} target="_blank" rel="noopener noreferrer">{part.url}</a>{part.suffix}</React.Fragment>);
}

function IncidentRow({ incident, expanded, onToggle, canManage, onEdit, onClose, onDelete, busy }) {
  const detailsId = useId();
  const timestamp = incidentActivityTime(incident);
  const activity = timestamp && new Date(timestamp);
  const duration = formatDuration(incident);
  const started = formatDate(incident.started);
  const updated = formatDate(incident.updated);
  const resolved = formatDate(incident.resolvedAt);
  const deleted = formatDate(incident.deletedAt);
  const actionable = !['resolved', 'deleted'].includes(incident.status);
  const history = [...(incident.history || [])].sort((left, right) => {
    const leftTime = Date.parse(left.timestamp) || 0;
    const rightTime = Date.parse(right.timestamp) || 0;
    return leftTime - rightTime;
  });
  const statusColor = incident.status === 'resolved' ? 'green' : actionable ? severityColors[incident.severity] : 'grey';

  return <li className={`incident-row severity-${incident.severity}`}>
    <div className="incident-date">
      {activity ? <time dateTime={timestamp}>
        <strong>{activity.toLocaleDateString(undefined, { month: 'short', day: 'numeric' })}</strong>
        <span>{activity.toLocaleTimeString(undefined, { hour: 'numeric', minute: '2-digit' })}</span>
        <span>{activity.getFullYear()}</span>
      </time> : 'Date unavailable'}
    </div>
    <div className={`incident-entry${expanded ? ' is-expanded' : ''}`}>
      <button type="button" className="incident-summary" aria-expanded={expanded} aria-controls={detailsId} onClick={onToggle}>
        <span className="incident-title">{incident.title}</span>
        <Label className="incident-status" color={statusColor} isCompact>{statusLabels[incident.status] || incident.status}</Label>
        <span className="incident-chevron" aria-hidden="true" />
        <span className="incident-summary-meta">
          <span className="incident-severity">{severityLabels[incident.severity]}</span>
          {duration && <span>{duration}</span>}
          {history.length > 0 && <span>{history.length} {history.length === 1 ? 'update' : 'updates'}</span>}
        </span>
      </button>
      <div className="incident-details" id={detailsId} hidden={!expanded}>
        <p>{incident.message}</p>
        {incident.description && <p>{incident.description}</p>}
        {incident.links?.length > 0 && <div className="incident-links">{incident.links.map((link) =>
          <a key={`${link.label}-${link.url}`} href={link.url} target="_blank" rel="noopener noreferrer">{link.label}</a>
        )}</div>}
        <div className="incident-meta">
          {started && <span>Started <time dateTime={incident.started}>{started}</time></span>}
          {updated && <span>Last updated <time dateTime={incident.updated}>{updated}</time></span>}
          {resolved && <span>Closed <time dateTime={incident.resolvedAt}>{resolved}</time></span>}
          {deleted && <span>Deleted <time dateTime={incident.deletedAt}>{deleted}</time></span>}
        </div>
        {history.length > 0 && <ol className="incident-history" role="list" aria-label="Incident updates">
          {history.map((entry, index) => <li key={`${entry.timestamp}-${index}`}>
            <time dateTime={entry.timestamp || undefined}>{formatDate(entry.timestamp) || 'Time unavailable'}</time>
            <div className="incident-history-note">
              <strong><LinkedText value={entry.note} /></strong>
              {entry.details && <p><LinkedText value={entry.details} /></p>}
            </div>
          </li>)}
        </ol>}
        {canManage && incident.status !== 'deleted' && <div className="incident-actions">
          {actionable && <Button variant="secondary" onClick={() => onEdit(incident)}>Edit</Button>}
          {incident.status === 'resolved' && <Button variant="secondary" onClick={() => onEdit(incident)}>Reopen incident</Button>}
          {actionable && <Button variant="secondary" isDisabled={busy} onClick={() => onClose(incident)}>{busy ? 'Closing…' : 'Close incident'}</Button>}
          <Button variant="secondary" isDisabled={busy} onClick={() => onDelete(incident)}>{busy ? 'Updating…' : 'Delete incident'}</Button>
        </div>}
      </div>
    </div>
  </li>;
}

function IncidentTimeline({ title, incidents, expandFirst = true, busyId, ...rowProps }) {
  const headingId = useId();
  const [selectedId, setSelectedId] = useState();
  const hasSelection = selectedId === null || incidents.some((incident) => incident.id === selectedId);
  const expandedId = hasSelection ? selectedId : expandFirst ? incidents[0]?.id : null;
  return <section className="incident-timeline-section" aria-labelledby={headingId}>
    <h2 id={headingId}>{title}</h2>
    <ol className="incident-timeline" role="list">
      {incidents.map((incident) => <IncidentRow
        key={incident.id}
        incident={incident}
        expanded={incident.id === expandedId}
        onToggle={() => setSelectedId(incident.id === expandedId ? null : incident.id)}
        busy={busyId === incident.id}
        {...rowProps}
      />)}
    </ol>
  </section>;
}

export function IncidentEditor({ incident, csrfToken, request, onChange, onClose }) {
  const reopening = incident?.status === 'resolved';
  const [form, setForm] = useState(() => incident ? {
    title: incident.title,
    message: incident.message,
    severity: incident.severity,
    status: incident.status === 'resolved' ? 'investigating' : incident.status,
    description: incident.description || '',
    links: incident.links || [],
    showOnBanner: incident.showOnBanner !== false,
    updateNote: '',
  } : { ...emptyForm, links: [] });
  const [saving, setSaving] = useState(false);
  const [error, setError] = useState('');

  const update = (key, value) => setForm((current) => ({ ...current, [key]: value }));
  const updateLink = (index, key, value) => setForm((current) => ({
    ...current,
    links: current.links.map((link, linkIndex) => linkIndex === index ? { ...link, [key]: value } : link),
  }));

  const submit = async (event) => {
    event.preventDefault();
    setError('');
    const links = form.links.map((link) => ({ label: link.label.trim(), url: link.url.trim() })).filter((link) => link.label || link.url);
    if (links.some((link) => !link.label || !link.url)) {
      setError('Add both a label and URL for each incident link.');
      return;
    }
    if (incident && !form.updateNote.trim()) {
      setError('Add a short update note before saving.');
      return;
    }
    setSaving(true);
    try {
      const url = incident ? `/api/incidents/${encodeURIComponent(incident.id)}` : '/api/incidents';
      const payload = buildIncidentPayload({ ...form, links }, Boolean(incident));
      const result = await request(url, {
        method: incident ? 'PUT' : 'POST',
        headers: { 'Content-Type': 'application/json', 'X-CSRF-Token': csrfToken },
        body: JSON.stringify(payload),
      });
      onChange(result);
      onClose();
    } catch (cause) {
      setError(cause.message);
    } finally {
      setSaving(false);
    }
  };

  return <div className="modal-backdrop" role="presentation" onMouseDown={(event) => event.target === event.currentTarget && onClose()}>
    <div className="modal" role="dialog" aria-modal="true" aria-label={incident ? 'Edit incident' : 'Create incident'}>
      <div className="modal-header">
        <div><div className="eyebrow">SERVICE STATUS</div><h2>{reopening ? 'Reopen incident' : incident ? 'Update incident' : 'Report an incident'}</h2><p>Changes appear in the banner and incident list.</p></div>
        <button className="close" type="button" onClick={onClose} aria-label="Close">×</button>
      </div>
      <form onSubmit={submit}>
        <div className="modal-body">
          <label className="field"><span className="field-label">Title</span><input maxLength={160} required value={form.title} onChange={(event) => update('title', event.target.value)} /></label>
          <label className="field"><span className="field-label">Banner message</span><input maxLength={240} required value={form.message} onChange={(event) => update('message', event.target.value)} /></label>
          <label className="incident-banner-toggle"><input type="checkbox" checked={form.showOnBanner} onChange={(event) => update('showOnBanner', event.target.checked)} /><span><strong>Show in banner</strong><small>Turn this off to keep the incident in the Incidents tab without showing it across pages.</small></span></label>
          <div className="incident-form-row">
            <label className="field"><span className="field-label">Severity</span><select value={form.severity} onChange={(event) => update('severity', event.target.value)}><option value="info">Information</option><option value="warning">Warning</option><option value="danger">Critical</option></select></label>
            <label className="field"><span className="field-label">Status</span><select value={form.status} onChange={(event) => update('status', event.target.value)}><option value="investigating">Investigating</option><option value="identified">Identified</option><option value="monitoring">Monitoring</option></select></label>
          </div>
          {incident && <label className="field"><span className="field-label">Update note</span><input maxLength={500} required value={form.updateNote} onChange={(event) => update('updateNote', event.target.value)} placeholder="Short title for this update" /></label>}
          <label className="field"><span className="field-label">{incident ? 'Update details' : 'Details'}</span><textarea rows={4} maxLength={4000} value={form.description} onChange={(event) => update('description', event.target.value)} placeholder={incident ? 'Explain what changed' : ''} /></label>
          <div className="field">
            <span className="field-label">Slack or ticket links</span>
            {form.links.map((link, index) => <div className="incident-link-form" key={index}>
              <input aria-label={`Link ${index + 1} label`} placeholder="Slack thread or ticket" maxLength={80} value={link.label} onChange={(event) => updateLink(index, 'label', event.target.value)} />
              <input aria-label={`Link ${index + 1} URL`} type="url" placeholder="https://…" value={link.url} onChange={(event) => updateLink(index, 'url', event.target.value)} />
              <Button type="button" variant="link" onClick={() => update('links', form.links.filter((_item, linkIndex) => linkIndex !== index))}>Remove</Button>
            </div>)}
            {form.links.length < 10 && <Button type="button" variant="link" onClick={() => update('links', [...form.links, { label: '', url: '' }])}>Add a link</Button>}
          </div>
          {error && <Alert variant="danger" title={error} className="notice" />}
        </div>
        <div className="modal-footer"><Button type="button" variant="secondary" onClick={onClose}>Cancel</Button><Button type="submit" variant="primary" isDisabled={saving || !csrfToken}>{saving ? 'Saving…' : reopening ? 'Reopen incident' : incident ? 'Save changes' : 'Create incident'}</Button></div>
      </form>
    </div>
  </div>;
}

export default function Incidents({ incidents = [], canManage = false, csrfToken, error, onChange, request }) {
  const ordered = sortIncidentsNewestFirst(incidents);
  const active = ordered.filter((incident) => !['resolved', 'deleted'].includes(incident.status));
  const history = ordered.filter((incident) => ['resolved', 'deleted'].includes(incident.status));
  const [editor, setEditor] = useState(null);
  const [busyId, setBusyId] = useState('');
  const [actionError, setActionError] = useState('');

  const closeIncident = async (incident) => {
    setActionError('');
    setBusyId(incident.id);
    try {
      const result = await request(`/api/incidents/${encodeURIComponent(incident.id)}/close`, {
        method: 'POST', headers: { 'X-CSRF-Token': csrfToken },
      });
      onChange(result);
    } catch (cause) {
      setActionError(cause.message);
    } finally {
      setBusyId('');
    }
  };

  const deleteIncident = async (incident) => {
    setActionError('');
    setBusyId(incident.id);
    try {
      const result = await request(`/api/incidents/${encodeURIComponent(incident.id)}`, {
        method: 'DELETE', headers: { 'X-CSRF-Token': csrfToken },
      });
      onChange(result);
    } catch (cause) {
      setActionError(cause.message);
    } finally {
      setBusyId('');
    }
  };

  const rowProps = { canManage, onEdit: setEditor, onClose: closeIncident, onDelete: deleteIncident, busyId };

  return <>
    <div className="page-heading incident-page-heading">
      <Title headingLevel="h1" size="2xl">Incidents</Title>
      <div className="incident-heading-actions">
        {!error && <Label color={active.length ? 'orange' : 'green'}>{active.length ? `${active.length} active` : 'No active incidents'}</Label>}
        {canManage && <Button variant="primary" onClick={() => setEditor({ ...emptyForm, links: [] })}>Create incident</Button>}
      </div>
    </div>
    {(error || actionError) && <Alert variant="danger" title={error ? 'Incident information could not be loaded' : 'Incident update failed'} className="notice">{error || actionError}</Alert>}
    {active.length > 0 && <IncidentTimeline title="Active incidents" incidents={active} {...rowProps} />}
    {history.length > 0 && <IncidentTimeline title="Incident history" incidents={history} expandFirst={active.length === 0} {...rowProps} />}
    {editor && <IncidentEditor incident={editor.id ? editor : null} csrfToken={csrfToken} request={request} onChange={onChange} onClose={() => setEditor(null)} />}
  </>;
}
