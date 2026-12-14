import React, { useEffect, useState } from 'react';
import { sortIncidentsNewestFirst } from './incidentUtils';
import Alert from './CompactAlert';

export const INCIDENT_BANNER_CYCLE_MS = 8000;

export function activeBannerIncidents(incidents = []) {
  return sortIncidentsNewestFirst(incidents.filter((incident) =>
    !['resolved', 'deleted'].includes(incident.status) && incident.showOnBanner !== false
  ));
}

export function nextBannerIndex(index, count) {
  return count > 0 ? (index + 1) % count : 0;
}

export function startBannerCycle(advance, scheduler = window) {
  const timer = scheduler.setInterval(advance, INCIDENT_BANNER_CYCLE_MS);
  return () => scheduler.clearInterval(timer);
}

function previousBannerIndex(index, count) {
  return count > 0 ? (index - 1 + count) % count : 0;
}

function IncidentMessage({ message }) {
  const parts = [];
  let cursor = 0;
  for (const match of message.matchAll(/https?:\/\/[^\s<>"'`]+/g)) {
    let url = match[0];
    while (/[.,;:!?)}\]]$/.test(url)) {
      const closing = url.at(-1);
      const opening = { ')': '(', ']': '[', '}': '{' }[closing];
      if (opening && url.split(opening).length >= url.split(closing).length) break;
      url = url.slice(0, -1);
    }
    let hostname;
    try { hostname = new URL(url).hostname; } catch { continue; }
    parts.push(message.slice(cursor, match.index));
    parts.push(<a key={match.index} href={url} target="_blank" rel="noopener noreferrer">{hostname.endsWith('.slack.com') ? 'Slack thread' : hostname}</a>);
    cursor = match.index + url.length;
  }
  parts.push(message.slice(cursor));
  return parts;
}

export default function IncidentBanner({ incidents = [], error = '' }) {
  const candidates = activeBannerIncidents(incidents);
  const [selectedIndex, setSelectedIndex] = useState(0);
  const currentIndex = candidates.length ? selectedIndex % candidates.length : 0;
  const incident = candidates[currentIndex];
  const candidateKey = candidates.map((item) => item.id).join('|');

  useEffect(() => {
    setSelectedIndex(0);
  }, [candidateKey]);

  useEffect(() => {
    if (candidates.length < 2) return undefined;
    return startBannerCycle(() => {
      setSelectedIndex((index) => nextBannerIndex(index, candidates.length));
    });
  }, [candidateKey, candidates.length]);

  if (!incident) {
    if (!error) return null;
    return <Alert variant="info" className="incident-announcement incident-announcement-unavailable" title="Incident information is temporarily unavailable." />;
  }

  const severity = ['info', 'warning', 'danger'].includes(incident.severity) ? incident.severity : 'warning';
  return <Alert variant={severity} className={`incident-announcement severity-${severity}`} role="region" aria-label="Active incident announcements" title={<span className="incident-announcement-message" aria-live="polite"><IncidentMessage message={incident.message} /></span>} actionLinks={(incident.links?.length > 0 || candidates.length > 1) && <>
    {incident.links?.map((link) => <a key={`${incident.id}-${link.label}-${link.url}`} href={link.url} target="_blank" rel="noopener noreferrer">{link.label}</a>)}
    {candidates.length > 1 && <div className="incident-announcement-controls">
      <button type="button" aria-label="Previous incident" title="Previous incident" onClick={() => setSelectedIndex((index) => previousBannerIndex(index, candidates.length))}>‹</button>
      <span aria-live="polite">{currentIndex + 1} of {candidates.length}</span>
      <button type="button" aria-label="Next incident" title="Next incident" onClick={() => setSelectedIndex((index) => nextBannerIndex(index, candidates.length))}>›</button>
    </div>}
  </>} />;
}
