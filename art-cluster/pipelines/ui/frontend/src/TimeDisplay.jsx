import React, { createContext, useContext, useEffect, useState } from 'react';
import { formatTime, formatRelativeTime, timezoneName, timezoneOptions } from './timeUtils';

const TimePreferences = createContext({ displayTimezone: 'local', setDisplayTimezone: () => {}, now: Date.now() });

export function TimePreferencesProvider({ children }) {
  const [displayTimezone, setDisplayTimezone] = useState(() => {
    try { return (window.localStorage.getItem('art-pipelines-timezone') || window.localStorage.getItem('art-build-history-timezone')) === 'UTC' ? 'UTC' : 'local'; } catch { return 'local'; }
  });
  const [now, setNow] = useState(Date.now);
  useEffect(() => {
    const tick = () => { if (!document.hidden) setNow(Date.now()); };
    const timer = window.setInterval(tick, 60000);
    document.addEventListener('visibilitychange', tick);
    const sync = (event) => {
      if (event.key !== 'art-pipelines-timezone' && event.key !== null) return;
      try { setDisplayTimezone(window.localStorage.getItem('art-pipelines-timezone') === 'UTC' ? 'UTC' : 'local'); }
      catch { /* Keep the current display when storage cannot be read. */ }
    };
    window.addEventListener('storage', sync);
    return () => { window.clearInterval(timer); document.removeEventListener('visibilitychange', tick); window.removeEventListener('storage', sync); };
  }, []);
  return <TimePreferences.Provider value={{ displayTimezone, setDisplayTimezone, now }}>{children}</TimePreferences.Provider>;
}

export const useTimePreferences = () => useContext(TimePreferences);

export function TimezoneLabel() {
  const { displayTimezone } = useTimePreferences();
  return <>{displayTimezone === 'UTC' ? 'UTC' : 'Local'}</>;
}

export default function TimeDisplay({ value, displayTimezone, now, fallback = '—' }) {
  const preferences = useTimePreferences();
  const zone = displayTimezone || preferences.displayTimezone;
  const date = new Date(value);
  const valid = value && Number.isFinite(date.getTime());
  if (!valid) return <span>{fallback}</span>;
  const relative = formatRelativeTime(value, now ?? preferences.now);
  return <time className="global-timestamp" dateTime={typeof value === 'string' ? value : date.toISOString()} title={date.toLocaleString(undefined, { dateStyle: 'full', timeStyle: 'long', ...timezoneOptions(zone) })}>
    <span>{formatTime(value, zone)} <span className="global-timezone-label">{timezoneName(value, zone)}</span></span>
    {relative && <small className="global-relative-time history-relative-time">({relative})</small>}
  </time>;
}
