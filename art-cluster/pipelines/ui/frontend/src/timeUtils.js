export const timezoneOptions = (timezone) => timezone === 'UTC' ? { timeZone: 'UTC' } : {};

export function formatTime(value, timezone = 'local', options = {}) {
  if (!value) return '—';
  const date = new Date(value);
  if (!Number.isFinite(date.getTime())) return '—';
  const zone = timezoneOptions(timezone);
  const day = date.toLocaleDateString(undefined, { month: 'short', day: 'numeric', ...zone });
  const time = date.toLocaleTimeString(undefined, { hour: '2-digit', minute: '2-digit', second: '2-digit', hourCycle: 'h23', ...zone, ...options });
  return `${day} · ${time}`;
}

export function timezoneName(value, timezone = 'local') {
  const date = new Date(value);
  if (!Number.isFinite(date.getTime())) return '';
  if (timezone === 'UTC') return 'UTC';
  return new Intl.DateTimeFormat(undefined, { timeZoneName: 'short' }).formatToParts(date).find((part) => part.type === 'timeZoneName')?.value || 'Local';
}

export function formatRelativeTime(value, now = Date.now()) {
  if (!value) return '';
  const seconds = (new Date(value).getTime() - Number(now)) / 1000;
  if (!Number.isFinite(seconds)) return '';
  if (Math.abs(seconds) < 60) return 'just now';
  for (const [unit, size] of [['year', 31536000], ['month', 2592000], ['week', 604800], ['day', 86400], ['hour', 3600], ['minute', 60]]) {
    if (Math.abs(seconds) >= size) return new Intl.RelativeTimeFormat(undefined, { numeric: 'always' }).format(Math.trunc(seconds / size), unit);
  }
  return '';
}

export function dateTimeInput(value, timezone = 'local') {
  if (!value) return '';
  const date = new Date(value);
  if (!Number.isFinite(date.getTime())) return '';
  return new Date(date.getTime() - (timezone === 'UTC' ? 0 : date.getTimezoneOffset() * 60000)).toISOString().slice(0, 16);
}

export function dateTimeInputUtc(value, timezone = 'local', original = '') {
  if (!value) return '';
  const date = new Date(`${value}${timezone === 'UTC' ? 'Z' : ''}`);
  if (timezone !== 'UTC' && original) {
    const previous = new Date(original);
    const retained = new Date(new Date(`${value}Z`).getTime() + previous.getTimezoneOffset() * 60000);
    if (dateTimeInput(retained, 'local') === value) return retained.toISOString().slice(0, 16);
  }
  return Number.isFinite(date.getTime()) ? date.toISOString().slice(0, 16) : '';
}
