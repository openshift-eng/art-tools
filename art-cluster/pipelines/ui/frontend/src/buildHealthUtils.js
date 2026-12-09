export const series = [
  ['success', 'Succeeded'], ['pending', 'Pending'], ['build_error', 'Build error'],
  ['post_build_error', 'Post-build error'], ['its_error', 'Integration error'],
  ['release_error', 'Release error'], ['cancelled', 'Cancelled'], ['timeout', 'Timeout'], ['unknown', 'Unknown'],
];
export const outcomeFilters = [series[0], ['failure', 'Failed (all errors)'], ...series.slice(1)];
export const buildTypes = [['image', 'Image'], ['bundle', 'Bundle'], ['fbc', 'FBC']];
export const defaults = { days: '7', group: '', assembly: '', name: '', build_type: [], outcome: '', bucket: 'auto' };
export function readFilters(search = '') {
  const params = new URLSearchParams(search);
  return { ...Object.fromEntries(Object.entries(defaults).map(([key, value]) => [key, params.get(key) ?? value])),
    build_type: [...new Set(params.getAll('build_type').filter((value) => buildTypes.some(([key]) => key === value)))],
  };
}
export function readRange(search = '') {
  const params = new URLSearchParams(search);
  return params.has('after') && params.has('before') ? { after: params.get('after'), before: params.get('before'), bucket: 'hour' } : null;
}
export function viewSearch(filters, range, tab = 'overview') {
  const params = queryParams('', filters);
  params.delete('namespace'); params.delete('page');
  if (range) { params.set('after', range.after); params.set('before', range.before); }
  if (tab === 'components') params.set('tab', tab);
  return params.toString();
}
export function queryParams(namespace, filters, range, page = 0) {
  const { build_type = [], ...rest } = filters;
  const params = new URLSearchParams({ namespace, ...rest, page: String(page) });
  const types = Array.isArray(build_type) ? build_type : [build_type];
  for (const type of new Set(types)) if (buildTypes.some(([key]) => key === type)) params.append('build_type', type);
  params.delete('engine');
  if (range) {
    params.set('after', range.after); params.set('before', range.before);
    if (range.bucket) params.set('bucket', range.bucket);
  }
  return params;
}
export function duration(seconds) {
  if (seconds == null || !Number.isFinite(seconds)) return '—';
  const minutes = Math.round(seconds / 60);
  return seconds < 60 ? `${Math.round(seconds)}s` : minutes < 60 ? `${minutes}m` : `${Math.floor(minutes / 60)}h ${minutes % 60}m`;
}
export function count(value) { return new Intl.NumberFormat().format(value || 0); }
export function stamp(value, options = {}) {
  return value ? new Date(value).toLocaleString('en-US', { month: 'short', day: 'numeric', hour: '2-digit', minute: '2-digit', hourCycle: 'h23', timeZone: 'UTC', ...options }) : '—';
}
export function bucketRange(row, data) {
  const start = Math.max(Date.parse(row.time), Date.parse(data.after));
  const end = Math.min(Date.parse(row.time) + (data.granularity === 'hour' ? 3600000 : 86400000), Date.parse(data.before));
  return { after: new Date(start).toISOString(), before: new Date(end).toISOString(), bucket: 'hour' };
}
export function areaGeometry(timeline, keys, width = 1100, height = 190) {
  const totals = timeline.map((row) => keys.reduce((sum, key) => sum + (row.detailCounts?.[key] || 0), 0));
  const maximum = Math.max(1, ...totals);
  const step = 10 ** Math.floor(Math.log10(maximum));
  const ceiling = Math.ceil(maximum / step) * step;
  const first = Date.parse(timeline[0]?.time || 0);
  const last = Date.parse(timeline.at(-1)?.time || 0);
  const x = timeline.map((row) => timeline.length === 1 ? width / 2 : width * (Date.parse(row.time) - first) / Math.max(1, last - first));
  const cumulative = timeline.map(() => 0);
  const areas = keys.map((key) => {
    const lower = cumulative.map((value, index) => [x[index], height - height * value / ceiling]);
    const upper = timeline.map((row, index) => {
      cumulative[index] += row.detailCounts?.[key] || 0;
      return [x[index], height - height * cumulative[index] / ceiling];
    });
    const points = [...upper, ...lower.reverse()];
    return { key, path: points.length ? `M${points.map((point) => point.join(',')).join('L')}Z` : '' };
  });
  return { areas, x, ceiling, height, width };
}
