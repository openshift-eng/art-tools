export function incidentActivityTime({ updated, deletedAt, resolvedAt, started }) {
  return [updated, deletedAt, resolvedAt, started].find((value) => Number.isFinite(Date.parse(value)));
}

export function sortIncidentsNewestFirst(incidents = []) {
  const timestamp = (incident) => Date.parse(incidentActivityTime(incident)) || 0;
  return [...incidents].sort((left, right) => timestamp(right) - timestamp(left));
}

export function linkifyText(value) {
  const text = String(value || '');
  const urlPattern = /https?:\/\/[^\s<>"']+/g;
  const nodes = [];
  let cursor = 0;

  for (const match of text.matchAll(urlPattern)) {
    const rawUrl = match[0];
    const url = rawUrl.replace(/[.,!?;:)\]}]+$/, '');
    if (!url) continue;
    nodes.push(text.slice(cursor, match.index));
    nodes.push({ url, suffix: rawUrl.slice(url.length) });
    cursor = match.index + rawUrl.length;
  }
  nodes.push(text.slice(cursor));
  return nodes;
}
