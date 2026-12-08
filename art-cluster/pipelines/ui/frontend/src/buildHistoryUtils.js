export const outcomeName = (value) => {
  const outcome = String(value || '').replaceAll('_', '').toLowerCase();
  if (outcome === 'success') return 'Success';
  if (['cancelled', 'canceled'].includes(outcome)) return 'Cancelled';
  if (outcome === 'pending') return 'Pending';
  if (['failure', 'builderror', 'postbuilderror', 'itserror', 'releaseerror', 'timeout'].includes(outcome)) return 'Failure';
  return 'Unknown';
};

export function safeUrl(value) {
  try {
    const url = new URL(value);
    return ['https:', 'http:'].includes(url.protocol) && !url.username && !url.password ? url.href : null;
  } catch { return null; }
}

export function wildcard(value, pattern, prefix = false) {
  if (!pattern) return true;
  const text = String(value ?? '').normalize('NFC').toLowerCase();
  const normalized = String(pattern).normalize('NFC').toLowerCase();
  // Match literal segments in order without regular-expression backtracking.
  let offset = 0;
  for (const [index, part] of normalized.split('*').entries()) {
    if (!part) continue;
    const found = text.indexOf(part, offset);
    if (found === -1 || (prefix && index === 0 && found !== 0)) return false;
    offset = found + part.length;
  }
  return true;
}

export function matchesBuild(build, filters) {
  if (['name', 'assembly', 'nvr', 'source_repo', 'art_job_url'].some((key) => !wildcard(build[key], filters.get(key)?.trim()))) return false;
  if (filters.get('group') && build.group !== filters.get('group')) return false;
  if (filters.get('record_id') && build.record_id !== filters.get('record_id')) return false;
  if (!wildcard(build.commitish, filters.get('commitish')?.trim(), true)) return false;
  if (filters.get('engine') && filters.get('engine') !== 'both' && build.engine !== filters.get('engine')) return false;
  if (build.type === 'image' && filters.get('hermetic') && filters.get('hermetic') !== 'both' && build.hermetic !== (filters.get('hermetic') === 'true')) return false;
  if (filters.getAll('outcome').length && !filters.getAll('outcome').includes(outcomeName(build.outcome))) return false;
  if (filters.getAll('build_type').length && !filters.getAll('build_type').includes(build.type)) return false;
  if (filters.get('image_sha_tag') && !['image_pullspec', 'image_tag', 'nvr'].some((key) => wildcard(build[key], filters.get('image_sha_tag')))) return false;
  const time = Date.parse(build.end_time || build.start_time);
  if (filters.get('after') && !(time >= Date.parse(filters.get('after')))) return false;
  if (filters.get('before') && !(time < Date.parse(filters.get('before')))) return false;
  return true;
}

export function stageResults(build) {
  const outcome = String(build.outcome || '').replaceAll('_', '').toLowerCase();
  const hasRelease = build.type === 'image' && Boolean(safeUrl(build.release_pipeline) || build.released_pullspec || outcome === 'releaseerror');
  const stages = [
    ['Build', build.build_pipeline_url],
    ...((build.post_build_pipeline || outcome === 'postbuilderror') ? [['Post-build', build.post_build_pipeline]] : []),
    ['ITS', build.ec_pipeline_url],
    ...(hasRelease ? [['Release', build.release_pipeline]] : []),
  ];
  const failed = { builderror: 'Build', postbuilderror: 'Post-build', itserror: 'ITS', releaseerror: 'Release' }[outcome];
  let blocked = false;
  return stages.map(([name, url]) => {
    let status = 'Not recorded';
    if (blocked) status = 'Not run';
    else if (name === failed) { status = 'Failed'; blocked = true; }
    else if (name === 'Build' && outcomeName(build.outcome) === 'Cancelled') { status = 'Cancelled'; blocked = true; }
    else if (outcome === 'success') status = url || name === 'Build' || (name === 'Release' && build.released_pullspec) ? 'Succeeded' : 'Not recorded';
    else if (failed && (url || name === 'Build')) status = 'Succeeded';
    else if (outcome === 'pending' && url) status = 'Pending';
    return { name, url: safeUrl(url), status };
  });
}

export function downloadJson(value, filename) {
  const url = URL.createObjectURL(new Blob([JSON.stringify(value, null, 2)], { type: 'application/json' }));
  const link = document.createElement('a');
  link.href = url; link.download = filename; link.click();
  URL.revokeObjectURL(url);
}
