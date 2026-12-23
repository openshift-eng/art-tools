export function traceHref(run, session) {
  if (session?.isArtMember !== true || session.impersonatingGroup || run?.namespace !== 'art-quay-tenant') return null;
  if (!['layered-products-scan', 'build-layered-products'].includes(run.pipeline)) return null;
  const id = run.annotations?.['art.openshift.io/trace-id'];
  if (typeof id !== 'string' || !/^[a-f0-9]{32}$/.test(id) || id === '0'.repeat(32)) return null;
  return `https://signoz-observability.apps.artc2023.pc3z.p1.openshiftapps.com/trace/${id}`;
}
