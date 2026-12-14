import React from 'react';

export default function TenantSelector({ namespaces, namespace, onChange, error, disabled = false }) {
  if (namespaces === null) return <span className="tenant-name" role="status">{error ? 'Tenants unavailable' : 'Loading tenants…'}</span>;
  if (namespaces.length === 0) return <span className="tenant-name">No accessible tenants</span>;
  if (namespaces.length === 1) return <span className="tenant-name" aria-label="Current tenant">{namespaces[0]}</span>;
  return <select className="namespace-select" disabled={disabled} value={namespace} onChange={onChange} aria-label="Namespace">
    <option value="">All accessible tenants</option>
    {namespaces.map((item) => <option key={item} value={item}>{item}</option>)}
  </select>;
}
