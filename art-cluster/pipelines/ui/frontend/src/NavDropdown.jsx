import React, { useEffect, useRef, useState } from 'react';
import { viewHref } from './navigation';

const pipelineViews = [
  { kind: 'cronjobs', detail: 'cronjob', label: 'CronJobs' },
  { kind: 'pipelines', detail: 'pipeline', label: 'Pipelines' },
  { kind: 'runs', detail: 'run', label: 'PipelineRuns' },
];
const builds = [
  { kind: 'health', label: 'BuildStatus' },
  { kind: 'build-health', label: 'Build Health' },
  { kind: 'build-history', label: 'BuildHistory' },
];

export function NavDropdown({ label, id, items, kind, namespace }) {
  const [open, setOpen] = useState(false);
  const root = useRef(null);
  const trigger = useRef(null);
  const focusEdge = useRef(null);
  const active = items.some((item) => item.kind === kind || item.detail === kind);
  useEffect(() => { setOpen(false); }, [kind, namespace]);
  useEffect(() => {
    if (!open) return undefined;
    if (focusEdge.current) {
      const links = root.current.querySelectorAll('a');
      (focusEdge.current === 'last' ? links[links.length - 1] : links[0])?.focus();
      focusEdge.current = null;
    }
    const outside = (event) => { if (!root.current?.contains(event.target)) setOpen(false); };
    document.addEventListener('pointerdown', outside);
    return () => document.removeEventListener('pointerdown', outside);
  }, [open]);
  const onKeyDown = (event) => {
    if (event.key === 'Escape' && open) {
      event.preventDefault(); setOpen(false); trigger.current?.focus();
    } else if (['ArrowDown', 'ArrowUp'].includes(event.key)) {
      event.preventDefault();
      const links = [...root.current.querySelectorAll('a')];
      if (!open) { focusEdge.current = event.key === 'ArrowUp' ? 'last' : 'first'; setOpen(true); }
      else { const index = links.indexOf(document.activeElement); const next = index < 0 ? (event.key === 'ArrowUp' ? links.length - 1 : 0) : (index + (event.key === 'ArrowUp' ? links.length - 1 : 1)) % links.length; links[next]?.focus(); }
    }
  };
  return <div className="nav-dropdown" ref={root} onKeyDown={onKeyDown} onBlur={(event) => { if (!event.currentTarget.contains(event.relatedTarget)) setOpen(false); }}>
    <button ref={trigger} type="button" className={`nav${active ? ' active' : ''}`} aria-expanded={open} aria-controls={id} onClick={() => setOpen(!open)}>{label}<span aria-hidden="true" className="nav-chevron"><svg viewBox="0 0 10 10" fill="currentColor"><path d="M1.5 3.5h7L5 7z" /></svg></span></button>
    {open && <ul id={id} className="nav-dropdown-panel" aria-label={label}>{items.map((item) => <li key={item.kind}><a href={viewHref({ kind: item.kind, filterNamespace: namespace })} aria-current={item.kind === kind || item.detail === kind ? 'page' : undefined} onClick={() => setOpen(false)}>{item.label}</a></li>)}</ul>}
  </div>;
}

export default function NavigationGroups({ kind, namespace }) {
  return <><NavDropdown label="Pipelines" id="pipelines-navigation" items={pipelineViews} kind={kind} namespace={namespace} /><NavDropdown label="Builds" id="builds-navigation" items={builds} kind={kind} namespace={namespace} /></>;
}
