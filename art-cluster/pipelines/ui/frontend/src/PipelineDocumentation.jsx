import React from 'react';
import { linkifyText } from './incidentUtils';
import { safeUrl } from './buildHistoryUtils';

// Reuse incident URL detection and BuildHistory's external URL validation.
export function DocumentationText({ text = '' }) {
  if (Array.isArray(text)) return text.map((part, index) => {
    if (typeof part === 'string') return <DocumentationText key={index} text={part} />;
    if (typeof part.strong === 'string') return <strong key={index}>{part.strong}</strong>;
    const url = safeUrl(part.url);
    return url ? <a key={index} href={url} target="_blank" rel="noopener noreferrer">{part.label}</a> : <React.Fragment key={index}>{part.label}</React.Fragment>;
  });
  return linkifyText(text).map((part, index) => {
    if (typeof part === 'string') return part;
    const url = safeUrl(part.url);
    return <React.Fragment key={index}>{url
      ? <a href={url} target="_blank" rel="noopener noreferrer">{part.url}</a>
      : part.url}{part.suffix}</React.Fragment>;
  });
}

export function PipelineDocumentation({ documentation }) {
  if (!documentation) return null;
  return <div className="pipeline-documentation">{documentation.sections?.map((section, index) =>
    <section key={index} className={section.title === 'What success means' ? 'pipeline-guidance pipeline-guidance-info' : 'pipeline-guidance'}>
      <h2>{section.title}</h2>
      {section.body && <p><DocumentationText text={section.body} /></p>}
      {section.items?.length > 0 && <ul>{section.items.map((item, i) => <li key={i}><DocumentationText text={item} /></li>)}</ul>}
    </section>
  )}</div>;
}

export function BeforeStarting({ documentation }) {
  if (!documentation) return null;
  return <>
    <section className="pipeline-guidance pipeline-guidance-info"><h3>Before starting</h3><p><DocumentationText text={documentation.beforeStart} /></p></section>
    {documentation.scope?.length > 0 && <section className="pipeline-guidance"><h3>Run scope</h3><dl className="pipeline-scope">{documentation.scope.map((row, i) =>
      <div key={i}><dt>{row.label}</dt><dd><DocumentationText text={row.value} /></dd></div>
    )}</dl></section>}
  </>;
}

export function AfterStarting({ documentation }) {
  return documentation?.afterStart ? <section className="pipeline-guidance"><h3>What happens next</h3><p><DocumentationText text={documentation.afterStart} /></p></section> : null;
}

// Ignore stale/duplicate names in documentation; every real parameter renders once.
export function parameterGroups(parameters, documentation) {
  const assigned = new Set();
  const groups = (documentation?.parameterGroups || []).map((group) => ({
    ...group,
    fields: group.parameters.flatMap((name) => {
      const item = parameters.find((param) => param.name === name);
      if (!item || assigned.has(name)) return [];
      assigned.add(name);
      return [item];
    }),
  })).filter((group) => group.fields.length);
  return [{ fields: parameters.filter((item) => !assigned.has(item.name)) }, ...groups];
}

export function ParameterFields({ parameters, documentation, renderField, showAll = false }) {
  return parameterGroups(parameters, documentation).map((group, index) => {
    if (!group.title) return <React.Fragment key={index}>{group.fields.map(renderField)}</React.Fragment>;
    if (group.collapsed) return <details key={index} className="pipeline-parameter-group" open={showAll || group.fields.some((item) => item.source === 'required' || item.source === 'run')}>
      <summary>{group.title}</summary>{group.fields.map(renderField)}
    </details>;
    return <section key={index} className="pipeline-parameter-group"><h3>{group.title}</h3>{group.fields.map(renderField)}</section>;
  });
}
