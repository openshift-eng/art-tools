import React from 'react';
import { Button } from '@patternfly/react-core';
import { useTimePreferences, TimezoneLabel } from './TimeDisplay';
import { dateTimeInput, dateTimeInputUtc } from './timeUtils';

export default function HistoryFilters({ form, groups, groupsLoading, loading, hasResults, isArtMember = false, onUpdate, onAssemblyChoice, onToggleOutcome, onToggleType, onTimeRange, onSubmit, onFilter, onReset }) {
  const { displayTimezone } = useTimePreferences();
  return <aside className="panel history-filters" aria-label="Build search filters">
    <div className="history-filter-heading"><h2>Search filters</h2></div>
    <form id="build-history-filters" onSubmit={onSubmit}>
      <label className="field"><span>Group</span><select required value={form.group} onChange={(event) => onUpdate('group', event.target.value)} disabled={groupsLoading || !groups.length}>
        {!groups.length && <option value="">{groupsLoading ? 'Loading enabled groups…' : 'No enabled groups'}</option>}
        {groups.map((group) => <option key={group}>{group}</option>)}
      </select></label>
      <label className="field"><span>Name</span><input maxLength={256} value={form.name} onChange={(event) => onUpdate('name', event.target.value)} placeholder="component name" /></label>
      <label className="field"><span>NVR</span><input maxLength={512} value={form.nvr} onChange={(event) => onUpdate('nvr', event.target.value)} placeholder="name-version-release" /></label>
      <label className="field"><span>Assembly</span><select value={form.assemblyChoice} onChange={(event) => onAssemblyChoice(event.target.value)}>
        <option value="stream">stream</option><option value="test">test</option><option value="other">other</option>
      </select></label>
      {form.assemblyChoice === 'other' && <label className="field"><span>Assembly name</span><input required maxLength={128} value={form.assembly} onChange={(event) => onUpdate('assembly', event.target.value)} placeholder="assembly name" /></label>}
      <fieldset className="history-outcomes"><legend>Outcome</legend><div>
        {['Success', 'Failure', 'Cancelled', 'Pending'].map((value) => <label className={`history-outcome ${form.outcome.includes(value) ? 'is-selected' : ''}`} key={value}>
          <input type="checkbox" checked={form.outcome.includes(value)} onChange={() => onToggleOutcome(value)} />{value}
        </label>)}
      </div><small className="muted">None selected includes all outcomes.</small></fieldset>
      <fieldset className="history-outcomes history-build-types"><legend>Build type</legend><div>
        {[['image', 'Image'], ['bundle', 'Bundle'], ['fbc', 'FBC']].map(([value, label]) => <label className={`history-outcome ${form.build_type.includes(value) ? 'is-selected' : ''}`} key={value}>
          <input type="checkbox" checked={form.build_type.includes(value)} onChange={() => onToggleType(value)} />{label}
        </label>)}
      </div><small className="muted">None selected includes all build types.</small></fieldset>
      <label className="field"><span>Build time <small className="muted"><TimezoneLabel /></small></span><select value={form.period} onChange={(event) => onTimeRange(event.target.value)}>
        <option value="24h">Last 24 hours</option><option value="7d">Last 7 days</option><option value="30d">Last 30 days</option><option value="custom">Custom range</option>
      </select></label>
      {form.period === 'custom' && <div className="history-custom-dates">{[['after', 'From'], ['before', 'To']].map(([key, label]) => <label className="field" key={key}><span>{label} (<TimezoneLabel />)</span><input required type="datetime-local" value={dateTimeInput(form[key] ? `${form[key]}:00Z` : '', displayTimezone)} onChange={(event) => onUpdate(key, dateTimeInputUtc(event.target.value, displayTimezone, form[key] ? `${form[key]}:00Z` : ''))} /></label>)}{displayTimezone === 'local' && <small className="muted">Repeated daylight-saving hours keep the existing offset when edited. Use UTC in Preferences to choose either occurrence explicitly.</small>}</div>}
      {isArtMember && <fieldset className="history-art-filters"><legend>ART filters</legend>
        <label className="field"><span>Hermetic</span><select value={form.hermetic} onChange={(event) => onUpdate('hermetic', event.target.value)}>
          <option value="true">Yes</option><option value="false">No</option><option value="both">Both</option>
        </select></label>
        {[
          ['image_sha_tag', 'Image SHA', 'sha256:…', 512],
          ['source_repo', 'Source repository', 'repository URL', 512],
          ['commitish', 'Source commit', 'commit SHA or prefix', 256],
          ['art_job_url', 'ART job URL', 'pipeline run URL', 1024],
        ].map(([key, label, placeholder, maxLength]) => <label className="field" key={key}><span>{label}</span><input maxLength={maxLength} value={form[key]} onChange={(event) => onUpdate(key, event.target.value)} placeholder={placeholder} /></label>)}
      </fieldset>}
      <div className="history-filter-actions"><div className="history-filter-buttons"><Button variant="primary" type="submit" isDisabled={loading || groupsLoading || !groups.length}>{loading ? 'Fetching…' : 'Fetch builds'}</Button>
        <Button variant="secondary" aria-describedby="history-filter-hint" isDisabled={!hasResults || loading || (form.assemblyChoice === 'other' && !form.assembly.trim())} onClick={onFilter}>Filter view</Button><Button variant="link" onClick={onReset}>Reset</Button></div>
        <p id="history-filter-hint" className="history-filter-hint" role="note">Filter view only filters records already loaded from the database.</p>
      </div>
    </form>
  </aside>;
}
