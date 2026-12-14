import React from 'react';
import './compactAlert.css';

const severityLabels = { danger: 'Error', warning: 'Warning', info: 'Information', success: 'Success' };

function AlertIcon({ variant }) {
  return <svg viewBox="0 0 24 24" fill="none" stroke="currentColor" strokeWidth="1.8" strokeLinecap="round" strokeLinejoin="round" aria-hidden="true" focusable="false">
    {variant === 'warning' ? <><path d="m10.3 4.1-8 14A2 2 0 0 0 4 21h16a2 2 0 0 0 1.7-2.9l-8-14a2 2 0 0 0-3.4 0Z" /><path d="M12 9v4m0 4h.01" /></> : <><circle cx="12" cy="12" r="9" />{variant === 'success' ? <path d="m8 12 3 3 5-6" /> : variant === 'info' ? <path d="M12 11v6m0-10h.01" /> : <path d="M12 7v6m0 4h.01" />}</>}
  </svg>;
}

export default function CompactAlert({ variant = 'info', title, children, actionLinks, className = '', role, ...props }) {
  const severity = Object.hasOwn(severityLabels, variant) ? variant : 'info';
  return <div {...props} className={`compact-alert compact-alert-${severity}${className ? ` ${className}` : ''}`} role={role || (severity === 'danger' ? 'alert' : 'status')}>
    <span className="compact-alert-icon"><AlertIcon variant={severity} /></span>
    <div className="compact-alert-content">
      <span className="compact-alert-severity">{severityLabels[severity]}: </span>
      {title && <div className="compact-alert-title">{title}</div>}
      {children && <div className="compact-alert-description">{children}</div>}
    </div>
    {actionLinks && <div className="compact-alert-actions">{actionLinks}</div>}
  </div>;
}
