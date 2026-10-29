import type { Tool } from './types';

type Payload = Record<string, unknown>;

function object(value: unknown): Payload | null {
  return value !== null && typeof value === 'object' && !Array.isArray(value) ? value as Payload : null;
}

function text(value: unknown): string | undefined {
  if (typeof value !== 'string') return undefined;
  const clean = value.replace(/\s+/g, ' ').trim();
  return clean || undefined;
}

function first(value: unknown): string | undefined {
  if (!Array.isArray(value)) return undefined;
  return value.map(text).find((item) => item !== undefined);
}

function parse(json?: string): Payload | null {
  if (!json) return null;
  try { return object(JSON.parse(json)); } catch { return null; }
}

function nested(payload: Payload | null, read: (value: Payload) => string | undefined): string | undefined {
  const action = object(payload?.action);
  return (payload && read(payload)) ?? (action && read(action)) ?? undefined;
}

function query(payload: Payload | null): string | undefined {
  return nested(payload, (value) => text(value.query) ?? first(value.queries));
}

function fetchUrl(payload: Payload | null): string | undefined {
  return nested(payload, (value) => text(value.url) ?? text(value.uri));
}

export function toolSummary(tool: Pick<Tool, 'name' | 'arguments' | 'output'>): string {
  for (const payload of [parse(tool.arguments), parse(tool.output)]) {
    const value = query(payload) ?? fetchUrl(payload);
    if (value) return value;
  }
  return '';
}
