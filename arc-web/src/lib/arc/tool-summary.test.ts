import { describe, expect, it } from 'vitest';
import { toolSummary } from './tool-summary';

describe('tool summaries', () => {
  it('reads the Codex action query from the final server-call output', () => {
    expect(toolSummary({
      name: 'web_search',
      arguments: JSON.stringify({ type: 'web_search_call', id: 'ws_1', status: 'in_progress' }),
      output: JSON.stringify({ type: 'web_search_call', id: 'ws_1', status: 'completed', action: { type: 'search', query: 'arc daemon' } }),
    })).toBe('arc daemon');
  });

  it('reads Codex action queries and fetch URLs', () => {
    expect(toolSummary({
      name: 'web_search',
      arguments: '',
      output: JSON.stringify({ action: { type: 'search', queries: ['first query', 'second query'] } }),
    })).toBe('first query');
    expect(toolSummary({
      name: 'web_fetch',
      arguments: JSON.stringify({ url: 'https://example.com/page' }),
      output: '',
    })).toBe('https://example.com/page');
  });

  it('prefers action URLs for native open-page search calls', () => {
    expect(toolSummary({
      name: 'web_search',
      arguments: '',
      output: JSON.stringify({ type: 'web_search_call', action: { type: 'open_page', url: 'https://opened.example/page' } }),
    })).toBe('https://opened.example/page');
    expect(toolSummary({
      name: 'find_in_page',
      arguments: JSON.stringify({ url: 'https://found.example/page' }),
      output: 'match',
    })).toBe('https://found.example/page');
  });

  it('reads builtin and Gemini query/url arguments', () => {
    expect(toolSummary({ name: 'web_search', arguments: JSON.stringify({ query: 'release notes' }), output: '' })).toBe('release notes');
    expect(toolSummary({ name: 'google_search', arguments: JSON.stringify({ name: 'google_search', query: 'gemini query' }), output: '' })).toBe('gemini query');
    expect(toolSummary({ name: 'web_fetch', arguments: JSON.stringify({ url: 'https://example.com/a' }), output: 'text' })).toBe('https://example.com/a');
  });

  it('shows nothing for malformed or unrelated payloads', () => {
    expect(toolSummary({ name: 'shell', arguments: 'not json', output: '{}' })).toBe('');
  });
});
