import MarkdownIt from 'markdown-it';
import katex from 'katex';
import hljs from 'highlight.js/lib/core';
import rust from 'highlight.js/lib/languages/rust';
import c from 'highlight.js/lib/languages/c';
import cpp from 'highlight.js/lib/languages/cpp';
import python from 'highlight.js/lib/languages/python';
import bash from 'highlight.js/lib/languages/bash';
import javascript from 'highlight.js/lib/languages/javascript';
import typescript from 'highlight.js/lib/languages/typescript';
import kotlin from 'highlight.js/lib/languages/kotlin';
import java from 'highlight.js/lib/languages/java';
import json from 'highlight.js/lib/languages/json';
import ini from 'highlight.js/lib/languages/ini';
import yaml from 'highlight.js/lib/languages/yaml';
import { citationContext, geminiInsertions, markerKey, type CitationContext, type CitationInsertion } from './grounding';

for (const [name, language] of Object.entries({
  rust, c, cpp, python, bash, javascript, typescript, kotlin, java, json, ini, yaml,
})) hljs.registerLanguage(name, language);

const aliases = new Map(Object.entries({
  rs: 'rust', cxx: 'cpp', cc: 'cpp', h: 'c', hpp: 'cpp', py: 'python',
  sh: 'bash', shell: 'bash', zsh: 'bash', js: 'javascript', jsx: 'javascript',
  ts: 'typescript', tsx: 'typescript', kt: 'kotlin', kts: 'kotlin',
  properties: 'ini', toml: 'ini', yml: 'yaml',
}));

const md = new MarkdownIt({
  html: false,
  breaks: true,
  linkify: true,
});
md.validateLink = (url: string) => {
  try {
    const parsed = new URL(url);
    return ['http:', 'https:', 'mailto:'].includes(parsed.protocol);
  } catch {
    return false;
  }
};

// Markdown-it's text terminators; citations interrupt separately below.
function terminator(code: number): boolean {
  return code === 10 || code === 33 || code === 35 || code === 36 || code === 37 || code === 38
    || code === 42 || code === 43 || code === 45 || code === 58 || code === 60 || code === 61
    || code === 62 || code === 64 || code === 91 || code === 92 || code === 93 || code === 94
    || code === 95 || code === 96 || code === 123 || code === 125 || code === 126;
}

md.inline.ruler.at('text', (state, silent) => {
  let pos = state.pos;
  while (pos < state.posMax) {
    const code = state.src.charCodeAt(pos);
    if (terminator(code)) break;
    if (code === 0xE200 && state.src.startsWith('\uE200cite', pos)
      && state.src.indexOf('\uE201', pos + 1) >= 0) break;
    pos++;
  }
  if (pos === state.pos) return false;
  if (!silent) state.pending += state.src.slice(state.pos, pos);
  state.pos = pos;
  return true;
});

const mathCache = new Map<string, string>();

function renderMath(tex: string, displayMode: boolean): string {
  const key = `${displayMode ? 'd' : 'i'}:${tex}`;
  const cached = mathCache.get(key);
  if (cached !== undefined) return cached;
  let html: string;
  try {
    html = katex.renderToString(tex, {
      displayMode,
      throwOnError: false,
      trust: false,
      strict: 'ignore',
      maxExpand: 1000,
      maxSize: 10,
    });
  } catch {
    html = `<code class="math-source">${md.utils.escapeHtml(tex)}</code>`;
  }
  mathCache.set(key, html);
  if (mathCache.size > 256) mathCache.delete(mathCache.keys().next().value!);
  return html;
}

md.block.ruler.before('fence', 'math_block', (state, startLine, endLine, silent) => {
  if (state.tShift[startLine] > 3) return false;
  const start = state.bMarks[startLine] + state.tShift[startLine];
  const open = state.src.slice(start, start + 2);
  if (open !== '$$' && open !== '\\[') return false;
  const close = open === '$$' ? '$$' : '\\]';
  const limit = state.eMarks[endLine - 1] ?? state.src.length;
  const found = state.src.slice(start + 2, limit).indexOf(close);
  if (found < 0) return false;
  const closeAt = start + 2 + found;
  let closeLine = startLine;
  while (closeLine + 1 < endLine && state.bMarks[closeLine + 1] <= closeAt) closeLine++;
  if (state.src.slice(closeAt + close.length, state.eMarks[closeLine]).trim()) return false;
  if (silent) return true;
  const token = state.push('math_block', 'math', 0);
  token.content = state.src.slice(start + 2, closeAt).trim();
  token.markup = open;
  token.map = [startLine, closeLine + 1];
  state.line = closeLine + 1;
  return true;
});

md.inline.ruler.before('escape', 'math_inline', (state, silent) => {
  const start = state.pos;
  const src = state.src;
  let close: string;
  let contentStart: number;
  if (src.startsWith('\\(', start)) {
    close = '\\)';
    contentStart = start + 2;
  } else if (src[start] === '$' && src[start + 1] !== '$' && src[start - 1] !== '$') {
    close = '$';
    contentStart = start + 1;
  } else {
    return false;
  }
  const end = src.indexOf(close, contentStart);
  if (end < 0) return false;
  const tex = src.slice(contentStart, end);
  if (!tex || /[\r\n]/.test(tex)) return false;
  if (close === '$') {
    if (/^\s|\s$/.test(tex)) return false;
    if (src[end + 1] && /\d/.test(src[end + 1])) return false;
    if (src[start - 1] === '\\') return false;
  }
  state.pos = end + close.length;
  if (silent) return true;
  const token = state.push('math_inline', 'math', 0);
  token.content = tex;
  token.markup = close;
  token.meta = { start };
  return true;
});

md.inline.ruler.before('text', 'citation', (state, silent) => {
  const start = state.pos;
  if (state.src.charCodeAt(start) !== 0xE200) return false;
  const end = state.src.indexOf('\uE201', start + 1);
  if (end < 0) return false;
  const parts = state.src.slice(start + 1, end).split('\uE202');
  if (parts[0] !== 'cite') return false;
  state.pos = end + 1;
  if (silent) return true;
  const token = state.push('citation', 'citation', 0);
  token.meta = { ids: parts.slice(1) };
  return true;
});

md.renderer.rules.link_open = (tokens, index, options, _env, self) => {
  tokens[index].attrSet('target', '_blank');
  tokens[index].attrSet('rel', 'noopener noreferrer');
  return self.renderToken(tokens, index, options);
};
md.renderer.rules.image = (tokens, index) => {
  return md.utils.escapeHtml(tokens[index].content);
};
md.renderer.rules.table_open = () => '<div class="markdown-table" tabindex="0" role="region" aria-label="Table"><table>';
md.renderer.rules.table_close = () => '</table></div>';
md.renderer.rules.math_block = (tokens, index) =>
  `<div class="math-block">${renderMath(tokens[index].content, true)}</div>\n`;
md.renderer.rules.math_inline = (tokens, index) =>
  `<span class="math-inline">${renderMath(tokens[index].content, false)}</span>`;
md.renderer.rules.citation = (tokens, index, _options, env) => {
  const context = (env as { citations?: CitationContext } | undefined)?.citations;
  const ids = (tokens[index].meta as { ids?: string[] } | undefined)?.ids;
  const targets = ids ? context?.targets.get(markerKey(ids)) : undefined;
  if (!targets?.length) return '<sup class="citation-unavailable" title="Source metadata unavailable">[source unavailable]</sup>';
  return `<sup class="citation">${targets.map((target) => {
    const title = md.utils.escapeHtml(target.source.title);
    return `<a href="${md.utils.escapeHtml(target.source.url)}" target="_blank" rel="noopener noreferrer" title="${title}">[${target.number}]</a>`;
  }).join('')}</sup>`;
};
md.renderer.rules.fence = (tokens, index) => {
  const token = tokens[index];
  const info = token.info.trim().split(/[\s,]+/)[0].toLowerCase();
  const language = aliases.get(info) ?? info;
  const highlighted = !!language && !!hljs.getLanguage(language);
  const code = highlighted
    ? hljs.highlight(token.content, { language, ignoreIllegals: true }).value
    : md.utils.escapeHtml(token.content);
  const className = highlighted ? ` class="hljs language-${md.utils.escapeHtml(language)}"` : '';
  return `<pre tabindex="0"><code${className}>${code}</code></pre>\n`;
};
md.renderer.rules.code_block = (tokens, index) =>
  `<pre tabindex="0"><code>${md.utils.escapeHtml(tokens[index].content)}</code></pre>\n`;

function citationRender(content: string, groundingJson: string, offset: number, insertions?: CitationInsertion[]): string {
  return md.render(content, {
    citations: citationContext(content, groundingJson, offset, (insertions ?? []).map((insertion) => ({
      ids: insertion.ids,
      sources: [...insertion.sources.values()],
    }))),
  });
}

// Text and link count outside citations must survive insertion untouched;
// anything else means the span sat inside code or a link, so it is dropped.
function comparable(html: string): { text: string; anchors: number } {
  const without = html.replace(/<sup class="citation"[^]*?<\/sup>/g, '');
  return { text: without.replace(/<[^>]*>/g, ''), anchors: (without.match(/<a /g) ?? []).length };
}

function withGeminiCitations(content: string, groundingJson: string, offset: number, byteOffset: number): string {
  const insertions = geminiInsertions(content, groundingJson, byteOffset);
  const plain = citationRender(content, groundingJson, offset);
  if (!insertions.length) return plain;
  let expanded = content;
  for (const insertion of [...insertions].sort((a, b) => b.at - a.at)) {
    if (insertion.at > 0 && expanded[insertion.at - 1] === '\\') continue;
    const next = expanded[insertion.at];
    if (next !== undefined && '([<`'.includes(next)) continue;
    expanded = `${expanded.slice(0, insertion.at)}\uE200cite\uE202${insertion.ids.join('\uE202')}\uE201${expanded.slice(insertion.at)}`;
  }
  if (expanded === content) return plain;
  const html = citationRender(expanded, groundingJson, offset, insertions);
  const cited = comparable(html);
  const untouched = comparable(plain);
  return cited.text === untouched.text && cited.anchors === untouched.anchors ? html : plain;
}

export function renderMarkdown(content: string, groundingJson = '', groundingOffset = 0, groundingByteOffset = 0): string {
  return withGeminiCitations(content, groundingJson, groundingOffset, groundingByteOffset);
}
