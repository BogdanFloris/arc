export type Source = { title: string; url: string };
export type CitationTarget = { source: Source; number: number };

// Keys are marker payloads (the reference IDs), never rendered positions:
// markdown-it decides what is code or text, so no position counter can drift.
export type CitationContext = {
  sources: Source[];
  targets: Map<string, CitationTarget[]>;
};

type Annotation = {
  source: Source;
  start?: number;
  end?: number;
  ids: string[];
};

type Payload = Record<string, unknown>;

const CITATION_MARKER = /\uE200cite\uE202([^\uE201]*)\uE201/g;

function object(value: unknown): Payload | null {
  return value !== null && typeof value === 'object' && !Array.isArray(value) ? value as Payload : null;
}

function string(value: unknown): string | undefined {
  return typeof value === 'string' && value.trim() ? value.trim() : undefined;
}

function number(value: unknown): number | undefined {
  return typeof value === 'number' && Number.isInteger(value) && value >= 0 ? value : undefined;
}

export function safeHttpUrl(value: unknown): string | null {
  const url = string(value);
  if (!url) return null;
  try {
    const parsed = new URL(url);
    return parsed.protocol === 'http:' || parsed.protocol === 'https:' ? url : null;
  } catch {
    return null;
  }
}

function source(value: unknown, urlKey: 'url' | 'uri'): Source | null {
  const item = object(value);
  const url = safeHttpUrl(item?.[urlKey]);
  if (!item || !url) return null;
  return { title: string(item.title) ?? url, url };
}

function addSource(sources: Source[], seen: Set<string>, value: Source | null): void {
  if (!value || seen.has(value.url)) return;
  seen.add(value.url);
  sources.push(value);
}

function annotationIds(value: Payload): string[] {
  return ['citation_id', 'source_id', 'marker', 'id']
    .flatMap((key) => {
      const id = string(value[key]);
      return id ? [id] : [];
    });
}

function annotations(grounding: Payload): Annotation[] {
  const values = Array.isArray(grounding.annotations) ? grounding.annotations : [];
  return values.flatMap((value) => {
    const item = object(value);
    if (!item || item.type !== 'url_citation') return [];
    const url = safeHttpUrl(item.url);
    if (!url) return [];
    return [{
      source: { title: string(item.title) ?? url, url },
      start: number(item.start_index),
      end: number(item.end_index),
      ids: annotationIds(item),
    }];
  });
}

function explicitTargets(grounding: Payload): Map<string, Source> {
  const targets = new Map<string, Source>();
  for (const annotation of annotations(grounding)) {
    for (const id of annotation.ids) targets.set(id, annotation.source);
  }
  const entries = object(grounding.citations) ?? object(grounding.sources);
  for (const [id, value] of Object.entries(entries ?? {})) {
    const item = object(value);
    const url = safeHttpUrl(typeof value === 'string' ? value : item?.url);
    if (url) targets.set(id, { title: string(item?.title) ?? url, url });
  }
  return targets;
}

export function groundingSources(groundingJson: string): Source[] {
  let grounding: Payload | null = null;
  try { grounding = object(JSON.parse(groundingJson)); } catch { return []; }
  if (!grounding) return [];
  const sources: Source[] = [];
  const seen = new Set<string>();
  if (Array.isArray(grounding.groundingChunks)) {
    for (const chunk of grounding.groundingChunks) {
      addSource(sources, seen, source(object(chunk)?.web, 'uri'));
    }
  }
  for (const annotation of annotations(grounding)) addSource(sources, seen, annotation.source);
  const explicit = object(grounding.citations) ?? object(grounding.sources);
  for (const value of Object.values(explicit ?? {})) {
    const item = object(value);
    const url = safeHttpUrl(typeof value === 'string' ? value : item?.url);
    addSource(sources, seen, url ? { title: string(item?.title) ?? url, url } : null);
  }
  return sources;
}

export function markerKey(ids: string[]): string {
  return ids.flatMap((id) => {
    const clean = id.trim();
    return clean ? [clean] : [];
  }).join('\uE202');
}

function codepointOffset(content: string, index: number): number {
  return Array.from(content.slice(0, index)).length;
}

function utf8Length(code: number): number {
  return code < 0x80 ? 1 : code < 0x800 ? 2 : code < 0x10000 ? 3 : 4;
}

function byteIndex(content: string, bytes: number): number | null {
  let seen = 0;
  let index = 0;
  for (const char of content) {
    if (seen === bytes) return index;
    if (seen > bytes) return null;
    seen += utf8Length(char.codePointAt(0)!);
    index += char.length;
  }
  return seen === bytes ? index : null;
}

export function byteLength(text: string): number {
  let bytes = 0;
  for (const char of text) bytes += utf8Length(char.codePointAt(0)!);
  return bytes;
}

export type CitationInsertion = { at: number; ids: string[]; sources: Map<string, Source> };

// Gemini counts UTF-8 bytes across the whole turn. The caller subtracts the
// bytes of any earlier display segment; the quote still has to match exactly.
function verifiedSpan(content: string, quoted: string, start: number, end: number): [number, number] | null {
  const from = byteIndex(content, start);
  const to = byteIndex(content, end);
  if (from === null || to === null) return null;
  return content.slice(from, to) === quoted ? [from, to] : null;
}

function chunkSources(grounding: Payload): (Source | null)[] {
  return (Array.isArray(grounding.groundingChunks) ? grounding.groundingChunks : [])
    .map((chunk) => source(object(chunk)?.web, 'uri'));
}

// Inline Gemini citations: each support's quoted span must match exactly, and
// offsets that address another part of a multi-part answer are left alone.
export function geminiInsertions(content: string, groundingJson: string, byteOffset = 0): CitationInsertion[] {
  let grounding: Payload | null = null;
  try { grounding = object(JSON.parse(groundingJson)); } catch { return []; }
  const supports = Array.isArray(grounding?.groundingSupports) ? grounding.groundingSupports : [];
  if (!grounding || !supports.length) return [];
  const chunks = chunkSources(grounding);
  const insertions: CitationInsertion[] = [];
  supports.forEach((value, part) => {
    const support = object(value);
    const segment = object(support?.segment);
    const quoted = string(segment?.text);
    const start = number(segment?.startIndex);
    const end = number(segment?.endIndex);
    if (!segment || !quoted || start === undefined || end === undefined) return;
    const partIndex = number(segment.partIndex);
    if (partIndex !== undefined && partIndex !== 0) return;
    if (start < byteOffset || end < byteOffset || end < start) return;
    const span = verifiedSpan(content, quoted, start - byteOffset, end - byteOffset);
    if (!span) return;
    const indices = Array.isArray(support?.groundingChunkIndices) ? support.groundingChunkIndices : [];
    const resolved = new Map<string, Source>();
    for (const index of indices) {
      const chunk = typeof index === 'number' ? chunks[index] : null;
      if (chunk) resolved.set(`gemini-${part}-${index}`, chunk);
    }
    if (!resolved.size) return;
    insertions.push({ at: span[1], ids: [...resolved.keys()], sources: resolved });
  });
  return insertions;
}

function rank(annotation: Annotation, start: number, end: number): number | null {
  if (annotation.start === undefined || annotation.end === undefined) return null;
  if (annotation.start === start && annotation.end === end) return 0;
  if (annotation.start <= start && annotation.end >= end) return 1;
  return null;
}

function offsetTargets(annotationsList: Annotation[], start: number, end: number): Source[] {
  let best = Number.POSITIVE_INFINITY;
  let candidates: Source[] = [];
  for (const annotation of annotationsList) {
    const tier = rank(annotation, start, end);
    if (tier === null || tier > best) continue;
    if (tier < best) { best = tier; candidates = []; }
    if (tier === best && !candidates.some((item) => item.url === annotation.source.url)) {
      candidates.push(annotation.source);
    }
  }
  return candidates;
}

function sameUrls(previous: CitationTarget[], matched: Source[]): boolean {
  return previous.length === matched.length
    && previous.every((item, index) => item.source.url === matched[index].url);
}

function unique(sources: Source[]): Source[] {
  return sources.filter((item, index, all) => all.findIndex((other) => other.url === item.url) === index);
}

// Raw markers are located by regex only to read the metadata; the markdown
// parser alone decides which of them reach the page.
export function citationContext(
  content: string,
  groundingJson: string,
  offset = 0,
  insertions: { ids: string[]; sources: Source[] }[] = [],
): CitationContext {
  let grounding: Payload | null = null;
  try { grounding = object(JSON.parse(groundingJson)); } catch { grounding = null; }
  const sources = groundingSources(groundingJson);
  const numbers = new Map(sources.map((item, index) => [item.url, index + 1]));
  const targets = new Map<string, CitationTarget[]>();
  const conflicted = new Set<string>();
  const mark = (item: Source): CitationTarget => {
    if (!numbers.has(item.url)) {
      sources.push(item);
      numbers.set(item.url, sources.length);
    }
    return { source: item, number: numbers.get(item.url)! };
  };
  if (!grounding) return { sources, targets };
  const explicit = explicitTargets(grounding);
  const positioned = annotations(grounding);
  const record = (ids: string[], matched: Source[]) => {
    const key = markerKey(ids);
    if (!key || !matched.length || conflicted.has(key)) return;
    const previous = targets.get(key);
    if (previous && !sameUrls(previous, matched)) {
      targets.delete(key);
      conflicted.add(key);
      return;
    }
    targets.set(key, matched.map(mark));
  };
  for (const marker of content.matchAll(CITATION_MARKER)) {
    const ids = marker[1].split('\uE202');
    const explicitMatches = ids
      .map((id) => explicit.get(id.trim()))
      .filter((item): item is Source => item !== undefined);
    const start = codepointOffset(content, marker.index ?? 0) + offset;
    const end = start + codepointOffset(marker[0], marker[0].length);
    const matched = explicitMatches.length ? unique(explicitMatches) : offsetTargets(positioned, start, end);
    record(ids, matched);
  }
  for (const insertion of insertions) record(insertion.ids, unique(insertion.sources));
  return { sources, targets };
}
