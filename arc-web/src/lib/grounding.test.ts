import { describe, expect, it } from 'vitest';
import { citationContext, geminiInsertions, groundingSources, markerKey } from './grounding';

const MARK_A = '\uE200cite\uE202turn0search0\uE201';
const MARK_B = '\uE200cite\uE202turn0search1\uE201';
const MARK_C = '\uE200cite\uE202turn2search2\uE201';
const MARK_D = '\uE200cite\uE202turn3search3\uE201';
const MARK_MULTI = '\uE200cite\uE202turn0search0\uE202turn0search1\uE201';

const key = (marker: string) => markerKey(marker.slice('\uE200cite\uE202'.length, -1).split('\uE202'));

function annotation(url: string, title: string, start?: number, end?: number, extra = {}) {
  return { type: 'url_citation', url, title, start_index: start, end_index: end, ...extra };
}

function codepoints(content: string, index: number) {
  return Array.from(content.slice(0, index)).length;
}

function span(content: string, marker: string) {
  const start = codepoints(content, content.indexOf(marker));
  return { start, end: start + codepoints(marker, marker.length) };
}

describe('grounding metadata', () => {
  it('lists Codex annotations and Gemini web chunks with title fallbacks', () => {
    expect(groundingSources(JSON.stringify({
      annotations: [
        annotation('https://a.example/x', 'A', 0, 3),
        annotation('https://a.example/x', 'A again', 4, 6),
        annotation('https://b.example/y', '', 7, 9),
      ],
    }))).toEqual([
      { title: 'A', url: 'https://a.example/x' },
      { title: 'https://b.example/y', url: 'https://b.example/y' },
    ]);
    expect(groundingSources(JSON.stringify({
      groundingChunks: [
        { web: { uri: 'https://c.example/z', title: 'C' } },
        { web: { uri: 'https://d.example/w' } },
        { retrieval: { uri: 'https://ignored.example' } },
      ],
    }))).toEqual([
      { title: 'C', url: 'https://c.example/z' },
      { title: 'https://d.example/w', url: 'https://d.example/w' },
    ]);
  });

  it('keys citations by marker payload, not rendered position', () => {
    const content = `First paragraph ${MARK_A}\n\nSecond paragraph ${MARK_B}\n\n- a list ${MARK_C}\n\n> a quote ${MARK_D}`;
    const entries = [
      ['https://a.example', MARK_A],
      ['https://b.example', MARK_B],
      ['https://c.example', MARK_C],
      ['https://d.example', MARK_D],
    ].map(([url, marker]) => annotation(url, url, ...Object.values(span(content, marker)) as [number, number]));
    const context = citationContext(content, JSON.stringify({ annotations: entries }));
    expect([MARK_A, MARK_B, MARK_C, MARK_D].map((marker) => context.targets.get(key(marker))?.[0].source.url)).toEqual([
      'https://a.example', 'https://b.example', 'https://c.example', 'https://d.example',
    ]);
  });

  it('converts astral prefixes and live offsets from UTF-16 indices to code points', () => {
    const content = `😀 ${MARK_A}`;
    const { start } = span(content, MARK_A);
    const context = citationContext(content, JSON.stringify({
      annotations: [annotation('https://astral.example', 'Astral', start + 40, start + 40 + MARK_A.length)],
    }), 40);
    expect(context.targets.get(key(MARK_A))?.[0].source.url).toBe('https://astral.example');
  });

  it('supports every reference in a multi-source marker', () => {
    const context = citationContext(MARK_MULTI, JSON.stringify({
      annotations: [
        annotation('https://a.example', 'A', 0, MARK_MULTI.length),
        annotation('https://b.example', 'B', 0, MARK_MULTI.length),
      ],
    }));
    const targets = context.targets.get(key(MARK_MULTI));
    expect(targets?.map((item) => item.source.url)).toEqual(['https://a.example', 'https://b.example']);
    expect(targets?.map((item) => item.number)).toEqual([1, 2]);
  });

  it('accepts explicit ids before offset matching', () => {
    const context = citationContext(MARK_MULTI, JSON.stringify({
      annotations: [
        annotation('https://a.example', 'A', undefined, undefined, { citation_id: 'turn0search0' }),
        annotation('https://b.example', 'B', undefined, undefined, { citation_id: 'turn0search1' }),
      ],
    }));
    expect(context.targets.get(key(MARK_MULTI))?.map((item) => item.source.url)).toEqual(['https://a.example', 'https://b.example']);
  });

  it('resolves a prose citation regardless of markers in code before it', () => {
    const content = [
      `\`${MARK_A}\``,
      '',
      '```text',
      MARK_C,
      '```',
      '',
      `Prose ${MARK_B}`,
    ].join('\n');
    const context = citationContext(content, JSON.stringify({
      annotations: [annotation('https://prose.example', 'Prose', ...Object.values(span(content, MARK_B)) as [number, number])],
    }));
    expect(context.targets.get(key(MARK_B))?.[0].source.url).toBe('https://prose.example');
    expect(context.targets.has(key(MARK_A))).toBe(false);
  });

  it('marks a payload unavailable when its occurrences disagree on the source', () => {
    const content = `First ${MARK_A}\n\nSecond ${MARK_A}`;
    const first = span(content, MARK_A);
    const second = span(content, `${MARK_A}\n\nSecond ${MARK_A}`);
    const context = citationContext(content, JSON.stringify({
      annotations: [
        annotation('https://first.example', 'First', first.start, first.end),
        annotation('https://second.example', 'Second', second.start, second.end),
      ],
    }));
    expect(context.targets.get(key(MARK_A))).toBeUndefined();
    const agreed = citationContext(content, JSON.stringify({
      annotations: [
        annotation('https://same.example', 'Same', first.start, first.end),
        annotation('https://same.example', 'Same', second.start, second.end),
      ],
    }));
    expect(agreed.targets.get(key(MARK_A))?.[0].source.url).toBe('https://same.example');
  });

  it('leaves unknown or ambiguous markers without a URL', () => {
    expect(citationContext(MARK_A, JSON.stringify({
      annotations: [annotation('https://unrelated.example', 'Unrelated', 100, 120)],
    })).targets.size).toBe(0);
    expect(citationContext(MARK_A, JSON.stringify({
      annotations: [annotation('https://a.example', 'A', 5, 6)],
    })).targets.size).toBe(0);
  });

  it('only places a Gemini support at its exact byte span', () => {
    const grounding = (start: number, end: number) => JSON.stringify({
      groundingChunks: [{ web: { uri: 'https://quote.example', title: 'Quote' } }],
      groundingSupports: [{ segment: { startIndex: start, endIndex: end, text: 'cited phrase' }, groundingChunkIndices: [0] }],
    });
    expect(geminiInsertions('A cited phrase here.', grounding(2, 14))).toMatchObject([{ at: 14 }]);
    expect(geminiInsertions('A cited phrase here.', grounding(500, 512))).toEqual([]);
    expect(geminiInsertions('A cited phrase here.', grounding(0, 5))).toEqual([]);
    expect(geminiInsertions('A cited phrase here.', grounding(2, 14), 2)).toEqual([]);
  });

  it('drops unsafe URLs and survives malformed metadata', () => {
    expect(groundingSources(JSON.stringify({
      annotations: [annotation('javascript:alert(1)', 'Bad', 0, 1), annotation('data:text/html,x', 'Bad', 0, 1)],
    }))).toEqual([]);
    expect(groundingSources('not json')).toEqual([]);
    expect(citationContext(MARK_A, 'not json').targets.size).toBe(0);
  });
});
