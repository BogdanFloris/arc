import { describe, expect, it } from 'vitest';
import { renderMarkdown } from './markdown';
import { byteLength } from './grounding';

const MARK = '\uE200cite\uE202turn0search0\uE201';
const MARK_B = '\uE200cite\uE202turn1search1\uE201';
const MARK_MULTI = '\uE200cite\uE202turn0search0\uE202turn1search1\uE201';

function citation(url: string, title: string, start: number, end: number, extra = {}) {
  return { type: 'url_citation', url, title, start_index: start, end_index: end, ...extra };
}

describe('math rendering', () => {
  it('renders inline and block delimiters with KaTeX', () => {
    const html = renderMarkdown([
      'Inline \\(x_{b,t}\\) and $y$ stay in prose.',
      '',
      '$$',
      'x_{b,t}=E[\\text{token}_{b,t}]+P[t]',
      '$$',
      '',
      '\\[a+b\\]',
    ].join('\n'));
    expect(html).toContain('class="katex"');
    expect(html.match(/class="katex"/g)?.length).toBe(4);
    expect(html).toContain('class="katex-display"');
  });

  it('leaves ordinary money and unclosed delimiters alone', () => {
    const html = renderMarkdown('Costs $5 and $10, or $5, total $10.\n\nAn open \\(x stays literal.');
    expect(html).not.toContain('class="katex"');
    expect(html).toContain('$5 and $10');
    expect(html).toContain('An open (x stays literal.');
  });

  it('preserves math-looking text in inline and fenced code and escaped dollars', () => {
    const html = renderMarkdown([
      '`$x$` and `\\(y\\)` and \\$z\\$.',
      '',
      '```text',
      '$$',
      '\\[q\\]',
      '$$',
      '```',
    ].join('\n'));
    expect(html).not.toContain('class="katex"');
    expect(html).toContain('$x$');
    expect(html).toContain('\\(y\\)');
    expect(html).toContain('$z$');
    expect(html).toContain('\\[q\\]');
  });

  it('keeps raw HTML escaped and does not create links from untrusted math URLs', () => {
    const html = renderMarkdown('<img src=x onerror=alert(1)> \\href{javascript:alert(1)}{x}');
    expect(html).not.toContain('<img');
    expect(html).toContain('&lt;img');
    expect(html).not.toContain('href="javascript:');
  });

  it('renders math in link labels without breaking image alt text', () => {
    const html = renderMarkdown('[See $x$](https://example.com/) and ![image $z$](https://example.com/image.png)');
    expect(html).toContain('href="https://example.com/"');
    expect(html).toContain('class="katex"');
    expect(html).toContain('image $z$');
    expect(html).not.toContain('<img');
  });

  it('refuses trusted HTML and URL commands inside math', () => {
    const html = renderMarkdown('\\(\\href{javascript:alert(1)}{x}\\) and \\(\\htmlClass{unsafe}{x}\\) and \\(\\includegraphics{https://example.com/pixel}\\)');
    expect(html).not.toContain('href="javascript:');
    expect(html).not.toContain('class="unsafe"');
    expect(html).not.toContain('<img');
  });
});

describe('citation rendering', () => {
  it('shows unknown raw markers as source-unavailable without inventing a URL', () => {
    const html = renderMarkdown(`Before ${MARK} after.`, JSON.stringify({
      annotations: [citation('https://example.com/a', 'A', 100, 120)],
    }));
    expect(html).toContain('[source unavailable]');
    expect(html).not.toContain('href="https://example.com/a"');
  });

  it('maps a marker only through matching annotation offsets', () => {
    const content = `Before ${MARK} after.`;
    const start = content.indexOf(MARK);
    const html = renderMarkdown(content, JSON.stringify({
      annotations: [citation('https://example.com/a', 'A', start, start + MARK.length)],
    }));
    expect(html).toContain('href="https://example.com/a"');
    expect(html).toContain('>[1]</a>');
    expect(html).not.toContain('[source unavailable]');
  });

  it('keeps marker examples literal inside code and escapes raw HTML', () => {
    const html = renderMarkdown(`\`${MARK}\`\n\n\`\`\`text\n${MARK}\n\`\`\`\n\n<script>window.arcInjected=true</script>`);
    expect(html).not.toContain('citation-unavailable');
    expect(html).toContain(MARK);
    expect(html).toContain('&lt;script&gt;');
  });

  it('ignores markers in code when ordering later citations', () => {
    const content = `\`${MARK}\`\n\n\`\`\`text\n${MARK}\n\`\`\`\n\nProse ${MARK_B}`;
    const start = content.indexOf(MARK_B);
    const html = renderMarkdown(content, JSON.stringify({
      annotations: [citation('https://prose.example', 'Prose', start, start + MARK_B.length)],
    }));
    expect(html).toContain('href="https://prose.example"');
    expect(html.match(/href="https:\/\/prose.example"/g)?.length).toBe(1);
  });

  it('maps markers in later paragraphs, lists, and quotes despite paragraph-local tokens', () => {
    const content = `First ${MARK}\n\nSecond ${MARK_B}\n\n- list ${MARK_MULTI}`;
    const entries = [
      citation('https://a.example', 'A', content.indexOf(MARK), content.indexOf(MARK) + MARK.length),
      citation('https://b.example', 'B', content.indexOf(MARK_B), content.indexOf(MARK_B) + MARK_B.length),
      citation('https://a.example', 'A', content.indexOf(MARK_MULTI), content.indexOf(MARK_MULTI) + MARK_MULTI.length),
      citation('https://b.example', 'B', content.indexOf(MARK_MULTI), content.indexOf(MARK_MULTI) + MARK_MULTI.length),
    ];
    const html = renderMarkdown(content, JSON.stringify({ annotations: entries }));
    expect(html).toContain('href="https://a.example"');
    expect(html).toContain('href="https://b.example"');
    expect(html).not.toContain('[source unavailable]');
    expect(html.match(/href="https:\/\/a.example"/g)?.length).toBe(2);
  });

  it('counts astral prefixes in code points for annotation spans', () => {
    const content = `😀 ${MARK}`;
    const start = Array.from(content.slice(0, content.indexOf(MARK))).length;
    const html = renderMarkdown(content, JSON.stringify({
      annotations: [citation('https://astral.example', 'Astral', start, start + MARK.length)],
    }));
    expect(html).toContain('href="https://astral.example"');
  });

  it('adds inline numbers for verified Gemini support spans', () => {
    const content = 'Arc Core shipped 3.5 this week.';
    const grounding = JSON.stringify({
      groundingChunks: [{ web: { uri: 'https://example.test/arc', title: 'Arc Core 3.5' } }],
      groundingSupports: [{
        segment: { startIndex: 4, endIndex: 13, text: 'Core ship' },
        groundingChunkIndices: [0],
      }],
    });
    const html = renderMarkdown(content, grounding);
    expect(html).toContain('Core ship<sup class="citation"><a href="https://example.test/arc"');
    expect(html).toContain('>[1]</a>');
  });

  it('adds a Gemini number when the cited span ends the message', () => {
    const content = 'Shipped 3.5 this week';
    const html = renderMarkdown(content, JSON.stringify({
      groundingChunks: [{ web: { uri: 'https://end.example', title: 'End' } }],
      groundingSupports: [{ segment: { startIndex: 12, endIndex: 21, text: 'this week' }, groundingChunkIndices: [0] }],
    }));
    expect(html).toContain('this week<sup class="citation"><a href="https://end.example"');
  });

  it('verifies Gemini offsets in UTF-8 bytes and leaves unverifiable spans alone', () => {
    const content = 'Über Arc Core shipped.';
    const bytes = new TextEncoder().encode(content.slice(0, content.indexOf('Arc Core') + 8)).length;
    const verified = renderMarkdown(content, JSON.stringify({
      groundingChunks: [{ web: { uri: 'https://bytes.example', title: 'Bytes' } }],
      groundingSupports: [{ segment: { startIndex: bytes - 8, endIndex: bytes, text: 'Arc Core' }, groundingChunkIndices: [0] }],
    }));
    expect(verified).toContain('Arc Core<sup class="citation">');
    const wrongQuote = renderMarkdown(content, JSON.stringify({
      groundingChunks: [{ web: { uri: 'https://bytes.example', title: 'Bytes' } }],
      groundingSupports: [{ segment: { startIndex: bytes - 8, endIndex: bytes, text: 'not the quote' }, groundingChunkIndices: [0] }],
    }));
    expect(wrongQuote).not.toContain('sup class="citation"');
    const laterPart = renderMarkdown(content, JSON.stringify({
      groundingChunks: [{ web: { uri: 'https://bytes.example', title: 'Bytes' } }],
      groundingSupports: [{ segment: { startIndex: 0, endIndex: 4, partIndex: 1, text: 'Über' }, groundingChunkIndices: [0] }],
    }));
    expect(laterPart).not.toContain('sup class="citation"');
  });

  it('never inserts Gemini numbers inside code or links', () => {
    const quoted = 'fn main';
    for (const content of [`\`\`\`text\n${quoted}() {}\n\`\`\``, `Use \`${quoted}\` here.`]) {
      const start = byteLength(content.slice(0, content.indexOf(quoted)));
      const html = renderMarkdown(content, JSON.stringify({
        groundingChunks: [{ web: { uri: 'https://code.example', title: 'Code' } }],
        groundingSupports: [{ segment: { startIndex: start, endIndex: start + quoted.length, text: quoted }, groundingChunkIndices: [0] }],
      }));
      expect(html).not.toContain('sup class="citation"');
      expect(html).toContain(quoted);
    }
  });

  it('subtracts a live byte prefix so a later segment cites its own repeated quote', () => {
    const earlier = 'α🙂 note about the word arc';
    const final = 'The arc is up.';
    const prefix = byteLength(earlier);
    const at = final.indexOf('arc');
    const grounding = JSON.stringify({
      groundingChunks: [{ web: { uri: 'https://final.example', title: 'Final' } }],
      groundingSupports: [{ segment: { startIndex: prefix + at, endIndex: prefix + at + 3, text: 'arc' }, groundingChunkIndices: [0] }],
    });
    const finalOnly = renderMarkdown(final, grounding, 0, prefix);
    expect(finalOnly).toContain('The arc<sup class="citation"><a href="https://final.example"');
    expect(finalOnly.match(/sup class="citation"/g)?.length).toBe(1);
    const earlierOnly = renderMarkdown(earlier, grounding, 0, 0);
    expect(earlierOnly).not.toContain('sup class="citation"');
  });

  it('has no code-point or unique-quote fallback for Gemini offsets', () => {
    const content = 'Über arc and arc again.';
    const codepoints = content.indexOf('arc');
    const codepointOnly = renderMarkdown(content, JSON.stringify({
      groundingChunks: [{ web: { uri: 'https://bytes.example', title: 'Bytes' } }],
      groundingSupports: [{ segment: { startIndex: codepoints, endIndex: codepoints + 3, text: 'arc' }, groundingChunkIndices: [0] }],
    }));
    expect(codepointOnly).not.toContain('sup class="citation"');
    const repeated = renderMarkdown('Arc again and Arc again.', JSON.stringify({
      groundingChunks: [{ web: { uri: 'https://repeat.example', title: 'Repeat' } }],
      groundingSupports: [{ segment: { startIndex: 500, endIndex: 508, text: 'Arc again' }, groundingChunkIndices: [0] }],
    }));
    expect(repeated).not.toContain('sup class="citation"');
  });

  it('keeps each citation on its own source when decoys precede prose citations', () => {
    const decoys = [
      `    indented ${MARK_MULTI}`,
      '',
      `![alt ${MARK_MULTI}](https://images.example/pic.png)`,
      '',
      `[link](https://example.com "title ${MARK_MULTI}")`,
      '',
      'Escaped \\` tick ' + MARK_MULTI,
    ].join('\n');
    const content = `${decoys}\n\nFirst ${MARK}\n\nSecond ${MARK_B}`;
    const aAt = content.indexOf(MARK);
    const bAt = content.lastIndexOf(MARK_B);
    const html = renderMarkdown(content, JSON.stringify({
      annotations: [
        citation('https://a.example', 'A', aAt, aAt + MARK.length),
        citation('https://b.example', 'B', bAt, bAt + MARK_B.length),
      ],
    }));
    expect(html).toContain('First <sup class="citation"><a href="https://a.example"');
    expect(html).toContain('Second <sup class="citation"><a href="https://b.example"');
    expect(html.match(/href="https:\/\/a.example"/g)?.length).toBe(1);
    expect(html.match(/href="https:\/\/b.example"/g)?.length).toBe(1);
    expect(html.match(/sup class="citation"/g)?.length).toBe(2);
    expect(html).not.toContain('indented <sup');
    expect(html.match(/sup class="citation-unavailable"/g)?.length).toBe(1);
  });

  it('renders every reference in a multi-source marker', () => {
    const html = renderMarkdown(`Text ${MARK_MULTI}`, JSON.stringify({
      annotations: [
        citation('https://a.example', 'A', 5, 5 + MARK_MULTI.length),
        citation('https://b.example', 'B', 5, 5 + MARK_MULTI.length),
      ],
    }));
    expect(html.match(/href="https:\/\/a.example"/g)?.length).toBe(1);
    expect(html.match(/href="https:\/\/b.example"/g)?.length).toBe(1);
    expect(html).toContain('>[1]</a>');
    expect(html).toContain('>[2]</a>');
  });
});
