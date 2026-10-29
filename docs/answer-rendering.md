# Math, citations, and search activity

Both text clients render answers without changing archived message text.

## Math

The web/PWA bundles KaTeX and its fonts locally. It supports `\(...\)` and
`$...$` inline math, plus `\[...\]` and `$$...$$` display blocks. Trusted HTML
and URL commands are disabled. Code examples stay literal.

The terminal uses readable text notation, not image-based typesetting:

```text
x[b,t] = E[token[b,t]] + P[t]
```

It handles common symbols, text wrappers, and grouped subscripts/superscripts.
Unsupported commands stay visible; it is not a complete TeX implementation.

## Search and citations

Collapsed activity shows supplied search queries and opened URLs. Codex can
send the action only when its hosted call finishes; before then ARC cannot
show a query it has not received.

Citations resolve from recorded source metadata, never reference numbering.
Known sources appear as HTTP/HTTPS links in the browser and URLs in the
terminal. Missing or conflicting metadata produces `[source unavailable]`.
Old answers with no saved URLs cannot have their links reconstructed.

History grounding addresses each assistant message. Live turn-end grounding
combines completion steps: Codex offsets count characters, while Gemini
support offsets count UTF-8 bytes. Gemini chunk indices are accumulated and
rebased without deduplicating the indexed chunks. Each client deduplicates
only its displayed source list.

Codex's non-BMP offset convention and later-content-part offsets remain
unverified. Those annotations retain their URLs but not inline positions.
Observed saved BMP annotations use exclusive ends. Gemini inline supports
require an exact quoted-text match and a supported part index.

Live source numbers span the turn; after reload they are local to each
recorded message. The numbers may change, but their source URLs do not.

## Verification

Rust tests cover stream annotation collection, repeated sources, completion
boundaries, replay, steering, readable equations, and a rendered TUI frame.
Web unit and Chromium tests cover math, code and HTML safety, citation
mapping, live delivery, history reload, and query/URL activity.

No real-provider search or installed-iPhone acceptance is implied by these
tests. Build/install the native clients and deploy the web app separately.
