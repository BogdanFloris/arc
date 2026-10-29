<script lang="ts">
  import { onDestroy, tick, untrack } from 'svelte';
  import { renderMarkdown } from './markdown';

  let { content, grounding = '', groundingOffset = 0, groundingByteOffset = 0, streaming = false, onrender }: {
    content: string;
    grounding?: string;
    groundingOffset?: number;
    groundingByteOffset?: number;
    streaming?: boolean;
    onrender?: () => void;
  } = $props();

  let html = $state('');
  let renderedContent = '';
  let renderedGrounding = '';
  let renderedOffset = 0;
  let renderedByteOffset = 0;
  let timer: ReturnType<typeof setTimeout> | undefined;
  let disposed = false;

  function current() {
    return content === renderedContent && grounding === renderedGrounding
      && groundingOffset === renderedOffset && groundingByteOffset === renderedByteOffset;
  }

  async function renderLatest() {
    if (timer) clearTimeout(timer);
    timer = undefined;
    if (current()) return;
    html = renderMarkdown(content, grounding, groundingOffset, groundingByteOffset);
    renderedContent = content;
    renderedGrounding = grounding;
    renderedOffset = groundingOffset;
    renderedByteOffset = groundingByteOffset;
    await tick();
    if (!disposed) onrender?.();
  }

  $effect(() => {
    const latest = content;
    const latestGrounding = grounding;
    const latestOffset = groundingOffset;
    const latestByteOffset = groundingByteOffset;
    const active = streaming;
    if (latest === renderedContent && latestGrounding === renderedGrounding
      && latestOffset === renderedOffset && latestByteOffset === renderedByteOffset) return;
    if (!active) {
      untrack(() => void renderLatest());
    } else if (!timer) {
      timer = setTimeout(() => void renderLatest(), 125);
    }
  });

  onDestroy(() => {
    disposed = true;
    if (timer) clearTimeout(timer);
  });
</script>

<div class="markdown">{@html html}</div>
