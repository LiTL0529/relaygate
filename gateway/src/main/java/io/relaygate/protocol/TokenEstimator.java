package io.relaygate.protocol;

import com.fasterxml.jackson.databind.JsonNode;

/**
 * Cheap token estimate used only for <em>pre-deduction</em> before a request is sent upstream and for streams that
 * end without a usage report (client disconnect). Billing always settles on the upstream-reported usage when
 * there is one.
 * <p>
 * Heuristic: one token per CJK character, one token per ~4 other characters. Exact tokenizers differ per vendor
 * (tiktoken, Qwen, DeepSeek, Claude all disagree), so an exact count here would still be wrong for most
 * deployments behind the same alias - a deliberately simple estimate plus settlement is the robust design.
 */
public final class TokenEstimator {
    private static final int PER_MESSAGE_OVERHEAD = 4;

    private TokenEstimator() {
    }

    public static long estimatePrompt(ChatRequest req) {
        Counter c = new Counter();
        long overhead = 3;
        for (JsonNode m : req.messages()) {
            overhead += PER_MESSAGE_OVERHEAD;
            c.add(ChatRequest.text(m.get("content")));
            JsonNode toolCalls = m.get("tool_calls");
            if (toolCalls != null) c.add(toolCalls.toString());
        }
        JsonNode tools = req.body().get("tools");
        if (tools != null) c.add(tools.toString());
        return overhead + c.tokens();
    }

    public static long estimate(CharSequence s) {
        Counter c = new Counter();
        c.add(s);
        return c.tokens();
    }

    /** Incremental counter, so streamed text never has to be buffered just to be counted. */
    public static final class Counter {
        private long cjk;
        private long other;

        public void add(CharSequence s) {
            if (s == null) return;
            for (int i = 0; i < s.length(); ) {
                int cp = Character.codePointAt(s, i);
                if (isCjk(cp)) cjk++;
                else other++;
                i += Character.charCount(cp);
            }
        }

        public long tokens() {
            return cjk + (other + 3) / 4;
        }
    }

    static boolean isCjk(int cp) {
        return (cp >= 0x4E00 && cp <= 0x9FFF)      // CJK unified ideographs
                || (cp >= 0x3400 && cp <= 0x4DBF)  // extension A
                || (cp >= 0x3040 && cp <= 0x30FF)  // hiragana + katakana
                || (cp >= 0xAC00 && cp <= 0xD7AF)  // hangul
                || (cp >= 0xF900 && cp <= 0xFAFF)  // compatibility ideographs
                || (cp >= 0x3000 && cp <= 0x303F)  // CJK punctuation
                || (cp >= 0xFF00 && cp <= 0xFFEF)  // full-width forms
                || (cp >= 0x20000 && cp <= 0x2FA1F);
    }
}
