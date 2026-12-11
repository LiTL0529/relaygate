package io.relaygate.protocol;

import com.fasterxml.jackson.databind.node.ObjectNode;
import io.relaygate.common.Json;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class TokenEstimatorTest {

    @Test
    void countsCjkPerCharacterAndLatinPerFourChars() {
        assertThat(TokenEstimator.estimate("你好世界")).isEqualTo(4);
        assertThat(TokenEstimator.estimate("abcdefgh")).isEqualTo(2);
        assertThat(TokenEstimator.estimate("hi 你好")).isEqualTo(3); // "hi " -> 1, 你好 -> 2
        assertThat(TokenEstimator.estimate("")).isZero();
    }

    @Test
    void promptEstimateIncludesMessageOverheadAndTools() {
        ChatRequest plain = ChatRequest.from((ObjectNode) Json.read(
                "{\"model\":\"m\",\"messages\":[{\"role\":\"user\",\"content\":\"abcd\"}]}"));
        ChatRequest withTools = ChatRequest.from((ObjectNode) Json.read(
                "{\"model\":\"m\",\"messages\":[{\"role\":\"user\",\"content\":\"abcd\"}],\"tools\":[{\"type\":\"function\",\"function\":{\"name\":\"x\"}}]}"));
        assertThat(TokenEstimator.estimatePrompt(plain)).isEqualTo(3 + 4 + 1);
        assertThat(TokenEstimator.estimatePrompt(withTools)).isGreaterThan(TokenEstimator.estimatePrompt(plain));
    }
}
