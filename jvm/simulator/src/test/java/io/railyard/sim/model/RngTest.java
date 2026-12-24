package io.railyard.sim.model;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import java.util.List;
import org.junit.jupiter.api.Test;

class RngTest {

    @Test
    void theNumbersAreTheSameOnEveryMachine() {
        // Expected values computed outside Java, from the algorithm in the Javadoc of java.util.Random
        Rng rng = Rng.of(42, "golden");
        assertThat(List.of(rng.below(1000), rng.below(1000), rng.below(1000))).isEqualTo(List.of(963, 720, 696));
        assertThat(rng.around(Duration.ofHours(1), 0.5)).isEqualTo(Duration.ofSeconds(3368));
    }

    @Test
    void streamsAreIndependent() {
        assertThat(Rng.of(42, "a").below(1 << 30)).isNotEqualTo(Rng.of(42, "b").below(1 << 30));
        assertThat(Rng.of(42, "a").below(1 << 30)).isNotEqualTo(Rng.of(43, "a").below(1 << 30));
        assertThat(Rng.of(42, "a").below(1 << 30)).isEqualTo(Rng.of(42, "a").below(1 << 30));
    }

    @Test
    void valuesStayInTheirRange() {
        Rng rng = Rng.of(1, "range");
        for (int i = 0; i < 1000; i++) {
            assertThat(rng.between(Duration.ofSeconds(-90), Duration.ofSeconds(90)))
                    .isBetween(Duration.ofSeconds(-90), Duration.ofSeconds(90));
        }
    }

    @Test
    void weightsDecideHowOftenAnItemIsPicked() {
        Rng rng = Rng.of(1, "weights");
        List<Integer> weights = List.of(0, 1, 3);
        int[] picked = new int[4];
        for (int i = 0; i < 10_000; i++) {
            picked[rng.pick(weights, Integer::doubleValue)]++;
        }
        assertThat(picked[0]).isZero();
        assertThat(picked[3]).isBetween(7300, 7700);
        assertThat(rng.<String>pick(List.of("a", "b"), item -> 0)).isEqualTo("b");
    }
}
