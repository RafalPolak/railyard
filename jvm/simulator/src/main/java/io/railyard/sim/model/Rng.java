package io.railyard.sim.model;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Duration;
import java.util.List;
import java.util.Random;
import java.util.function.ToDoubleFunction;

/**
 * A named stream of random numbers. Every part of the simulator has its own stream, so drawing one more number in one
 * place does not change anything elsewhere.
 *
 * <p>Uses {@link Random} because its algorithm is part of the Java specification, and {@link StrictMath} because
 * {@link Math} may differ in the last bit between machines. Both are needed for byte-identical output everywhere.
 */
public final class Rng {

    private final Random random;

    private Rng(long seed) {
        this.random = new Random(seed);
    }

    /** The stream with this name. The same seed and name always give the same numbers. */
    public static Rng of(long seed, String stream) {
        return new Rng(ByteBuffer.wrap(sha256((seed + "/" + stream).getBytes(StandardCharsets.UTF_8)))
                .getLong());
    }

    /** A hash that is the same everywhere, unlike {@code hashCode}. */
    public static byte[] sha256(byte[] content) {
        try {
            return MessageDigest.getInstance("SHA-256").digest(content);
        } catch (NoSuchAlgorithmException impossible) {
            throw new IllegalStateException("every Java platform has SHA-256", impossible);
        }
    }

    /** True with this probability, from 0 to 1. */
    public boolean chance(double probability) {
        return random.nextDouble() < probability;
    }

    /** From 0 (inclusive) to bound (exclusive). */
    public int below(int bound) {
        return random.nextInt(bound);
    }

    /** Whole seconds, evenly spread between the two. */
    public Duration between(Duration from, Duration to) {
        double span = to.minus(from).toSeconds() * random.nextDouble();
        return from.plusSeconds(StrictMath.round(span));
    }

    /** Whole seconds, log-normal: most values near the median, with a long tail. Good for work and for trouble. */
    public Duration around(Duration median, double sigma) {
        return Duration.ofSeconds(StrictMath.round(median.toSeconds() * StrictMath.exp(sigma * random.nextGaussian())));
    }

    /** Any of them, each as likely as the others. */
    public <T> T pick(List<T> items) {
        return items.get(random.nextInt(items.size()));
    }

    /** Picks with a probability proportional to the weight. */
    public <T> T pick(List<T> items, ToDoubleFunction<T> weight) {
        double left = random.nextDouble() * items.stream().mapToDouble(weight).sum();
        for (T item : items) {
            left -= weight.applyAsDouble(item);
            if (left < 0) {
                return item;
            }
        }
        return items.getLast();
    }
}
