package io.railyard.sim.feed;

import com.fasterxml.jackson.dataformat.yaml.YAMLMapper;
import io.railyard.sim.model.Rng;
import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.TreeMap;

/** Rolls the dice for one feed and remembers every fault, because the ground truth has to know them. */
final class Faults {

    /** @param subject which record or file was hit */
    record Injected(Fault fault, Target target, String subject) {}

    private final Map<String, Double> rates;
    private final Target target;
    private final Rng rng;
    private final List<Injected> log;

    Faults(Map<String, Double> rates, Target target, long seed, List<Injected> log) {
        this.rates = rates;
        this.target = target;
        this.rng = Rng.of(seed, "faults/" + target);
        this.log = log;
    }

    /** The profiles of {@code sim/faults.yaml}: name, then fault, then rate. */
    static Map<String, Map<String, Double>> profiles() {
        try (InputStream stream = Faults.class.getResourceAsStream("/sim/faults.yaml")) {
            Map<String, Map<String, Double>> profiles = new TreeMap<>();
            new YAMLMapper().readTree(stream).properties().forEach(profile -> {
                Map<String, Double> rates = new TreeMap<>();
                profile.getValue()
                        .properties()
                        .forEach(
                                rate -> rates.put(rate.getKey(), rate.getValue().asDouble()));
                profiles.put(profile.getKey(), rates);
            });
            return profiles;
        } catch (IOException broken) {
            throw new UncheckedIOException(broken);
        }
    }

    /** Whether the fault strikes here. If so, it is on the record. */
    boolean strike(Fault fault, String subject) {
        boolean struck = rng.chance(rates.getOrDefault(fault.name().toLowerCase(Locale.ROOT), 0.0));
        if (struck) {
            log.add(new Injected(fault, target, subject));
        }
        return struck;
    }

    /** For how bad it gets. A stream of its own, so that faults do not change what really happens. */
    Rng rng() {
        return rng;
    }

    /** What arrives when a partner sends this file: usually the file, sometimes a mess and a second attempt. */
    Collection<FeedItem> deliver(FeedItem.RemoteFile file, byte[] wronglyEncoded) {
        List<FeedItem> sent = new ArrayList<>();
        Instant when = file.availableAt();
        byte[] good = file.content();
        byte[] bad = good;
        if (strike(Fault.TRUNCATED_FILE, file.path())) {
            bad = Arrays.copyOf(good, good.length * 3 / 5);
        } else if (wronglyEncoded.length > 0 && strike(Fault.WRONG_ENCODING, file.path())) {
            bad = wronglyEncoded;
        }
        sent.add(file.with(file.path(), bad, when));
        if (bad != good) {
            sent.add(file.with(sibling(file.path(), "corrected"), good, when.plusSeconds(3600)));
        }
        if (strike(Fault.RESENT_FILE, file.path())) {
            sent.add(file.with(sibling(file.path(), "resent"), bad, when.plusSeconds(7200)));
        }
        if (strike(Fault.EMPTY_FILE, file.path())) {
            sent.add(file.with(sibling(file.path(), "empty"), new byte[0], when.plusSeconds(60)));
        }
        if (file.handover() == FeedItem.Handover.MARKER && strike(Fault.ORPHAN_MARKER, file.path())) {
            String marker = sibling(file.path(), "lost") + ".done";
            sent.add(new FeedItem.RemoteFile(
                    file.target(), marker, new byte[0], FeedItem.Handover.PLAIN, when.plusSeconds(120)));
        }
        return sent;
    }

    private static String sibling(String path, String suffix) {
        int dot = path.lastIndexOf('.');
        return path.substring(0, dot) + "_" + suffix + path.substring(dot);
    }
}
