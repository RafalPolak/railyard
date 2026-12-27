package io.railyard.sim.feed;

import io.railyard.sim.model.Scenario;
import io.railyard.sim.model.World;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * A simulated world, ready to be published.
 *
 * @param items what the partners send, in the order in which it becomes available
 * @param truth file name to content
 * @param summary counts for people and tests
 */
public record Dispatch(
        DispatchRequest request, List<FeedItem> items, Map<String, byte[]> truth, Map<String, Object> summary) {

    private static final Logger LOG = LoggerFactory.getLogger(Dispatch.class);

    /** Simulates the world and writes everything that partners would send about it. Nothing leaves the memory yet. */
    public static Dispatch prepare(DispatchRequest request) {
        long started = System.nanoTime();
        World world = World.simulate(
                Scenario.load(request.scenario()),
                request.startDate(),
                request.days(),
                request.seed(),
                request.volume());
        Map<String, Double> rates = Faults.profiles().get(request.faultProfile());
        List<Faults.Injected> injected = new ArrayList<>();

        // All feeds are always built: which targets are switched on must not change what the others get.
        List<FeedItem> items = new ArrayList<>(ReferenceFeed.items(world));
        items.addAll(PartnerAFeed.items(world, new Faults(rates, Target.FTP_A, request.seed(), injected)));
        items.addAll(PartnerBFeed.items(world, new Faults(rates, Target.FTP_B, request.seed(), injected)));
        Faults sftp = new Faults(rates, Target.SFTP, request.seed(), injected);
        items.addAll(TimetableFeed.items(world, sftp));
        items.addAll(DelayReportFeed.items(world, sftp));
        items.addAll(TrainRunningFeed.items(world, new Faults(rates, Target.KAFKA, request.seed(), injected)));
        List<FeedItem.RowChange> fleet = FleetFeed.changes(world);
        items.addAll(fleet);
        items.addAll(WeatherFeed.items(world));
        items.removeIf(item -> !request.targets().contains(item.target()));
        items.sort(Comparator.comparing(FeedItem::availableAt));

        Map<String, Object> summary = summary(request, world, items, injected);
        LOG.info("simulated in {} ms: {}", (System.nanoTime() - started) / 1_000_000, summary);
        return new Dispatch(request, List.copyOf(items), Truth.files(world, injected, fleet), summary);
    }

    /** Counts of what is published, of what is true, and of what was broken on purpose. */
    private static Map<String, Object> summary(
            DispatchRequest request, World world, List<FeedItem> items, List<Faults.Injected> injected) {
        Map<String, Integer> published = new TreeMap<>();
        items.forEach(item -> published.merge(item.target().toString(), 1, Integer::sum));
        Map<String, Integer> faults = new TreeMap<>();
        injected.forEach(fault -> faults.merge(fault.fault().name(), 1, Integer::sum));
        Map<String, Object> truth = new LinkedHashMap<>();
        truth.put("trains", world.history().runs().size());
        truth.put("train_passings", world.history().passings().size());
        truth.put("delay_incidents", world.history().incidents().size());
        truth.put("wagon_events", world.history().wagonEvents().size());

        Map<String, Object> summary = new LinkedHashMap<>();
        summary.put("scenario", request.scenario());
        summary.put("start_date", request.startDate().toString());
        summary.put("days", request.days());
        summary.put("seed", request.seed());
        summary.put("volume", request.volume());
        summary.put("fault_profile", request.faultProfile());
        summary.put("published", published);
        summary.put("truth", truth);
        summary.put("faults", faults);
        return summary;
    }
}
