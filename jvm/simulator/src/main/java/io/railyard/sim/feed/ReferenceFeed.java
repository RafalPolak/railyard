package io.railyard.sim.feed;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.railyard.domain.DelayCause;
import io.railyard.sim.model.Network;
import io.railyard.sim.model.Rng;
import io.railyard.sim.model.World;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** Master data from the network registry. The manifest goes last, so it never names a file that is still missing. */
final class ReferenceFeed {

    private ReferenceFeed() {}

    /** All tables, the day before the simulation begins. */
    static List<FeedItem> items(World world) {
        Instant published = world.at(-1, 12);
        List<FeedItem> items = new ArrayList<>();
        List<Map<String, Object>> manifest = new ArrayList<>();
        tables(world.network()).forEach((table, csv) -> {
            byte[] content = csv.bytes(StandardCharsets.UTF_8);
            Map<String, Object> entry = new LinkedHashMap<>();
            entry.put("table", table);
            entry.put("path", table + ".csv");
            entry.put("sha256", HexFormat.of().formatHex(Rng.sha256(content)));
            entry.put("bytes", content.length);
            entry.put("rows", csv.rows());
            manifest.add(entry);
            items.add(file(table + ".csv", content, published));
        });
        Map<String, Object> document = new LinkedHashMap<>();
        document.put("schema_version", 1);
        document.put("files", manifest);
        String json = new ObjectMapper().valueToTree(document).toPrettyString() + "\n";
        items.add(file("manifest.json", json.getBytes(StandardCharsets.UTF_8), published));
        return items;
    }

    private static FeedItem file(String name, byte[] content, Instant published) {
        return new FeedItem.RemoteFile(Target.REGISTRY, "ref/" + name, content, FeedItem.Handover.PLAIN, published);
    }

    /** In the order in which they are written. */
    private static Map<String, Csv> tables(Network network) {
        Csv locations = new Csv(
                ",",
                "\n",
                "location_id",
                "name",
                "country",
                "kind",
                "timezone",
                "latitude",
                "longitude",
                "classification_tracks");
        Csv xref = new Csv(",", "\n", "code_system", "code", "location_id");
        for (Network.Location location : network.locations()) {
            locations.row(
                    location.id(),
                    location.name(),
                    location.locationCode().country(),
                    location.kind(),
                    location.timezone(),
                    location.latitude(),
                    location.longitude(),
                    location.tracks() == 0 ? "" : location.tracks());
            xref.row("TAF", location.code(), location.id());
            xref.row("TIPLOC", location.tiploc(), location.id());
            xref.row("PARTNER_B", location.localCode(), location.id());
        }
        Csv types = new Csv(",", "\n", "type_code", "description", "tare_t", "payload_t", "length_m");
        network.wagonTypes()
                .forEach(type ->
                        types.row(type.code(), type.description(), type.tareT(), type.payloadT(), type.lengthM()));
        Csv undertakings = new Csv(",", "\n", "ru_code", "name", "country");
        network.railwayUndertakings().forEach(ru -> undertakings.row(ru.code(), ru.name(), ru.country()));
        Csv causes = new Csv(",", "\n", "cause_code", "cause_group", "description", "responsible_party");
        network.delayCodes()
                .forEach(delay -> causes.row(
                        delay.code(), new DelayCause(delay.code()).group(), delay.description(), delay.party()));

        Map<String, Csv> tables = new LinkedHashMap<>();
        tables.put("locations", locations);
        tables.put("location_xref", xref);
        tables.put("wagon_types", types);
        tables.put("railway_undertakings", undertakings);
        tables.put("delay_codes", causes);
        return tables;
    }
}
