package io.railyard.domain;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Instant;
import java.util.List;
import org.junit.jupiter.api.Test;

class WagonEventTest {

    private static final WagonNumber WAGON = WagonNumber.parse("21 81 2471 217-3");
    private static final LocationCode YARD = LocationCode.parse("XA10010");
    private static final Instant AT = Instant.parse("2026-03-29T01:00:00Z");
    private static final TrainUid TRAIN = TrainUid.parse("60100/2026-03-28");

    private static final List<WagonEvent> ONE_OF_EACH = List.of(
            new WagonEvent.Arrived(WAGON, YARD, AT, TRAIN),
            new WagonEvent.Inspected(WAGON, YARD, AT),
            new WagonEvent.BadOrdered(WAGON, YARD, AT),
            new WagonEvent.Humped(WAGON, YARD, AT),
            new WagonEvent.Classified(WAGON, YARD, AT, 7),
            new WagonEvent.Assembled(WAGON, YARD, AT, TRAIN),
            new WagonEvent.Departed(WAGON, YARD, AT, TRAIN),
            new WagonEvent.Delivered(WAGON, YARD, AT),
            new WagonEvent.Released(WAGON, YARD, AT));

    @Test
    void everyKindOfEventHasItsType() {
        assertThat(ONE_OF_EACH).extracting(WagonEvent::type).containsExactly(WagonEvent.Type.values());
    }

    @Test
    void onlyEventsOnATrainNameOne() {
        assertThat(ONE_OF_EACH)
                .filteredOn(event -> event.onTrain().isPresent())
                .extracting(WagonEvent::type)
                .containsExactly(WagonEvent.Type.ARRIVED, WagonEvent.Type.ASSEMBLED, WagonEvent.Type.DEPARTED);
    }
}
