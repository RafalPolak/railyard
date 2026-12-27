package io.railyard.domain;

import java.time.Instant;
import java.util.Optional;

/**
 * What can happen to a wagon, independent of which partner reports it and in which format. The interface is sealed, so
 * the compiler points at every {@code switch} that forgets a new kind of event.
 */
public sealed interface WagonEvent {

    /** Which wagon. */
    WagonNumber wagon();

    /** Where it happened. */
    LocationCode location();

    /** When it happened, which is not when it was reported. */
    Instant at();

    /** The kind of event as a plain name, for formats and tables. */
    enum Type {
        ARRIVED,
        INSPECTED,
        BAD_ORDERED,
        HUMPED,
        CLASSIFIED,
        ASSEMBLED,
        DEPARTED,
        DELIVERED,
        RELEASED
    }

    /** The kind of this event. The compiler makes sure that no kind is forgotten. */
    default Type type() {
        return switch (this) {
            case Arrived event -> Type.ARRIVED;
            case Inspected event -> Type.INSPECTED;
            case BadOrdered event -> Type.BAD_ORDERED;
            case Humped event -> Type.HUMPED;
            case Classified event -> Type.CLASSIFIED;
            case Assembled event -> Type.ASSEMBLED;
            case Departed event -> Type.DEPARTED;
            case Delivered event -> Type.DELIVERED;
            case Released event -> Type.RELEASED;
        };
    }

    /** The train the wagon was on, for the events that involve one. */
    default Optional<TrainUid> onTrain() {
        return switch (this) {
            case Arrived event -> Optional.of(event.train);
            case Assembled event -> Optional.of(event.train);
            case Departed event -> Optional.of(event.train);
            default -> Optional.empty();
        };
    }

    /** Reached a yard or terminal on a train. */
    record Arrived(WagonNumber wagon, LocationCode location, Instant at, TrainUid train) implements WagonEvent {}

    /** Somebody has looked at the wagon, and it may go on. */
    record Inspected(WagonNumber wagon, LocationCode location, Instant at) implements WagonEvent {}

    /** Failed the inspection and waits for repair on the rip track. */
    record BadOrdered(WagonNumber wagon, LocationCode location, Instant at) implements WagonEvent {}

    /** Pushed over the hump, and now rolling to its track. */
    record Humped(WagonNumber wagon, LocationCode location, Instant at) implements WagonEvent {}

    /** Standing on the track where wagons for the same next stop are collected. */
    record Classified(WagonNumber wagon, LocationCode location, Instant at, int track) implements WagonEvent {}

    /** Coupled into an outbound train that has not left yet. */
    record Assembled(WagonNumber wagon, LocationCode location, Instant at, TrainUid train) implements WagonEvent {}

    /** Left on a train. */
    record Departed(WagonNumber wagon, LocationCode location, Instant at, TrainUid train) implements WagonEvent {}

    /** Handed over to the consignee. */
    record Delivered(WagonNumber wagon, LocationCode location, Instant at) implements WagonEvent {}

    /** Given back by the customer, ready for its next trip. */
    record Released(WagonNumber wagon, LocationCode location, Instant at) implements WagonEvent {}
}
