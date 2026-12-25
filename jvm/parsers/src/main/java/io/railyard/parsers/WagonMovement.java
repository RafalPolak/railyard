package io.railyard.parsers;

import io.railyard.domain.TrainUid;
import io.railyard.domain.WagonEvent;
import java.util.Optional;
import java.util.OptionalInt;

/**
 * A wagon movement in the words of a partner: same fields for everybody, but the wagon number is unchecked, the location
 * is still the partner's code and the time may still be local.
 *
 * @param codeSystem which column of the crosswalk {@code locationCode} belongs to
 */
public record WagonMovement(
        String wagonNumber,
        WagonEvent.Type type,
        String codeSystem,
        String locationCode,
        EventTime eventTime,
        Optional<TrainUid> train,
        OptionalInt track,
        EventTime reportedAt) {}
