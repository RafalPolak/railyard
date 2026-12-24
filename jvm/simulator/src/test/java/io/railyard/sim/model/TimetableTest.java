package io.railyard.sim.model;

import static org.assertj.core.api.Assertions.assertThat;

import io.railyard.sim.model.Timetable.Change;
import io.railyard.sim.model.Timetable.Stp;
import io.railyard.sim.model.Timetable.Transaction;
import java.time.LocalDate;
import java.util.List;
import java.util.stream.IntStream;
import org.junit.jupiter.api.Test;

class TimetableTest {

    private static final LocalDate MONDAY = LocalDate.of(2026, 3, 23);
    private static final Network NETWORK = Network.load();
    private static final Timetable TIMETABLE = Timetable.plan(NETWORK, MONDAY, 14, 42);

    private static List<Change> changes(Transaction transaction, Stp stp) {
        return TIMETABLE.changes().stream()
                .filter(change -> change.transaction() == transaction && change.stp() == stp)
                .toList();
    }

    private static TrainPath effective(Change change) {
        return TIMETABLE.effective(change.date()).stream()
                .filter(path -> path.uid().equals(change.path().uid()))
                .findFirst()
                .orElse(null);
    }

    @Test
    void twoWeeksContainEveryKindOfChange() {
        assertThat(changes(Transaction.NEW, Stp.CANCELLED)).isNotEmpty();
        assertThat(changes(Transaction.DELETE, Stp.CANCELLED)).isNotEmpty();
        assertThat(changes(Transaction.NEW, Stp.OVERLAY)).isNotEmpty();
        assertThat(changes(Transaction.REVISE, Stp.OVERLAY)).isNotEmpty();
        assertThat(changes(Transaction.NEW, Stp.NEW)).isNotEmpty();
        assertThat(TIMETABLE.changes())
                .allSatisfy(change -> assertThat(change.announced()).isBefore(change.date()));
    }

    @Test
    void aCancelledTrainDoesNotRunUnlessTheCancellationIsWithdrawn() {
        List<Change> withdrawn = changes(Transaction.DELETE, Stp.CANCELLED);
        assertThat(withdrawn).allSatisfy(change -> assertThat(effective(change)).isEqualTo(change.path()));
        assertThat(changes(Transaction.NEW, Stp.CANCELLED))
                .filteredOn(change -> withdrawn.stream()
                        .noneMatch(other -> other.path().equals(change.path())
                                && other.date().equals(change.date())))
                .isNotEmpty()
                .allSatisfy(change -> assertThat(effective(change)).isNull());
    }

    @Test
    void theLastWordOnATrainCounts() {
        assertThat(changes(Transaction.REVISE, Stp.OVERLAY))
                .allSatisfy(change -> assertThat(effective(change)).isEqualTo(change.path()));
        assertThat(changes(Transaction.NEW, Stp.NEW))
                .allSatisfy(change -> assertThat(effective(change)).isEqualTo(change.path()));
    }

    @Test
    void servicesRestOnTheirDaysOff() {
        LocalDate sunday = MONDAY.plusDays(6);
        assertThat(sunday.getDayOfWeek().getValue()).isEqualTo(7);
        assertThat(TIMETABLE.effective(sunday)).noneMatch(path -> path.uid().startsWith("R602"));
        assertThat(TIMETABLE.effective(MONDAY)).anyMatch(path -> path.uid().startsWith("R602"));
    }

    @Test
    void reTimingNeverMovesATrainToAnotherDay() {
        // Many seeds, so that late evening trains are hit too
        List<Change> overlays = IntStream.range(0, 40)
                .mapToObj(seed -> Timetable.plan(NETWORK, MONDAY, 7, seed))
                .flatMap(plan -> plan.changes().stream())
                .filter(change -> change.stp() == Stp.OVERLAY)
                .toList();
        assertThat(overlays)
                .anySatisfy(change -> assertThat(shiftedMinutes(change)).isNegative());
        assertThat(overlays)
                .allSatisfy(
                        change -> assertThat(Math.abs(shiftedMinutes(change))).isBetween(15L, 90L));
    }

    private static long shiftedMinutes(Change change) {
        TrainPath before = NETWORK.trainPaths().stream()
                .filter(path -> path.uid().equals(change.path().uid()))
                .findFirst()
                .orElseThrow();
        return (change.path().departure().toSecondOfDay() - before.departure().toSecondOfDay()) / 60;
    }
}
