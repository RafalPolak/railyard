package io.railyard.domain;

import java.util.Arrays;

/** A two-digit delay cause. The first digit is the group, in the style of UIC leaflet 450-2. */
public record DelayCause(String code) {

    /** What the causes of a group have in common is who can do something about them. */
    public enum Group {
        OPERATIONS("1"),
        INFRASTRUCTURE("23"),
        ROLLING_STOCK("56"),
        EXTERNAL("8"),
        /** Knock-on: the train was late because another train was. */
        SECONDARY("9");

        private final String firstDigits;

        Group(String firstDigits) {
            this.firstDigits = firstDigits;
        }
    }

    public DelayCause {
        if (!code.matches("[1235689][0-9]")) {
            throw new IllegalArgumentException("not a delay cause: '" + code + "'");
        }
    }

    /** The same for data from outside, where a mistake is a value and not an exception. */
    public static Validation<DataError, DelayCause> validate(String text) {
        return DataError.check(DataError.Reason.INVALID_DELAY_CAUSE, () -> new DelayCause(text));
    }

    /** The group that the first digit stands for. */
    public Group group() {
        return Arrays.stream(Group.values())
                .filter(group -> group.firstDigits.contains(code.substring(0, 1)))
                .findFirst()
                .orElseThrow();
    }

    @Override
    public String toString() {
        return code;
    }
}
