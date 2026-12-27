package io.railyard.domain;

import java.util.regex.Pattern;

/**
 * A UIC wagon number: 11 digits plus a check digit, e.g. {@code 21 81 2471 217-3}.
 *
 * <p>The value is always the 12 bare digits, so two spellings of the same wagon are equal.
 */
public record WagonNumber(String digits) {

    private static final Pattern TWELVE_DIGITS = Pattern.compile("[0-9]{12}");
    private static final Pattern SEPARATORS = Pattern.compile("[ -]");

    public WagonNumber {
        if (!TWELVE_DIGITS.matcher(digits).matches()) {
            throw new IllegalArgumentException("a wagon number has 12 digits: '" + digits + "'");
        }
        int expected = checkDigit(digits.substring(0, 11));
        if (digits.charAt(11) - '0' != expected) {
            throw new IllegalArgumentException("check digit of '" + digits + "' is wrong, expected " + expected);
        }
    }

    /** Parses a number as people and partners write it, with spaces and dashes. */
    public static WagonNumber parse(String text) {
        return new WagonNumber(SEPARATORS.matcher(text).replaceAll(""));
    }

    /** The same for data from outside, where a mistake is a value and not an exception. */
    public static Validation<DataError, WagonNumber> validate(String text) {
        return DataError.check(DataError.Reason.INVALID_WAGON_NUMBER, () -> parse(text));
    }

    /** Luhn: weights 2,1,2,1... from the left, then add the digits of the products. */
    public static int checkDigit(String first11) {
        int sum = 0;
        for (int i = 0; i < first11.length(); i++) {
            int product = (first11.charAt(i) - '0') * (i % 2 == 0 ? 2 : 1);
            sum += product / 10 + product % 10;
        }
        return (10 - sum % 10) % 10;
    }

    /** The conventional spelling: {@code 21 81 2471 217-3}. */
    @Override
    public String toString() {
        return "%s %s %s %s-%s"
                .formatted(
                        digits.substring(0, 2),
                        digits.substring(2, 4),
                        digits.substring(4, 8),
                        digits.substring(8, 11),
                        digits.substring(11));
    }
}
