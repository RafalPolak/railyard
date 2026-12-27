package io.railyard.domain;

import java.util.regex.Pattern;

/** A TAF TSI style location: ISO country plus five-digit primary location code, e.g. {@code XA10010}. */
public record LocationCode(String country, String primaryCode) {

    private static final Pattern COUNTRY = Pattern.compile("[A-Z]{2}");
    private static final Pattern PRIMARY_CODE = Pattern.compile("[0-9]{5}");

    public LocationCode {
        if (!COUNTRY.matcher(country).matches()
                || !PRIMARY_CODE.matcher(primaryCode).matches()) {
            throw new IllegalArgumentException(
                    "a location code is 2 letters and 5 digits: '" + country + primaryCode + "'");
        }
    }

    /** Reads the seven characters as partners write them. */
    public static LocationCode parse(String text) {
        int split = Math.min(2, text.length());
        return new LocationCode(text.substring(0, split), text.substring(split));
    }

    /** The same for data from outside, where a mistake is a value and not an exception. */
    public static Validation<DataError, LocationCode> validate(String text) {
        return DataError.check(DataError.Reason.INVALID_LOCATION_CODE, () -> parse(text));
    }

    @Override
    public String toString() {
        return country + primaryCode;
    }
}
