package io.railyard.sim.feed;

/** Everything the simulator can get wrong on purpose. Rates are in {@code sim/faults.yaml}. */
public enum Fault {
    /** Records */
    INVALID_CHECK_DIGIT,
    UNKNOWN_LOCATION,
    DUPLICATE,
    LATE,
    OUT_OF_ORDER,
    /** The first delay report names the wrong cause and is corrected days later. */
    RESTATEMENT,
    /** A message that is not JSON. */
    POISON_MESSAGE,

    /** Files. After a broken file the partner sends a corrected one. */
    TRUNCATED_FILE,
    WRONG_ENCODING,
    EMPTY_FILE,
    /** A {@code .done} marker without its file. */
    ORPHAN_MARKER,
    /** The same bytes again under another name. */
    RESENT_FILE
}
