package io.railyard.parsers;

/** The file as a whole breaks its contract. The code becomes the name of its quarantine folder. */
public final class ContractViolation extends RuntimeException {

    private static final long serialVersionUID = 1L;

    /** What is wrong with the file as a whole. */
    public enum Code {
        /** Nothing in it. */
        EMPTY,
        /** None of the formats we know. */
        UNRECOGNISED,
        /** Stops in the middle, for example after an interrupted upload. */
        TRUNCATED,
        /** Letters that do not exist in the agreed encoding. */
        WRONG_ENCODING,
        /** Not the structure that was agreed. */
        MALFORMED
    }

    private final Code code;

    public ContractViolation(Code code, String detail) {
        super(detail);
        this.code = code;
    }

    /** For machines. The message is for people. */
    public Code code() {
        return code;
    }

    @Override
    public String toString() {
        return code + ": " + getMessage();
    }
}
