/**
 * Readers for the partner formats. They check form, not meaning: whether a wagon number has a valid check digit or a
 * location exists is decided later, once, for all partners.
 *
 * <p>Two kinds of trouble are kept apart. A bad record is a {@link io.railyard.parsers.ParseResult.Rejected} value and
 * its neighbours are fine. A broken file is a {@link io.railyard.parsers.ContractViolation} and nothing in it counts.
 */
package io.railyard.parsers;
