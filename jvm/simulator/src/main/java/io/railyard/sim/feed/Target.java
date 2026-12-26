package io.railyard.sim.feed;

import java.util.Locale;

/** A remote system that receives feeds. */
public enum Target {
    /** Reference data on the registry's FTP account. */
    REGISTRY,
    /** Partner A's wagon movements, FTP. */
    FTP_A,
    /** Partner B's wagon movements, FTP. */
    FTP_B,
    /** The infrastructure manager's timetables and delay reports, SFTP. */
    SFTP,
    /** Train running messages. */
    KAFKA,
    /** The operator's legacy fleet database. */
    TMS,
    /** The weather service, a mock that has to be told about bad weather. */
    WEATHER;

    @Override
    public String toString() {
        return name().toLowerCase(Locale.ROOT);
    }
}
