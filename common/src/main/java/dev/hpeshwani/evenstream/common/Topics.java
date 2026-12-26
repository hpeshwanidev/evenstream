package dev.hpeshwani.evenstream.common;

public final class Topics {

    public static final String REQUESTS = "payment-requests";
    public static final String RESULTS = "payment-results";
    public static final String DEAD_LETTER_SUFFIX = ".dlt";
    public static final int PARTITIONS = 6;

    private Topics() {}
}
