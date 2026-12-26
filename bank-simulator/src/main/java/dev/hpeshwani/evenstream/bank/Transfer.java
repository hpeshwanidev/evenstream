package dev.hpeshwani.evenstream.bank;

public record Transfer(String reference, long amountCents, String currency, Status status, String reason) {

    public enum Status {
        ACCEPTED,
        REJECTED
    }
}
