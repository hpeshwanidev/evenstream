package dev.hpeshwani.evenstream.bank;

public class ReferenceReusedException extends RuntimeException {

    private static final long serialVersionUID = 1L;

    public ReferenceReusedException() {
        super("This reference was used for a different transfer");
    }
}
