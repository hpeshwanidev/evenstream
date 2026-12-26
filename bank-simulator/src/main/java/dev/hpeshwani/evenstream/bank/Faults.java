package dev.hpeshwani.evenstream.bank;

import java.util.concurrent.atomic.AtomicReference;
import org.springframework.stereotype.Component;

/** The failures a test or a demo can switch on. */
@Component
public class Faults {

    /**
     * @param down refuse every call without doing anything
     * @param loseResponses share of calls, 0 to 1, that move the money and then answer with an error
     * @param delayMillis how long each call waits before it is handled
     */
    public record Settings(boolean down, double loseResponses, long delayMillis) {

        public static final Settings NONE = new Settings(false, 0, 0);
    }

    private final AtomicReference<Settings> current = new AtomicReference<>(Settings.NONE);

    public Settings get() {
        return current.get();
    }

    public void set(Settings settings) {
        current.set(settings);
    }
}
