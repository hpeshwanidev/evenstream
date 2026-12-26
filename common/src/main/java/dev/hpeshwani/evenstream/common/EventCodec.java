package dev.hpeshwani.evenstream.common;

import tools.jackson.core.JacksonException;
import tools.jackson.databind.json.JsonMapper;

public class EventCodec {

    private final JsonMapper json;

    public EventCodec(JsonMapper json) {
        this.json = json;
    }

    public String write(PaymentEvent event) {
        return json.writeValueAsString(event);
    }

    public PaymentEvent read(String payload) {
        PaymentEvent event;
        try {
            event = json.readValue(payload, PaymentEvent.class);
        } catch (JacksonException e) {
            throw new InvalidEventException("Message is not a payment event", e);
        }
        if (event == null || event.version() != PaymentEvent.VERSION) {
            throw new InvalidEventException("Unsupported event version");
        }
        if (event.eventId() == null || event.type() == null || event.paymentId() == null
                || event.clientId() == null || event.currency() == null || event.amountCents() <= 0) {
            throw new InvalidEventException("Event is missing required fields");
        }
        return event;
    }
}
