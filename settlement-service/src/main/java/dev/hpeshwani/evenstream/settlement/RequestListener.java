package dev.hpeshwani.evenstream.settlement;

import dev.hpeshwani.evenstream.common.EventCodec;
import dev.hpeshwani.evenstream.common.InvalidEventException;
import dev.hpeshwani.evenstream.common.PaymentEvent;
import dev.hpeshwani.evenstream.common.Topics;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/** Only stores the work. The bank is called later, so a slow bank never stalls a partition. */
@Component
public class RequestListener {

    private final Settlements settlements;
    private final EventCodec codec;

    public RequestListener(Settlements settlements, EventCodec codec) {
        this.settlements = settlements;
        this.codec = codec;
    }

    @KafkaListener(topics = Topics.REQUESTS)
    public void receive(String payload) {
        PaymentEvent event = codec.read(payload);
        if (event.type() != PaymentEvent.Type.PAYMENT_REQUESTED) {
            throw new InvalidEventException("A result on the requests topic");
        }
        settlements.accept(event);
    }
}
