package dev.hpeshwani.evenstream.bank;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import org.junit.jupiter.api.Test;

class BankTest {

    private final Bank bank = new Bank();

    @Test
    void theSameReferenceMovesMoneyOnce() {
        Transfer first = bank.transfer("a", 500, "CAD");
        assertThat(bank.transfer("a", 500, "CAD")).isEqualTo(first);
        assertThat(bank.stats()).isEqualTo(new Bank.Stats(2, 1));
    }

    @Test
    void aReferenceCannotBeReusedForAnotherAmount() {
        bank.transfer("a", 500, "CAD");
        assertThatThrownBy(() -> bank.transfer("a", 600, "CAD")).isInstanceOf(ReferenceReusedException.class);
    }

    @Test
    void amountsEndingInThirteenCentsAreDeclined() {
        assertThat(bank.transfer("a", 1013, "CAD").status()).isEqualTo(Transfer.Status.REJECTED);
    }
}
