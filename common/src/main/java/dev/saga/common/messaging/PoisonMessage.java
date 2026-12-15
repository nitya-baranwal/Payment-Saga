package dev.saga.common.messaging;

/** A message that can never be processed (bad JSON, unknown type). Goes straight to the dead-letter topic. */
public class PoisonMessage extends RuntimeException {
    public PoisonMessage(String message) {
        super(message);
    }
}
