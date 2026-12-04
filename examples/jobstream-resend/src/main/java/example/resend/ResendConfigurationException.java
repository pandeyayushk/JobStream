package example.resend;

/** Safe configuration failure whose message never contains configured secret values. */
final class ResendConfigurationException extends RuntimeException {
    ResendConfigurationException(String safeMessage) {
        super(safeMessage);
    }
}
