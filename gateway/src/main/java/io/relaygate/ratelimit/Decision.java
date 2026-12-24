package io.relaygate.ratelimit;

/**
 * Result of a rate-limit admission check.
 * <p>
 * For TPM pre-deduction ({@link RateLimiter#acquireTokens}), {@link #status()} distinguishes:
 * <ul>
 *   <li>{@link ReservationStatus#DEDUCTED}: backing store confirmed deduction of {@link #reservedTokens()}.</li>
 *   <li>{@link ReservationStatus#NOT_DEDUCTED}: fail-open admission after a definite pre-execution failure
 *       (nothing was deducted; settlement must never refund).</li>
 *   <li>{@link ReservationStatus#UNKNOWN}: fail-open admission after an ambiguous failure such as timeout or
 *       mid-flight I/O error; settlement reconciles against the per-reservation key in Redis via
 *       {@link #reservationId()}.</li>
 *   <li>{@link ReservationStatus#REJECTED}: request denied (HTTP 429).</li>
 * </ul>
 */
public record Decision(boolean allowed,
                       long retryAfterMillis,
                       ReservationStatus status,
                       long reservedTokens,
                       String reservationId) {

    public enum ReservationStatus {
        DEDUCTED,
        REJECTED,
        NOT_DEDUCTED,
        UNKNOWN
    }

    public static final Decision ALLOWED = new Decision(true, 0, ReservationStatus.DEDUCTED, 0, null);

    public Decision(boolean allowed, long retryAfterMillis) {
        this(allowed, retryAfterMillis, allowed ? ReservationStatus.DEDUCTED : ReservationStatus.REJECTED, 0, null);
    }

    public static Decision deducted(long reservedTokens, String reservationId) {
        return new Decision(true, 0, ReservationStatus.DEDUCTED, Math.max(0, reservedTokens), reservationId);
    }

    public static Decision rejected(long retryAfterMillis) {
        return new Decision(false, Math.max(1, retryAfterMillis), ReservationStatus.REJECTED, 0, null);
    }

    public static Decision failOpenNotDeducted(String reservationId) {
        return new Decision(true, 0, ReservationStatus.NOT_DEDUCTED, 0, reservationId);
    }

    public static Decision failOpenUnknown(long attemptedTokens, String reservationId) {
        return new Decision(true, 0, ReservationStatus.UNKNOWN, Math.max(0, attemptedTokens), reservationId);
    }
}
