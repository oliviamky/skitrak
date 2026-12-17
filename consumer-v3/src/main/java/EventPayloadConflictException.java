public final class EventPayloadConflictException extends RuntimeException {
    private final String eventId;
    private final String field;

    public EventPayloadConflictException(String eventId, String field) {
        super("Conflicting payload for eventId=" + eventId + ", field=" + field);
        this.eventId = eventId;
        this.field = field;
    }

    public String getEventId() { return eventId; }
    public String getField() { return field; }
}
