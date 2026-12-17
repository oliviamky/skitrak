package model;

public class QueueMessage {
    private String eventId;
    private String resortID;
    private String dayID;
    private String liftID;
    private int vertical;
    private int time;
    private String timestamp;
    private String skierID;
    private String serverId;

    public QueueMessage(String eventId, String resortId, String dayID, String skierId, String liftId, int vertical, int time,
                        String timestamp, String serverId) {
        this.eventId = eventId;
        this.resortID = resortId;
        this.dayID = dayID;
        this.skierID = skierId;
        this.liftID = liftId;
        this.vertical = vertical;
        this.time = time;
        this.timestamp = timestamp;
        this.serverId = serverId;
    }

    public String getEventID() {
        return eventId;
    }

    public void setEventID(String eventID) {
        this.eventId = eventID;
    }

    public String getResortID() {
        return resortID;
    }

    public void setResortID(String resortID) {
        this.resortID = resortID;
    }

    public String getDayID() {
        return dayID;
    }

    public void setDayID(String dayID) {
        this.dayID = dayID;
    }

    public String getLiftID() {
        return liftID;
    }

    public void setLiftID(String liftID) {
        this.liftID = liftID;
    }

    public int getVertical() {
        return vertical;
    }

    public void setVertical(int vertical) {
        this.vertical = vertical;
    }

    public int getTime() {
        return time;
    }

    public void setTime(int time) {
        this.time = time;
    }

    public String getTimestamp() {
        return timestamp;
    }

    public void setTimestamp(String timestamp) {
        this.timestamp = timestamp;
    }

    public String getSkierID() {
        return skierID;
    }

    public void setSkierID(String skierID) {
        this.skierID = skierID;
    }

    public String getServerID() {
        return serverId;
    }

    public void setServerID(String serverID) {
        this.serverId = serverID;
    }

    //todo: for testing only, will removed or modified
    private int sequenceNumber;
    public int getSequenceNumber() {
        return sequenceNumber;
    }
    public void setSequenceNumber(int sequenceNumber) {
        this.sequenceNumber = sequenceNumber;
    }
}
