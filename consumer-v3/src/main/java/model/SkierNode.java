package model;

public class SkierNode {
    public SkierNode next;
    public SkierNode prev;
    private String resortId;
    private String skierId;
    private String dayId;
    private long totalVertical;

    public SkierNode(String resortId, String skierId, String dayId, long totalVertical) {
        this.resortId = resortId;
        this.skierId = skierId;
        this.dayId = dayId;
        this.totalVertical = totalVertical;
    }

    public String getSkierId() {
        return skierId;
    }

    public String getResortId() {
        return resortId;
    }

    public String getDayId() {
        return dayId;
    }

    public long getTotalVertical() {
        return totalVertical;
    }

    public void setTotalVertical(long totalVertical) {
        this.totalVertical = totalVertical;
    }

}
