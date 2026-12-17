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

    public void setSkierId(String skierId) {
        this.skierId = skierId;
    }

    public SkierNode getNext() {
        return next;
    }

    public void setNext(SkierNode next) {
        this.next = next;
    }

    public SkierNode getPrev() {
        return prev;
    }

    public void setPrev(SkierNode prev) {
        this.prev = prev;
    }

    public String getResortId() {
        return resortId;
    }

    public void setResortId(String resortId) {
        this.resortId = resortId;
    }

    public String getDayId() {
        return dayId;
    }

    public void setDayId(String dayId) {
        this.dayId = dayId;
    }

    public long getTotalVertical() {
        return totalVertical;
    }

    public void setTotalVertical(long totalVertical) {
        this.totalVertical = totalVertical;
    }

    public void addTotalVertical(long vertical){
        this.totalVertical += vertical;
    }
}
