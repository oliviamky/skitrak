
import model.SkierNode;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

public class TopN {

    private static final int CAPACITY = 100;
    private final Map<String, SkierNode> skierToNode = new HashMap<>();
    private final SkierNode head = new SkierNode(null, null, null, 0);
    private final SkierNode tail = new SkierNode(null, null, null, 0);
    private final String resortId;
    private final String dayId;
    private int size = 0;

    public TopN(String resortId, String dayId){
        if (resortId == null || dayId == null) {
            throw new IllegalArgumentException("IDs cannot be null");
        }

        this.resortId = resortId;
        this.dayId = dayId;

        head.next = tail;
        tail.prev = head;
    }

    public synchronized boolean update(String resortId, String dayId, String skierId, long totalVertical) {
        if(totalVertical < 0){
            throw new IllegalArgumentException("invalid total Vertical");
        }
        if (!this.resortId.equals(resortId) || !this.dayId.equals(dayId)) {
            throw new IllegalArgumentException("TopN contains a different resort/day");
        }
        if ( skierId == null) {
            throw new IllegalArgumentException("skier ID cannot be null");
        }
        SkierNode existing = skierToNode.get(skierId);
        if (existing != null) {
            if (!resortId.equals(existing.getResortId()) || !dayId.equals(existing.getDayId())) {
                throw new IllegalArgumentException("TopN contains a different resort/day");
            }
            if (existing.getTotalVertical() == totalVertical) {
                return false;
            }
            if (totalVertical < existing.getTotalVertical()) {
                throw new IllegalArgumentException("Total vertical cannot decrease");
            }
            removeNode(existing);
            existing.setTotalVertical(totalVertical);
            insertSorted(existing);
            return true;
        }
        SkierNode newNode = new SkierNode(resortId, skierId, dayId, totalVertical);
        if (size == CAPACITY) {
            SkierNode lowest = tail.prev;
            if (!comesBefore(newNode, lowest)) return false;
        }
        insertSorted(newNode);
        skierToNode.put(skierId, newNode);
        if (size > CAPACITY) {
            SkierNode lowest = tail.prev;
            removeNode(lowest);
            skierToNode.remove(lowest.getSkierId());
        }
        return true;
    }

    private boolean comesBefore(SkierNode a, SkierNode b) {
        if (a.getTotalVertical() != b.getTotalVertical()) {
            return a.getTotalVertical() > b.getTotalVertical();
        }
        return a.getSkierId().compareTo(b.getSkierId()) < 0;
    }

    private void insertSorted(SkierNode node) {
        SkierNode current = head.next;
        while (current != tail && comesBefore(current, node)) {
            current = current.next;
        }
        insertBefore(current, node);
    }

    private void insertBefore(SkierNode target, SkierNode node) {
        SkierNode previous = target.prev;
        previous.next = node;
        node.prev = previous;
        node.next = target;
        target.prev = node;
        size++;
    }

    private void removeNode(SkierNode node) {
        node.prev.next = node.next;
        node.next.prev = node.prev;
        node.prev = null;
        node.next = null;
        size--;
    }

    public synchronized List<SkierNode> getRankings() {
        List<SkierNode> result = new ArrayList<>();
        SkierNode current = head.next;
        while (current != tail) {
            result.add(new SkierNode(current.getResortId(), current.getSkierId(), current.getDayId(),
                    current.getTotalVertical()));
            current = current.next;
        }
        return result;
    }

    public synchronized int size() {
        return size;
    }
}

