package util;

import java.nio.ByteBuffer;
import com.mongodb.client.MongoDatabase;
import java.util.UUID;
import org.bson.BsonBinarySubType;
import org.bson.Document;
import org.bson.types.Binary;

/** Compact raw swipe BSON; the HTTP, RabbitMQ and Redis IDs remain strings. */
public final class SwipeBson {
    private SwipeBson() {}

    public static void requireCompactSchema(MongoDatabase db) {
        Document info = db.listCollections().filter(new Document("name", "swipes")).first();
        Document options = info == null ? null : info.get("options", Document.class);
        Document validator = options == null ? null : options.get("validator", Document.class);
        Document schema = validator == null ? null : validator.get("$jsonSchema", Document.class);
        if (schema == null || !"skitrak-compact-swipe-v1".equals(schema.getString("title")))
            throw new IllegalStateException("Compact swipe schema required; run database setup with writers stopped");
    }

    public static Binary eventId(String value) {
        UUID id = UUID.fromString(value);
        if (!id.toString().equalsIgnoreCase(value)) throw new IllegalArgumentException("Invalid event UUID");
        return new Binary(BsonBinarySubType.UUID_STANDARD, ByteBuffer.allocate(16)
                .putLong(id.getMostSignificantBits()).putLong(id.getLeastSignificantBits()).array());
    }

    public static UUID uuid(Document d) {
        Object value = d.get("_id");
        if (!(value instanceof Binary)) throw new IllegalStateException("Legacy or invalid swipe _id; compact schema required");
        Binary b = (Binary) value;
        if (b.getType() != BsonBinarySubType.UUID_STANDARD.getValue() || b.length() != 16)
            throw new IllegalStateException("Invalid persisted event UUID");
        ByteBuffer bytes = ByteBuffer.wrap(b.getData());
        return new UUID(bytes.getLong(), bytes.getLong());
    }

    public static int numericId(String value) {
        int id = Integer.parseInt(value);
        if (id <= 0 || !Integer.toString(id).equals(value)) throw new IllegalArgumentException("Invalid numeric ID: " + value);
        return id;
    }

    public static String stringId(Document d, String field) {
        Integer id = d.getInteger(field);
        if (id == null || id <= 0) throw new IllegalStateException("Invalid persisted ID: " + field);
        return id.toString();
    }
}
