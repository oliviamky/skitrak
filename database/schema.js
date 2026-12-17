// Canonical raw swipe schema shared by manual setup and benchmark reset.
// Run only while writers are stopped. No in-place conversion of legacy rows.
const swipeValidator = {$jsonSchema:{bsonType:"object",title:"skitrak-compact-swipe-v1",
    required:["_id","skierID","resortID","dayID","liftID","vertical","time","timestamp"],
    properties:{_id:{bsonType:"binData"},skierID:{bsonType:"int",minimum:1},
        resortID:{bsonType:"int",minimum:1},dayID:{bsonType:"int",minimum:1},
        liftID:{bsonType:"int",minimum:1},vertical:{bsonType:"int"},time:{bsonType:"int"},
        timestamp:{bsonType:"date"}}}};
const swipeIndexes = {_id_:{_id:1},idx_skier:{skierID:1},idx_timestamp_skier:{timestamp:1,skierID:1}};
function hasCompactValidator(target) {
    const info = target.getCollectionInfos({name:"swipes"})[0];
    if (!info) return false;
    const o = info.options || {};
    const v = o.validator && o.validator.$jsonSchema;
    if (!v || v.title !== swipeValidator.$jsonSchema.title ||
        (o.validationLevel || "strict") !== "strict" || (o.validationAction || "error") !== "error") return false;
    return JSON.stringify(v.required) === JSON.stringify(swipeValidator.$jsonSchema.required) &&
        Object.entries(swipeValidator.$jsonSchema.properties).every(([k,p]) => v.properties && v.properties[k] &&
            v.properties[k].bsonType === p.bsonType &&
            (p.minimum === undefined ? v.properties[k].minimum === undefined : Number(v.properties[k].minimum) === p.minimum));
}
function verifyCompactSwipeSchema(target) {
    if (!hasCompactValidator(target)) throw new Error("Compact swipe validator missing; migrate while writers are stopped");
    const indexes = target.swipes.getIndexes();
    if (indexes.length !== Object.keys(swipeIndexes).length) throw new Error("Unexpected swipe index count");
    for (const [name,key] of Object.entries(swipeIndexes)) {
        if (!indexes.some(i => i.name === name && JSON.stringify(i.key) === JSON.stringify(key) &&
            !i.hidden && !i.sparse && !i.partialFilterExpression && (name === "_id_" || !i.unique)))
            throw new Error("Missing or incorrect index: " + name);
    }
}
function ensureCompactSwipeSchema(target) {
    if (!target.getCollectionInfos({name:"swipes"}).length) {
        target.createCollection("swipes",{validator:swipeValidator,validationLevel:"strict",validationAction:"error"});
    } else if (!hasCompactValidator(target)) {
        if (target.swipes.findOne({}, {_id:1})) throw new Error("Legacy data exists; back up and explicitly migrate or reset benchmark-only data");
        if (!target.swipes.drop()) throw new Error("Could not recreate empty legacy collection");
        target.createCollection("swipes",{validator:swipeValidator,validationLevel:"strict",validationAction:"error"});
    }
    target.swipes.createIndex(swipeIndexes.idx_skier,{name:"idx_skier"});
    target.swipes.createIndex(swipeIndexes.idx_timestamp_skier,{name:"idx_timestamp_skier"});
    for (const i of target.swipes.getIndexes()) {
        if (["idx_skier_resort_day_time","idx_resort_day_skier","idx_resort_day_skier_vertical"].includes(i.name))
            target.swipes.dropIndex(i.name);
    }
    verifyCompactSwipeSchema(target);
    for (const name of ["resort_leaderboards","analytics_windows","projection_state"]) {
        if (!target.getCollectionNames().includes(name)) target.createCollection(name);
    }
    target.analytics_windows.createIndex({expiresAt:1},{name:"idx_analytics_expiry",expireAfterSeconds:0});
}
// deploy-mongodb.sh injects these same definitions, avoiding duplicate index definitions.
if (typeof benchDb === "undefined") {
    const target = db.getSiblingDB("skitrak");
    ensureCompactSwipeSchema(target);
    printjson(target.swipes.getIndexes());
}
