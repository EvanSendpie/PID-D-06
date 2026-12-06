// ==============================================================================
// PID-D-1B: Hospital Energy & Cold-Chain Monitoring
// Idempotent MongoDB Initialization Script
//
// Executed automatically on first container startup via /docker-entrypoint-initdb.d/
// and safe to re-run manually against an existing database via mongosh.
//
// Contracts for downstream writers (mongo-sink, simulator, init-backfill):
//   - Raw TelemetryReading documents MUST set `ingested_at` as a BSON UTC Date
//     so the 14-day TTL index expires aged documents automatically.
//   - Manifest collection stores ground-truth DQ injection summaries separately
//     from raw payloads (see ADR-0005).
// ==============================================================================

function parseRetentionDays(rawValue) {
    const normalized = rawValue === undefined || rawValue === null ? '14' : String(rawValue).trim();
    if (!/^\d+$/.test(normalized)) {
        throw new Error(`MONGO_RAW_RETENTION_DAYS must be a positive integer, got: ${rawValue}`);
    }
    const days = Number(normalized);
    if (days <= 0) {
        throw new Error(`MONGO_RAW_RETENTION_DAYS must be > 0, got: ${rawValue}`);
    }
    return days;
}

function ensureCollection(targetDb, collectionName) {
    if (!targetDb.getCollectionNames().includes(collectionName)) {
        targetDb.createCollection(collectionName);
    }
    return targetDb.getCollection(collectionName);
}

function keysEqual(a, b) {
    return JSON.stringify(a) === JSON.stringify(b);
}

function ensureIndex(collection, keys, options) {
    const existing = collection.getIndexes().find((idx) => idx.name === options.name);
    if (!existing) {
        collection.createIndex(keys, options);
        return;
    }

    if (!keysEqual(existing.key, keys)) {
        collection.dropIndex(options.name);
        collection.createIndex(keys, options);
        return;
    }

    if (
        options.expireAfterSeconds !== undefined &&
        existing.expireAfterSeconds !== options.expireAfterSeconds
    ) {
        const res = collection.getDB().runCommand({
            collMod: collection.getName(),
            index: {
                name: options.name,
                expireAfterSeconds: options.expireAfterSeconds,
            },
        });
        if (!res.ok) {
            throw new Error(`Failed to update TTL on ${options.name}: ${JSON.stringify(res)}`);
        }
    }
}

function main() {
    const env = typeof process !== 'undefined' && process.env ? process.env : {};
    const dbName = env.MONGO_DATABASE || env.MONGO_INITDB_DATABASE || 'hospital_raw';
    const rawCollectionName = env.MONGO_RAW_COLLECTION || 'telemetry_raw';
    const manifestCollectionName = env.MONGO_MANIFEST_COLLECTION || 'dq_injection_manifest';
    const retentionDays = parseRetentionDays(env.MONGO_RAW_RETENTION_DAYS);
    const retentionSeconds = retentionDays * 86400;

    const targetDb = db.getSiblingDB(dbName);
    const rawCollection = ensureCollection(targetDb, rawCollectionName);
    ensureCollection(targetDb, manifestCollectionName);

    // 1. Ingestion timestamp index + automatic 14-day TTL retention
    ensureIndex(
        rawCollection,
        { ingested_at: 1 },
        { name: 'idx_telemetry_raw_ingested_at_ttl', expireAfterSeconds: retentionSeconds }
    );

    // 2. Device + event-time index for deduplication and device timeline lookups
    ensureIndex(
        rawCollection,
        { device_id: 1, timestamp: 1 },
        { name: 'idx_telemetry_raw_device_timestamp' }
    );

    print(
        `[mongo-init] Initialized db='${dbName}', raw='${rawCollectionName}' (TTL=${retentionDays}d/${retentionSeconds}s), manifest='${manifestCollectionName}'`
    );
}

main();
