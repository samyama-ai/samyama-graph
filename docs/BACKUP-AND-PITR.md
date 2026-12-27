# Backup, Incremental Snapshots & Point-in-Time Restore (`REL-05`)

Samyama supports full portable `.sgsnap` backups, incremental delta `.sgsnap` backups, non-destructive historical time-travel exports/queries, and in-place Point-in-Time Restore (`PITR`) to any second within the configured retention window (`SAMYAMA_PITR_RETENTION_SECS`, default `604800` / 7 days).

---

## 1. Full & Incremental Backups

### HTTP REST API
- **Full backup:**
  ```bash
  curl -X POST http://127.0.0.1:8080/api/snapshot/export -o full.sgsnap
  ```
  Taking a full backup automatically records a backup watermark on the server timeline so subsequent incremental backups export only changes committed after that full backup.
- **Incremental delta backup (changes since the last backup, or since an explicit RFC 3339 timestamp):**
  ```bash
  curl -X POST "http://127.0.0.1:8080/api/snapshot/export?incremental=true" -o inc1.sgsnap
  curl -X POST "http://127.0.0.1:8080/api/snapshot/incremental?since=2026-01-02T15:04:05Z" -o inc2.sgsnap
  ```
  Incremental `.sgsnap` archives carry `"incremental": true` and `"since"` in line 0 (`SnapshotHeader`), followed by upserted nodes (`"t":"n"`), upserted edges (`"t":"e"`), and deletion tombstones (`"t":"dn"`, `"t":"de"`).
- **Restoring a full + incremental chain:**
  Import `full.sgsnap` first, then each incremental `.sgsnap` in chronological order:
  ```bash
  curl -X POST http://127.0.0.1:8080/api/snapshot/import -F file=@full.sgsnap
  curl -X POST http://127.0.0.1:8080/api/snapshot/import -F file=@inc1.sgsnap
  ```

### Cypher Procedures
- `CALL snapshot.incremental()` / `CALL snapshot.incremental('2026-01-02T15:04:05Z')`
- `CALL db.backup({incremental: true, path: '/backups/inc1.sgsnap'})`

### Offline CLI
```bash
samyama backup --data-path ./samyama-data --output full.sgsnap
samyama backup --data-path ./samyama-data --incremental --output inc1.sgsnap
samyama restore --data-path ./restored-data --input full.sgsnap --incremental inc1.sgsnap
```

---

## 2. Point-in-Time Restore (PITR) & Time-Travel Reads

### Inspect PITR Window
```bash
curl http://127.0.0.1:8080/api/pitr
```

### Non-Destructive Historical Export & Time-Travel Queries
- Export a `.sgsnap` of the graph as it existed at a past timestamp without modifying the live graph:
  ```bash
  curl -X POST "http://127.0.0.1:8080/api/snapshot/export?at=2026-01-02T15:04:05Z" -o historical.sgsnap
  ```
- Query the graph as of a past timestamp directly in Cypher:
  ```cypher
  MATCH (n:Person) AS OF SYSTEM TIME '2026-01-02T15:04:05Z' RETURN count(n)
  ```

### In-Place Point-in-Time Restore
- **HTTP:**
  ```bash
  curl -X POST "http://127.0.0.1:8080/api/pitr?to=2026-01-02T15:04:05Z"
  curl -X POST "http://127.0.0.1:8080/api/snapshot/restore?to=2026-01-02T15:04:05Z"
  ```
- **Cypher:**
  ```cypher
  CALL db.restoreToPointInTime('2026-01-02T15:04:05Z')
  ```
  ```cypher
  RESTORE DATABASE TO TIMESTAMP '2026-01-02T15:04:05Z'
  ```
- **Offline CLI:**
  ```bash
  samyama pitr --data-path ./samyama-data --to 2026-01-02T15:04:05Z
  ```
