DropSync Protocol v1

1. Overview

DropSync is a resumable file transfer protocol between Windows and Android.

Transport:

- HTTP/1.1
- TCP
- Wi-Fi LAN
- USB through ADB forwarding or reverse

MTP is not used for data transfer.

The protocol must support bidirectional transfers, large files, persistent sessions, and recovery after unexpected disconnections.

2. Constants and Types

Default chunk size: 8 MiB (8,388,608 bytes).

File size: unsigned 64-bit integer.

Chunk index: unsigned 64-bit integer.

File offset: unsigned 64-bit integer.

Hash algorithm: SHA-256.

Encoding: UTF-8.

All HTTP requests and responses use JSON unless the endpoint explicitly specifies a binary body.

3. Endpoints

3.1 Create Transfer

POST /v1/transfers

Request:

{
"relative_path": "Videos/example.mp4",
"size": 21474836480,
"chunk_size": 8388608,
"file_sha256": "64-character-hex-sha256",
"conflict_policy": "fail"
}

Conflict policies:

- fail
- overwrite
- rename
- skip

If `skip` is requested and the destination already exists, the receiver may
respond with `status: "skipped"` and a zero `total_chunks`; the sender must not
upload chunks for that file.

Response:

{
"transfer_id": "unique-transfer-id",
"chunk_size": 8388608,
"total_chunks": 2560,
"status": "active"
}

The receiver must validate the path, available storage, file size, and request parameters.

3.2 Query Transfer State

GET /v1/transfers/{id}

Response:

{
"transfer_id": "unique-transfer-id",
"status": "active",
"size": 20971520,
"chunk_size": 8388608,
"total_chunks": 3,
"committed_chunks": [false, true, false],
"resume_offset": 0
}

`committed_chunks` is a boolean array with one entry per chunk; `true` means
the receiver durably committed that chunk. The bitmap is authoritative.

resume_offset represents the first missing chunk boundary and is only a convenience value.

3.3 Upload Chunk

PUT /v1/transfers/{id}/chunks/{index}

Headers:

X-Chunk-Sha256: SHA256_HEX

X-Chunk-Offset: BYTE_OFFSET

Content-Type: application/octet-stream

Body:

Raw chunk bytes.

Validation:

- Chunk index must be valid.
- Offset must match index multiplied by chunk size.
- Body length must match the expected chunk length.
- SHA-256 must match the body.
- Duplicate chunks with matching hashes must be idempotent.
- Duplicate chunks with different hashes must return 409 Conflict.

A chunk is acknowledged only after its data and committed state meet the configured durability guarantees.

Success:

200 OK

3.4 Finalize Transfer

POST /v1/transfers/{id}/finalize

The receiver must:

1. Confirm every required chunk is committed.
2. Verify the complete file SHA-256.
3. Safely finalize the destination file.
4. Persist the completed state.
5. Return success.

Response:

{
"transfer_id": "unique-transfer-id",
"status": "completed",
"file_sha256": "verified-sha256"
}

Finalization must be idempotent.

3.5 Abort Transfer

DELETE /v1/transfers/{id}

Abort an active transfer and clean up temporary data according to the documented retention policy.

4. Storage Layout

Staging:

<staging_dir>/<transfer_id>.part

State:

<state_dir>/<transfer_id>.state.json

State updates must use atomic replacement where supported:

1. Write temporary state.
2. Flush.
3. Synchronize according to backend durability guarantees.
4. Rename into place.

The receiver must reconcile file contents and state after unexpected termination.

5. Chunk Commit Rules

The receiver must:

1. Validate request metadata.
2. Validate chunk boundaries.
3. Verify SHA-256.
4. Write the chunk to the correct offset.
5. Synchronize file data according to fsync_mode.
6. Persist committed chunk state.
7. Acknowledge success.

Default:

fsync_mode = per_chunk

Optional:

fsync_mode = on_finalize

The optional mode provides weaker crash durability and must be explicitly documented.

6. Resume and Recovery

The receiver's committed bitmap is the authoritative transfer state.

On reconnect:

1. Query transfer state.
2. Obtain committed chunks.
3. Identify missing chunks.
4. Upload only missing chunks.
5. Finalize when complete.

Never assume that a chunk was committed merely because the sender transmitted it.

After a crash, verify that committed state matches recoverable file data.

7. HTTP Error Codes

400 Bad Request:
Invalid parameters or malformed request.

401 Unauthorized:
Missing or invalid authentication.

403 Forbidden:
Operation not permitted.

404 Not Found:
Unknown transfer ID.

409 Conflict:
Chunk hash mismatch, invalid duplicate, or destination conflict.

413 Content Too Large:
Chunk exceeds configured limit.

422 Unprocessable Entity:
Invalid transfer state or invalid file metadata.

507 Insufficient Storage:
Not enough available storage.

500 Internal Server Error:
Unexpected server failure.

8. Security

- Reject path traversal.
- Reject absolute paths.
- Reject drive-letter and UNC path escapes.
- Canonicalize and validate destination paths.
- Authenticate LAN connections using a pairing secret or bearer token.
- Never expose authentication secrets in logs.
- Restrict transfer IDs to valid identifiers.
- Validate all request sizes before allocation.
- Apply configurable limits to concurrent transfers and chunk sizes.

9. Android Storage Compatibility

Android uses Storage Access Framework (SAF).

Do not assume every SAF provider supports:

- Random-access writes.
- Atomic rename.
- POSIX fsync.
- Identical file persistence guarantees.

Use a separate Android storage backend.

Document provider-specific limitations.

10. Performance

- Stream data using bounded buffers.
- Never load an entire file into RAM.
- Default chunk size: 8 MiB.
- Default concurrent chunk uploads: 1.
- Support configurable chunk size and concurrency.
- Track committed bytes, transfer speed, ETA, and retry count.

11. Compatibility

Protocol version: v1

All implementations must follow this specification.

Implementations must not silently change endpoint semantics, chunk indexing, hash algorithms, or persistence guarantees.

12. Acceptance Tests

- Transfer a 4 GB file.
- Transfer a 20 GB file.
- Interrupt transfer at 33%, 66%, and 99%.
- Restart the receiver.
- Resume without retransmitting committed chunks.
- Verify final SHA-256.
- Test duplicate chunk uploads.
- Test invalid offsets.
- Test conflicting chunk hashes.
- Test insufficient storage.
- Test path traversal rejection.
- Test crashes during chunk commit and finalization.
