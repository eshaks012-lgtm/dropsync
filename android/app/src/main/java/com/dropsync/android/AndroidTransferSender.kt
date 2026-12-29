package com.dropsync.android

import android.content.ContentResolver
import android.content.Context
import android.net.Uri
import org.json.JSONArray
import org.json.JSONObject
import java.io.ByteArrayInputStream
import java.io.ByteArrayOutputStream
import java.io.IOException
import java.io.InputStream
import java.net.HttpURLConnection
import java.net.URL
import java.security.MessageDigest

internal class AndroidTransferSender(
    private val context: Context,
    private val database: TransferDatabase,
    private val progress: (String, Long, Long) -> Unit,
) {
    private data class RemoteState(
        val transferId: String,
        val status: String,
        val size: Long,
        val chunkSize: Int,
        val totalChunks: Long,
        val committed: BooleanArray,
        val resumeOffset: Long,
    )

    private class RemoteFailure(val status: Int, message: String) : IOException(message)

    fun send(
        sourceUri: Uri,
        isTree: Boolean,
        remote: String,
        token: String,
        conflictPolicy: String,
    ) {
        require(token.isNotBlank()) { "Bearer token is required" }
        require(conflictPolicy in POLICIES) { "Invalid conflict policy" }
        val baseUrl = validateBaseUrl(remote)
        val sources = if (isTree) {
            SafDocuments.scanTree(context.contentResolver, sourceUri)
        } else {
            listOf(SafDocuments.singleFile(context.contentResolver, sourceUri))
        }
        if (sources.isEmpty()) throw IOException("The selected folder contains no files")

        sources.forEachIndexed { index, file ->
            TransferProtocol.validateRelativePath(file.relativePath)
            progress("Checking ${file.relativePath} (${index + 1}/${sources.size})", 0, 0)
            sendFile(baseUrl, token, conflictPolicy, file)
        }
    }

    private fun sendFile(
        baseUrl: String,
        token: String,
        policy: String,
        file: SafDocuments.SourceFile,
    ) {
        val digestAndSize = openSource(file.uri).use { TransferProtocol.sha256(it) }
        val fileHash = digestAndSize.first
        val size = digestAndSize.second
        if (file.declaredSize >= 0 && file.declaredSize != size) {
            throw IOException("The SAF provider reported a stale size for ${file.relativePath}")
        }
        val totalChunks = TransferProtocol.chunkCount(size)
        val fingerprint = TransferProtocol.sha256(
            ByteArrayInputStream("$baseUrl\u0000${file.relativePath}\u0000$size\u0000$fileHash\u0000${TransferProtocol.DEFAULT_CHUNK_SIZE}\u0000$policy".toByteArray()),
        ).first
        val dao = database.transfers()

        var state = dao.transferForSession(fingerprint)?.let { local ->
            if (local.direction != "outgoing" || local.remoteUrl != baseUrl) {
                throw IOException("Stored resume session does not match the selected server")
            }
            try {
                queryState(baseUrl, token, local.id).also { remoteState ->
                    if (remoteState.transferId != local.id) {
                        throw IOException("The server returned a different transfer ID")
                    }
                }
            } catch (failure: RemoteFailure) {
                if (failure.status != 404) throw failure
                null
            }
        }

        if (state == null) {
            val created = createTransfer(baseUrl, token, file.relativePath, size, fileHash, policy)
            if (created.optString("status") == "skipped") {
                progress("Skipped ${file.relativePath}", size, size)
                return
            }
            val id = created.getString("transfer_id")
            dao.putTransfer(
                TransferRecord(
                    id = id,
                    direction = "outgoing",
                    relativePath = file.relativePath,
                    sizeBytes = size,
                    chunkSize = TransferProtocol.DEFAULT_CHUNK_SIZE,
                    totalChunks = totalChunks,
                    fileSha256 = fileHash,
                    conflictPolicy = policy,
                    status = "active",
                    sessionKey = fingerprint,
                    remoteUrl = baseUrl,
                ),
            )
            state = queryState(baseUrl, token, id)
            if (state.transferId != id) throw IOException("The server returned a different transfer ID")
        }

        var remoteState = state ?: throw IOException("The receiver did not create a transfer")
        if (remoteState.size != size || remoteState.totalChunks != totalChunks ||
            remoteState.chunkSize != TransferProtocol.DEFAULT_CHUNK_SIZE ||
            remoteState.committed.size.toLong() != remoteState.totalChunks
        ) {
            throw IOException("The server returned incompatible transfer metadata")
        }
        validateResumeOffset(remoteState)
        var committedBytes = committedBytes(remoteState)
        progress(file.relativePath, committedBytes, size)

        var chunkIndex = 0L
        while (chunkIndex < remoteState.totalChunks) {
            if (remoteState.committed[chunkIndex.toInt()]) {
                chunkIndex++
                continue
            }
            val offset = Math.multiplyExact(chunkIndex, remoteState.chunkSize.toLong())
            val length = TransferProtocol.expectedChunkLength(size, remoteState.chunkSize, chunkIndex)
            val chunkHash = hashRange(file.uri, offset, length)
            var sent = false
            var lastFailure: IOException? = null

            for (attempt in 1..MAX_RETRIES) {
                try {
                    uploadChunk(baseUrl, token, remoteState.transferId, chunkIndex, offset, length, chunkHash, file.uri)
                    sent = true
                    break
                } catch (failure: IOException) {
                    lastFailure = failure
                    try {
                        val updated = queryState(baseUrl, token, remoteState.transferId)
                        if (chunkIndex < updated.committed.size && updated.committed[chunkIndex.toInt()]) {
                            remoteState = updated
                            sent = true
                            break
                        }
                    } catch (stateFailure: IOException) {
                        failure.addSuppressed(stateFailure)
                    }
                    if (failure is RemoteFailure && failure.status in 400..499) throw failure
                    if (attempt < MAX_RETRIES) Thread.sleep(250L * attempt)
                }
            }
            if (!sent) throw lastFailure ?: IOException("Chunk $chunkIndex could not be uploaded")

            if (!remoteState.committed[chunkIndex.toInt()]) {
                remoteState.committed[chunkIndex.toInt()] = true
                committedBytes += length
            } else {
                committedBytes = committedBytes(remoteState)
            }
            progress(file.relativePath, committedBytes.coerceAtMost(size), size)
            chunkIndex++
        }

        if (remoteState.status != "completed") {
            val finalized = jsonRequest(baseUrl, token, "POST", "/v1/transfers/${remoteState.transferId}/finalize")
            if (finalized.optString("status") != "completed" ||
                finalized.optString("transfer_id") != remoteState.transferId ||
                !finalized.optString("file_sha256").equals(fileHash, ignoreCase = true)
            ) {
                throw IOException("The receiver did not verify the completed file")
            }
        }
        dao.putTransfer(
            TransferRecord(
                id = remoteState.transferId,
                direction = "outgoing",
                relativePath = file.relativePath,
                sizeBytes = size,
                chunkSize = remoteState.chunkSize,
                totalChunks = remoteState.totalChunks,
                fileSha256 = fileHash,
                conflictPolicy = policy,
                status = "completed",
                sessionKey = fingerprint,
                remoteUrl = baseUrl,
            ),
        )
        progress("Completed ${file.relativePath}", size, size)
    }

    private fun createTransfer(
        baseUrl: String,
        token: String,
        relativePath: String,
        size: Long,
        fileHash: String,
        policy: String,
    ): JSONObject {
        val request = JSONObject()
            .put("relative_path", relativePath)
            .put("size", size)
            .put("chunk_size", TransferProtocol.DEFAULT_CHUNK_SIZE)
            .put("file_sha256", fileHash)
            .put("conflict_policy", policy)
        return jsonRequest(baseUrl, token, "POST", "/v1/transfers", request)
    }

    private fun queryState(baseUrl: String, token: String, id: String): RemoteState {
        val json = jsonRequest(baseUrl, token, "GET", "/v1/transfers/$id")
        val totalChunks = json.getLong("total_chunks")
        val chunkSize = json.getLong("chunk_size")
        if (totalChunks !in 0..TransferProtocol.MAX_CHUNK_COUNT ||
            chunkSize !in 1..TransferProtocol.MAX_CHUNK_SIZE.toLong()
        ) {
            throw IOException("The server returned invalid chunk limits")
        }
        val bitmapJson = json.getJSONArray("committed_chunks")
        if (bitmapJson.length().toLong() != totalChunks) {
            throw IOException("The server returned an invalid committed-chunk bitmap")
        }
        val bitmap = BooleanArray(bitmapJson.length()) { bitmapJson.getBoolean(it) }
        return RemoteState(
            transferId = json.getString("transfer_id"),
            status = json.getString("status"),
            size = json.getLong("size"),
            chunkSize = chunkSize.toInt(),
            totalChunks = totalChunks,
            committed = bitmap,
            resumeOffset = json.getLong("resume_offset"),
        )
    }

    private fun validateResumeOffset(state: RemoteState) {
        val firstMissing = state.committed.indexOfFirst { !it }
        val expectedOffset = if (firstMissing < 0) {
            state.size
        } else {
            Math.multiplyExact(firstMissing.toLong(), state.chunkSize.toLong())
        }
        if (state.resumeOffset != expectedOffset) {
            throw IOException("The server returned an inconsistent resume offset")
        }
    }

    private fun committedBytes(state: RemoteState): Long {
        var total = 0L
        state.committed.forEachIndexed { index, committed ->
            if (committed) {
                val offset = index.toLong() * state.chunkSize
                total += minOf(state.size - offset, state.chunkSize.toLong())
            }
        }
        return total
    }

    private fun hashRange(uri: Uri, offset: Long, length: Long): String {
        val digest = MessageDigest.getInstance("SHA-256")
        val buffer = ByteArray(TransferProtocol.HASH_BUFFER_SIZE)
        var remaining = length
        openSource(uri).use { input ->
            skipFully(input, offset)
            while (remaining > 0) {
                val read = input.read(buffer, 0, minOf(buffer.size.toLong(), remaining).toInt())
                if (read < 0) throw IOException("The selected document ended before the chunk boundary")
                if (read == 0) continue
                digest.update(buffer, 0, read)
                remaining -= read
            }
        }
        return digest.digest().toHex()
    }

    private fun uploadChunk(
        baseUrl: String,
        token: String,
        transferId: String,
        index: Long,
        offset: Long,
        length: Long,
        hash: String,
        source: Uri,
    ) {
        val connection = openConnection(
            baseUrl,
            "PUT",
            "/v1/transfers/$transferId/chunks/$index",
            token,
        )
        connection.setRequestProperty("Content-Type", "application/octet-stream")
        connection.setRequestProperty("X-Chunk-Sha256", hash)
        connection.setRequestProperty("X-Chunk-Offset", offset.toString())
        connection.setFixedLengthStreamingMode(length)
        connection.doOutput = true
        try {
            connection.outputStream.use { output ->
                openSource(source).use { input ->
                    skipFully(input, offset)
                    copyExactly(input, output, length)
                }
            }
            readJsonResponse(connection)
        } finally {
            connection.disconnect()
        }
    }

    private fun jsonRequest(
        baseUrl: String,
        token: String,
        method: String,
        path: String,
        body: JSONObject? = null,
    ): JSONObject {
        val connection = openConnection(baseUrl, method, path, token)
        try {
            if (body != null) {
                val bytes = body.toString().toByteArray(Charsets.UTF_8)
                connection.setRequestProperty("Content-Type", "application/json")
                connection.setFixedLengthStreamingMode(bytes.size)
                connection.doOutput = true
                connection.outputStream.use { it.write(bytes) }
            }
            return readJsonResponse(connection)
        } finally {
            connection.disconnect()
        }
    }

    private fun readJsonResponse(connection: HttpURLConnection): JSONObject {
        val status = connection.responseCode
        val stream = if (status in 200..299) connection.inputStream else connection.errorStream
        val payload = stream?.use(::readBounded) ?: ByteArray(0)
        val json = try {
            if (payload.isEmpty()) JSONObject() else JSONObject(payload.toString(Charsets.UTF_8))
        } catch (failure: Exception) {
            throw IOException("The receiver returned invalid JSON", failure)
        }
        if (status !in 200..299) {
            throw RemoteFailure(status, json.optString("error", "HTTP $status"))
        }
        return json
    }

    private fun readBounded(input: InputStream): ByteArray {
        val output = ByteArrayOutputStream()
        val buffer = ByteArray(TransferProtocol.HASH_BUFFER_SIZE)
        while (true) {
            val read = input.read(buffer)
            if (read < 0) break
            if (output.size() + read > MAX_RESPONSE_BYTES) {
                throw IOException("The receiver response is too large")
            }
            output.write(buffer, 0, read)
        }
        return output.toByteArray()
    }

    private fun openConnection(
        baseUrl: String,
        method: String,
        path: String,
        token: String,
    ): HttpURLConnection {
        val connection = URL(baseUrl + path).openConnection() as HttpURLConnection
        connection.requestMethod = method
        connection.connectTimeout = CONNECT_TIMEOUT_MS
        connection.readTimeout = READ_TIMEOUT_MS
        connection.instanceFollowRedirects = false
        connection.setRequestProperty("Authorization", "Bearer $token")
        connection.setRequestProperty("Accept", "application/json")
        return connection
    }

    private fun openSource(uri: Uri): InputStream =
        context.contentResolver.openInputStream(uri)
            ?: throw IOException("Unable to open selected SAF document")

    private fun skipFully(input: InputStream, count: Long) {
        var remaining = count
        val buffer = ByteArray(TransferProtocol.HASH_BUFFER_SIZE)
        while (remaining > 0) {
            val skipped = input.skip(remaining)
            if (skipped > 0) {
                remaining -= skipped
            } else {
                val read = input.read(buffer, 0, minOf(buffer.size.toLong(), remaining).toInt())
                if (read < 0) throw IOException("The SAF provider ended before the requested offset")
                if (read == 0) continue
                remaining -= read
            }
        }
    }

    private fun copyExactly(input: InputStream, output: java.io.OutputStream, count: Long) {
        var remaining = count
        val buffer = ByteArray(TransferProtocol.HASH_BUFFER_SIZE)
        while (remaining > 0) {
            val read = input.read(buffer, 0, minOf(buffer.size.toLong(), remaining).toInt())
            if (read < 0) throw IOException("The selected document changed during transfer")
            if (read == 0) continue
            output.write(buffer, 0, read)
            remaining -= read
        }
    }

    private fun validateBaseUrl(value: String): String {
        val base = value.trimEnd('/')
        val url = try {
            URL(base)
        } catch (failure: Exception) {
            throw IllegalArgumentException("Enter a valid receiver URL", failure)
        }
        require(url.protocol == "http" || url.protocol == "https") {
            "Receiver URL must use HTTP or HTTPS"
        }
        require(url.host.isNotBlank() && url.userInfo == null) { "Receiver URL is invalid" }
        return base
    }

    private fun ByteArray.toHex(): String = joinToString("") { "%02x".format(it.toInt() and 0xff) }

    companion object {
        private const val MAX_RETRIES = 5
        private const val MAX_RESPONSE_BYTES = 16 * 1024 * 1024
        private const val CONNECT_TIMEOUT_MS = 15_000
        private const val READ_TIMEOUT_MS = 120_000
        private val POLICIES = setOf("fail", "overwrite", "rename", "skip")
    }
}
