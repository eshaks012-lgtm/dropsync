package com.dropsync.android

import android.content.Context
import android.net.Uri
import android.os.StatFs
import android.util.Log
import org.json.JSONArray
import org.json.JSONObject
import java.io.BufferedInputStream
import java.io.ByteArrayOutputStream
import java.io.Closeable
import java.io.File
import java.io.IOException
import java.net.InetSocketAddress
import java.net.ServerSocket
import java.net.Socket
import java.security.MessageDigest
import java.util.UUID
import java.util.concurrent.ArrayBlockingQueue
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.RejectedExecutionException
import java.util.concurrent.ThreadPoolExecutor
import java.util.concurrent.TimeUnit

internal class AndroidHttpReceiver(
    private val context: Context,
    private val database: TransferDatabase,
    private val authToken: String,
    private val destinationTree: Uri,
    private val port: Int,
) : Closeable {
    private data class Request(
        val method: String,
        val target: String,
        val headers: Map<String, String>,
        val contentLength: Long,
        val body: BufferedInputStream,
    )

    private data class Response(val status: Int, val phrase: String, val body: JSONObject)

    private class HttpFailure(val status: Int, val phrase: String, message: String) :
        IOException(message)

    private val workers = ThreadPoolExecutor(
        4,
        4,
        0L,
        TimeUnit.MILLISECONDS,
        ArrayBlockingQueue(16),
    )
    private val activeSockets = ConcurrentHashMap.newKeySet<Socket>()
    private val transferLock = Any()
    @Volatile private var listener: ServerSocket? = null
    @Volatile private var running = false

    fun serve() {
        val server = ServerSocket().apply {
            reuseAddress = true
            bind(InetSocketAddress("0.0.0.0", port))
        }
        listener = server
        running = true
        while (running) {
            try {
                val socket = server.accept()
                socket.soTimeout = 10 * 60 * 1000
                activeSockets.add(socket)
                try {
                    workers.execute {
                        try {
                            handle(socket)
                        } finally {
                            activeSockets.remove(socket)
                            runCatching { socket.close() }
                        }
                    }
                } catch (_: RejectedExecutionException) {
                    activeSockets.remove(socket)
                    runCatching { writeBusyResponse(socket) }
                    runCatching { socket.close() }
                }
            } catch (error: IOException) {
                if (running) throw error
            }
        }
    }

    override fun close() {
        running = false
        runCatching { listener?.close() }
        activeSockets.forEach { runCatching { it.close() } }
        workers.shutdownNow()
    }

    private fun handle(socket: Socket) {
        val input = BufferedInputStream(socket.getInputStream())
        val output = socket.getOutputStream()
        try {
            val request = readRequest(input) ?: return
            if (!authorized(request.headers["authorization"])) {
                writeResponse(output, error(401, "Unauthorized", "A valid bearer token is required"))
                return
            }
            writeResponse(output, route(request))
        } catch (failure: HttpFailure) {
            writeResponse(output, error(failure.status, failure.phrase, failure.message ?: "Invalid request"))
        } catch (failure: DestinationConflictException) {
            writeResponse(output, error(409, "Conflict", failure.message ?: "Destination conflict"))
        } catch (failure: Exception) {
            Log.e(TAG, "Request failed", failure)
            runCatching {
                writeResponse(output, error(500, "Internal Server Error", "Transfer operation failed"))
            }
        }
    }

    private fun route(request: Request): Response {
        val path = request.target.substringBefore('?')
        if (path == "/v1/transfers" && request.method == "POST") return createTransfer(request)
        val transferPath = Regex("^/v1/transfers/([0-9a-fA-F-]{36})$")
        val chunkPath = Regex("^/v1/transfers/([0-9a-fA-F-]{36})/chunks/(\\d+)$")

        chunkPath.matchEntire(path)?.let { match ->
            val id = parseId(match.groupValues[1])
            val index = match.groupValues[2].toLongOrNull()
                ?: throw HttpFailure(400, "Bad Request", "Invalid chunk index")
            return when (request.method) {
                "PUT" -> putChunk(request, id, index)
                else -> error(405, "Method Not Allowed", "Unsupported method")
            }
        }

        transferPath.matchEntire(path)?.let { match ->
            val id = parseId(match.groupValues[1])
            return when (request.method) {
                "GET" -> transferState(id)
                "DELETE" -> abortTransfer(id)
                else -> error(405, "Method Not Allowed", "Unsupported method")
            }
        }

        val finalizeMatch = Regex("^/v1/transfers/([0-9a-fA-F-]{36})/finalize$")
            .matchEntire(path)
        if (finalizeMatch != null && request.method == "POST") {
            return finalizeTransfer(parseId(finalizeMatch.groupValues[1]))
        }
        return error(404, "Not Found", "Unknown endpoint")
    }

    private fun createTransfer(request: Request): Response {
        val json = request.jsonBody()
        val relativePath = json.getString("relative_path")
        val components = try {
            TransferProtocol.validateRelativePath(relativePath)
        } catch (failure: IllegalArgumentException) {
            throw HttpFailure(400, "Bad Request", failure.message ?: "Invalid path")
        }
        val size = json.getLong("size")
        val chunkSize = json.optLong("chunk_size", TransferProtocol.DEFAULT_CHUNK_SIZE.toLong())
        val fileHash = json.getString("file_sha256").lowercase()
        val policy = json.optString("conflict_policy", "fail").lowercase()
        if (size < 0) throw HttpFailure(400, "Bad Request", "File size must not be negative")
        if (chunkSize !in 1..TransferProtocol.MAX_CHUNK_SIZE.toLong()) {
            throw HttpFailure(400, "Bad Request", "Invalid chunk size")
        }
        if (!SHA256.matches(fileHash)) throw HttpFailure(400, "Bad Request", "Invalid SHA-256 hash")
        if (policy !in CONFLICT_POLICIES) throw HttpFailure(400, "Bad Request", "Invalid conflict policy")
        val count = try {
            TransferProtocol.chunkCount(size, chunkSize.toInt())
        } catch (failure: IllegalArgumentException) {
            throw HttpFailure(413, "Content Too Large", failure.message ?: "Too many chunks")
        }
        if (count > Int.MAX_VALUE) throw HttpFailure(413, "Content Too Large", "Too many chunks")

        val available = StatFs(context.filesDir.absolutePath).availableBytes
        if (available < size) throw HttpFailure(507, "Insufficient Storage", "Not enough staging space")
        val exists = try {
            SafDocuments.destinationExists(context.contentResolver, destinationTree, relativePath)
        } catch (failure: IOException) {
            throw HttpFailure(400, "Bad Request", failure.message ?: "Invalid destination")
        }
        if (policy == "skip" && exists) {
            return Response(
                200,
                "OK",
                JSONObject()
                    .put("transfer_id", NIL_UUID)
                    .put("chunk_size", chunkSize)
                    .put("total_chunks", 0)
                    .put("status", "skipped"),
            )
        }
        if (policy == "fail" && exists) {
            throw HttpFailure(409, "Conflict", "Destination already exists")
        }

        val id = UUID.randomUUID().toString()
        val staging = stagingFile(id)
        staging.parentFile?.mkdirs()
        try {
            java.io.RandomAccessFile(staging, "rw").use { file ->
                file.setLength(size)
                file.fd.sync()
            }
            database.runInTransaction {
                database.transfers().putTransfer(
                    TransferRecord(
                        id = id,
                        direction = "incoming",
                        relativePath = relativePath,
                        sizeBytes = size,
                        chunkSize = chunkSize.toInt(),
                        totalChunks = count,
                        fileSha256 = fileHash,
                        conflictPolicy = policy,
                        status = "active",
                        treeUri = destinationTree.toString(),
                    ),
                )
            }
        } catch (failure: Exception) {
            staging.delete()
            throw failure
        }

        return Response(
            200,
            "OK",
            JSONObject()
                .put("transfer_id", id)
                .put("chunk_size", chunkSize)
                .put("total_chunks", count)
                .put("status", "active"),
        )
    }

    private fun transferState(id: String): Response {
        val transfer = incomingTransfer(id)
        val committed = database.transfers().committedChunkIndexes(id).toHashSet()
        val bitmap = JSONArray()
        var firstMissing = transfer.totalChunks
        var index = 0L
        while (index < transfer.totalChunks) {
            val isCommitted = index in committed
            bitmap.put(isCommitted)
            if (!isCommitted && firstMissing == transfer.totalChunks) firstMissing = index
            index++
        }
        val resumeOffset = if (firstMissing == transfer.totalChunks) {
            transfer.sizeBytes
        } else {
            Math.multiplyExact(firstMissing, transfer.chunkSize.toLong())
        }
        return Response(
            200,
            "OK",
            JSONObject()
                .put("transfer_id", id)
                .put("status", transfer.status)
                .put("size", transfer.sizeBytes)
                .put("chunk_size", transfer.chunkSize)
                .put("total_chunks", transfer.totalChunks)
                .put("committed_chunks", bitmap)
                .put("resume_offset", resumeOffset),
        )
    }

    private fun putChunk(request: Request, id: String, index: Long): Response =
        synchronized(transferLock) {
            val transfer = incomingTransfer(id)
            if (transfer.status != "active") {
                throw HttpFailure(409, "Conflict", "Transfer is not active")
            }
            val expectedLength = try {
                TransferProtocol.expectedChunkLength(transfer.sizeBytes, transfer.chunkSize, index)
            } catch (failure: IllegalArgumentException) {
                throw HttpFailure(400, "Bad Request", "Chunk index is out of range")
            }
            val expectedOffset = Math.multiplyExact(index, transfer.chunkSize.toLong())
            val offset = request.headers["x-chunk-offset"]?.toLongOrNull()
                ?: throw HttpFailure(400, "Bad Request", "X-Chunk-Offset is required")
            val requestedHash = request.headers["x-chunk-sha256"]?.lowercase()
                ?: throw HttpFailure(400, "Bad Request", "X-Chunk-Sha256 is required")
            if (!SHA256.matches(requestedHash)) {
                throw HttpFailure(400, "Bad Request", "Invalid X-Chunk-Sha256")
            }
            if (offset != expectedOffset || request.contentLength != expectedLength) {
                throw HttpFailure(400, "Bad Request", "Chunk offset or length is invalid")
            }
            if (expectedLength > TransferProtocol.MAX_CHUNK_SIZE) {
                throw HttpFailure(413, "Content Too Large", "Chunk exceeds the configured limit")
            }

            val dao = database.transfers()
            val existing = dao.committedChunk(id, index)
            val digest = MessageDigest.getInstance("SHA-256")
            val buffer = ByteArray(TransferProtocol.HASH_BUFFER_SIZE)
            var remaining = expectedLength
            if (existing == null) {
                java.io.RandomAccessFile(stagingFile(id), "rw").use { file ->
                    file.seek(offset)
                    remaining = streamChunk(request.body, expectedLength, buffer) { bytes, length ->
                        digest.update(bytes, 0, length)
                        file.write(bytes, 0, length)
                    }
                    file.fd.sync()
                }
            } else {
                remaining = streamChunk(request.body, expectedLength, buffer) { bytes, length ->
                    digest.update(bytes, 0, length)
                }
            }
            if (remaining != 0L) throw HttpFailure(400, "Bad Request", "Incomplete chunk body")
            val actualHash = digest.digest().toHex()
            if (!actualHash.equals(requestedHash, ignoreCase = true)) {
                throw HttpFailure(409, "Conflict", "Chunk SHA-256 does not match its body")
            }
            if (existing != null) {
                if (existing.length != expectedLength || !existing.sha256.equals(actualHash, true)) {
                    throw HttpFailure(409, "Conflict", "Chunk conflicts with committed data")
                }
                return@synchronized Response(200, "OK", JSONObject().put("committed", true))
            }

            database.runInTransaction {
                dao.putCommittedChunk(
                    CommittedChunkRecord(id, index, expectedLength, actualHash),
                )
            }
            Response(200, "OK", JSONObject().put("committed", true))
        }

    private fun finalizeTransfer(id: String): Response =
        synchronized(transferLock) {
            var transfer = incomingTransfer(id)
            if (transfer.status == "completed") {
                return@synchronized finalizeResponse(id, transfer.fileSha256)
            }
            val committed = database.transfers().committedChunkIndexes(id).size.toLong()
            if (committed != transfer.totalChunks) {
                throw HttpFailure(422, "Unprocessable Entity", "Transfer is incomplete")
            }
            val part = stagingFile(id)
            if (!part.isFile || part.length() != transfer.sizeBytes) {
                throw HttpFailure(422, "Unprocessable Entity", "Staging file size is invalid")
            }
            val (actualHash, actualSize) = part.inputStream().use { TransferProtocol.sha256(it) }
            if (actualSize != transfer.sizeBytes || !actualHash.equals(transfer.fileSha256, true)) {
                throw HttpFailure(422, "Unprocessable Entity", "Whole-file SHA-256 does not match")
            }

            val destination = transfer.finalizedUri?.let(Uri::parse) ?: try {
                val transferTree = transfer.treeUri?.let(Uri::parse) ?: destinationTree
                SafDocuments.prepareDestination(
                    context.contentResolver,
                    transferTree,
                    transfer.relativePath,
                    transfer.conflictPolicy,
                )
            } catch (failure: DestinationConflictException) {
                throw HttpFailure(409, "Conflict", failure.message ?: "Destination conflict")
            } catch (failure: IOException) {
                throw HttpFailure(500, "Internal Server Error", failure.message ?: "SAF destination failed")
            }
            database.transfers().updateFinalization(id, "finalizing", destination.toString())
            transfer = transfer.copy(status = "finalizing", finalizedUri = destination.toString())
            try {
                SafDocuments.copyToDocument(context.contentResolver, part, destination)
            } catch (failure: IOException) {
                throw HttpFailure(500, "Internal Server Error", failure.message ?: "Unable to write destination")
            }
            database.transfers().updateFinalization(id, "completed", destination.toString())
            part.delete()
            finalizeResponse(id, transfer.fileSha256)
        }

    private fun abortTransfer(id: String): Response =
        synchronized(transferLock) {
            incomingTransfer(id)
            stagingFile(id).delete()
            database.transfers().deleteTransfer(id)
            Response(200, "OK", JSONObject().put("status", "aborted"))
        }

    private fun incomingTransfer(id: String): TransferRecord {
        val transfer = database.transfers().transfer(id)
            ?: throw HttpFailure(404, "Not Found", "Unknown transfer ID")
        if (transfer.direction != "incoming") {
            throw HttpFailure(404, "Not Found", "Unknown transfer ID")
        }
        return transfer
    }

    private fun finalizeResponse(id: String, hash: String) = Response(
        200,
        "OK",
        JSONObject()
            .put("transfer_id", id)
            .put("status", "completed")
            .put("file_sha256", hash),
    )

    private fun stagingFile(id: String): File = File(File(context.filesDir, "staging"), "$id.part")

    private fun authorized(header: String?): Boolean {
        if (header == null || !header.startsWith("Bearer ")) return false
        val candidate = header.removePrefix("Bearer ").toByteArray(Charsets.UTF_8)
        return MessageDigest.isEqual(candidate, authToken.toByteArray(Charsets.UTF_8))
    }

    private fun readRequest(input: BufferedInputStream): Request? {
        val requestLine = readLine(input, MAX_LINE_BYTES) ?: return null
        val parts = requestLine.split(' ')
        if (parts.size != 3 || parts[2] != "HTTP/1.1") {
            throw HttpFailure(400, "Bad Request", "Invalid HTTP request line")
        }
        val headers = LinkedHashMap<String, String>()
        var headerBytes = 0
        while (true) {
            val line = readLine(input, MAX_LINE_BYTES)
                ?: throw HttpFailure(400, "Bad Request", "Incomplete HTTP headers")
            headerBytes += line.length
            if (headerBytes > MAX_HEADER_BYTES) {
                throw HttpFailure(413, "Content Too Large", "HTTP headers are too large")
            }
            if (line.isEmpty()) break
            val separator = line.indexOf(':')
            if (separator <= 0) throw HttpFailure(400, "Bad Request", "Malformed HTTP header")
            val name = line.substring(0, separator).trim().lowercase()
            val value = line.substring(separator + 1).trim()
            if (name in headers) throw HttpFailure(400, "Bad Request", "Duplicate HTTP header")
            headers[name] = value
        }
        if (headers.containsKey("transfer-encoding")) {
            throw HttpFailure(400, "Bad Request", "Transfer-Encoding is not supported")
        }
        val contentLength = headers["content-length"]?.toLongOrNull()
            ?: if ("content-length" in headers) {
                throw HttpFailure(400, "Bad Request", "Invalid Content-Length")
            } else {
                0L
            }
        if (contentLength < 0) throw HttpFailure(400, "Bad Request", "Invalid Content-Length")
        val target = parts[1]
        val isChunk = parts[0] == "PUT" && target.contains("/chunks/")
        val maxBody = if (isChunk) TransferProtocol.MAX_CHUNK_SIZE.toLong() else MAX_JSON_BODY_BYTES
        if (contentLength > maxBody) {
            throw HttpFailure(413, "Content Too Large", "Request body exceeds the configured limit")
        }
        return Request(parts[0], target, headers, contentLength, input)
    }

    private fun readLine(input: BufferedInputStream, maxBytes: Int): String? {
        val bytes = ByteArrayOutputStream()
        var sawByte = false
        while (bytes.size() <= maxBytes) {
            val next = input.read()
            if (next < 0) {
                if (!sawByte) return null
                throw HttpFailure(400, "Bad Request", "Incomplete HTTP line")
            }
            sawByte = true
            if (next == '\r'.code) {
                if (input.read() != '\n'.code) {
                    throw HttpFailure(400, "Bad Request", "Malformed HTTP line ending")
                }
                return bytes.toString(Charsets.ISO_8859_1.name())
            }
            if (next == '\n'.code || next == 0) {
                throw HttpFailure(400, "Bad Request", "Malformed HTTP line")
            }
            bytes.write(next)
        }
        throw HttpFailure(413, "Content Too Large", "HTTP line is too long")
    }

    private fun Request.jsonBody(): JSONObject {
        if (contentLength > MAX_JSON_BODY_BYTES) {
            throw HttpFailure(413, "Content Too Large", "JSON request body is too large")
        }
        val bytes = ByteArray(contentLength.toInt())
        var offset = 0
        while (offset < bytes.size) {
            val read = body.read(bytes, offset, bytes.size - offset)
            if (read < 0) throw HttpFailure(400, "Bad Request", "Incomplete request body")
            offset += read
        }
        return try {
            JSONObject(bytes.toString(Charsets.UTF_8))
        } catch (failure: Exception) {
            throw HttpFailure(400, "Bad Request", "Malformed JSON request")
        }
    }

    private inline fun streamChunk(
        input: BufferedInputStream,
        length: Long,
        buffer: ByteArray,
        consume: (ByteArray, Int) -> Unit,
    ): Long {
        var remaining = length
        while (remaining > 0) {
            val read = input.read(buffer, 0, minOf(buffer.size.toLong(), remaining).toInt())
            if (read < 0) throw HttpFailure(400, "Bad Request", "Incomplete chunk body")
            if (read == 0) continue
            consume(buffer, read)
            remaining -= read
        }
        return remaining
    }

    private fun writeResponse(output: java.io.OutputStream, response: Response) {
        val payload = response.body.toString().toByteArray(Charsets.UTF_8)
        val headers = buildString {
            append("HTTP/1.1 ${response.status} ${response.phrase}\r\n")
            append("Content-Type: application/json; charset=utf-8\r\n")
            append("Content-Length: ${payload.size}\r\n")
            append("Connection: close\r\n\r\n")
        }.toByteArray(Charsets.ISO_8859_1)
        output.write(headers)
        output.write(payload)
        output.flush()
    }

    private fun writeBusyResponse(socket: Socket) {
        val response = "HTTP/1.1 503 Service Unavailable\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
        socket.getOutputStream().write(response.toByteArray(Charsets.ISO_8859_1))
    }

    private fun error(status: Int, phrase: String, message: String) =
        Response(status, phrase, JSONObject().put("error", message))

    private fun parseId(value: String): String = try {
        UUID.fromString(value).toString()
    } catch (_: IllegalArgumentException) {
        throw HttpFailure(400, "Bad Request", "Invalid transfer ID")
    }

    private fun ByteArray.toHex(): String = joinToString("") { "%02x".format(it.toInt() and 0xff) }

    companion object {
        private const val TAG = "DropSyncReceiver"
        private const val MAX_LINE_BYTES = 8 * 1024
        private const val MAX_HEADER_BYTES = 32 * 1024
        private const val MAX_JSON_BODY_BYTES = 1024 * 1024L
        private const val NIL_UUID = "00000000-0000-0000-0000-000000000000"
        private val SHA256 = Regex("^[0-9a-f]{64}$")
        private val CONFLICT_POLICIES = setOf("fail", "overwrite", "rename", "skip")
    }
}
