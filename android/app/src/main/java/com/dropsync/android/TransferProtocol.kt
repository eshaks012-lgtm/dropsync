package com.dropsync.android

import java.io.InputStream
import java.security.MessageDigest

internal object TransferProtocol {
    const val DEFAULT_CHUNK_SIZE = 8 * 1024 * 1024
    const val MAX_CHUNK_SIZE = 64 * 1024 * 1024
    const val MAX_CHUNK_COUNT = 65_536L
    const val HASH_BUFFER_SIZE = 64 * 1024

    fun chunkCount(size: Long, chunkSize: Int = DEFAULT_CHUNK_SIZE): Long {
        require(size >= 0) { "File size must not be negative" }
        require(chunkSize in 1..MAX_CHUNK_SIZE) { "Invalid chunk size" }
        val count = if (size == 0L) 0 else 1 + (size - 1) / chunkSize
        require(count <= MAX_CHUNK_COUNT) { "File has too many chunks" }
        return count
    }

    fun expectedChunkLength(size: Long, chunkSize: Int, index: Long): Long {
        val count = chunkCount(size, chunkSize)
        require(index in 0 until count) { "Chunk index is out of range" }
        val offset = Math.multiplyExact(index, chunkSize.toLong())
        return minOf(size - offset, chunkSize.toLong())
    }

    fun validateRelativePath(path: String): List<String> {
        require(path.isNotBlank()) { "Path must not be empty" }
        require(!path.startsWith('/') && !path.startsWith('\\')) { "Path must be relative" }
        require(!path.contains('\\') && !path.contains(':')) { "Invalid path separator" }
        require(path.none { it.isISOControl() }) { "Path contains control characters" }
        val components = path.split('/')
        require(components.all { it.isNotEmpty() && it != "." && it != ".." }) {
            "Path contains an unsafe component"
        }
        return components
    }

    fun sha256(input: InputStream): Pair<String, Long> {
        val digest = MessageDigest.getInstance("SHA-256")
        val buffer = ByteArray(HASH_BUFFER_SIZE)
        var total = 0L
        while (true) {
            val read = input.read(buffer)
            if (read < 0) break
            if (read == 0) continue
            digest.update(buffer, 0, read)
            total = Math.addExact(total, read.toLong())
        }
        return digest.digest().toHex() to total
    }

    fun ByteArray.toHex(): String = joinToString("") { "%02x".format(it.toInt() and 0xff) }
}
