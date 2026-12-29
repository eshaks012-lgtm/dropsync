package com.dropsync.android

import org.junit.Assert.assertEquals
import org.junit.Assert.assertThrows
import org.junit.Test
import java.io.ByteArrayInputStream

class TransferProtocolTest {
    @Test
    fun countsChunksWithoutOverflow() {
        assertEquals(0L, TransferProtocol.chunkCount(0))
        assertEquals(3L, TransferProtocol.chunkCount(20L * 1024 * 1024))
        assertThrows(IllegalArgumentException::class.java) {
            TransferProtocol.chunkCount(Long.MAX_VALUE, TransferProtocol.MAX_CHUNK_SIZE)
        }
        assertThrows(IllegalArgumentException::class.java) {
            TransferProtocol.chunkCount(
                TransferProtocol.MAX_CHUNK_COUNT * TransferProtocol.DEFAULT_CHUNK_SIZE + 1,
            )
        }
    }

    @Test
    fun rejectsUnsafeRelativePaths() {
        assertEquals(
            listOf("photos", "image.jpg"),
            TransferProtocol.validateRelativePath("photos/image.jpg"),
        )
        listOf("../secret", "folder/../secret", "/absolute", "C:/secret", "a\\b", "a//b")
            .forEach { path -> assertThrows(IllegalArgumentException::class.java) {
                TransferProtocol.validateRelativePath(path)
            } }
    }

    @Test
    fun hashesStreamWithBoundedBuffer() {
        val (hash, length) = TransferProtocol.sha256(ByteArrayInputStream("DropSync".toByteArray()))
        assertEquals(8L, length)
        assertEquals("2bd9a39379d430d704e09a579bcf98115190380eb4542372e8c5d4af03c573a9", hash)
    }
}
