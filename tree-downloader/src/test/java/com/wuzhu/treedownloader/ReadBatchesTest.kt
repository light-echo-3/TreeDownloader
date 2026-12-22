package com.wuzhu.treedownloader

import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.Job
import kotlinx.coroutines.job
import kotlinx.coroutines.runBlocking
import org.junit.Assert.*
import org.junit.Test
import java.io.ByteArrayInputStream
import java.io.ByteArrayOutputStream
import java.io.IOException

class ReadBatchesTest {
    @Test fun pauseWritesAnIncompleteBatchExactlyOnce() = runBlocking {
        val job = Job()
        val input = object : ByteArrayInputStream("abc".toByteArray()) {
            override fun read(b: ByteArray, off: Int, len: Int): Int {
                val count = super.read(b, off, len)
                job.cancel()
                return count
            }
        }
        val output = ByteArrayOutputStream()
        val result = runCatching {
            input.readBatches(job, null, rangeBytes = 10) { buffer, count -> output.write(buffer, 0, count) }
        }
        assertTrue(result.exceptionOrNull() is CancellationException)
        assertEquals("abc", output.toString())
    }

    @Test fun shortReadsCombineWithoutConsumingBytesPastTheRange() = runBlocking {
        val bytes = ByteArray(3 * 65536 + 37) { (it % 251).toByte() }
        val input = object : ByteArrayInputStream(bytes) {
            override fun read(b: ByteArray, off: Int, len: Int) = super.read(b, off, minOf(3000, len))
        }
        val sizes = mutableListOf<Int>()
        val output = ByteArrayOutputStream()
        input.readBatches(coroutineContext.job, null, bytes.lastIndex.toLong()) { buffer, count ->
            sizes.add(count)
            output.write(buffer, 0, count)
        }
        assertTrue(sizes.all { it in 1..65536 })
        assertTrue(65536 in sizes)
        assertArrayEquals(bytes.copyOf(bytes.lastIndex), output.toByteArray())
        assertEquals(bytes.last().toInt() and 255, input.read())
    }

    @Test fun sequentialDownloadWritesFirstReadAndPendingBytesOnDisconnect() = runBlocking {
        val failure = IOException("disconnected")
        val input = object : ByteArrayInputStream("abcdef".toByteArray()) {
            override fun read(b: ByteArray, off: Int, len: Int): Int {
                if (available() == 0) throw failure
                return super.read(b, off, minOf(2, len))
            }
        }
        val writes = mutableListOf<String>()
        val result = runCatching {
            input.readBatches(coroutineContext.job, null) { buffer, count ->
                writes.add(String(buffer, 0, count))
            }
        }
        assertSame(failure, result.exceptionOrNull())
        assertEquals("ab", writes.first())
        assertEquals("abcdef", writes.joinToString(""))
    }
}
