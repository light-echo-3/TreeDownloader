package com.wuzhu.treedownloader

import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.awaitCancellation
import kotlinx.coroutines.cancelAndJoin
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import org.junit.Assert.*
import org.junit.Rule
import org.junit.Test
import org.junit.rules.TemporaryFolder
import java.io.IOException
import java.io.RandomAccessFile
import java.util.concurrent.ConcurrentLinkedQueue
import java.util.concurrent.CyclicBarrier
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger

class CheckpointHandleTest {
    @get:Rule val directory = TemporaryFolder()
    private val version = Representation("https://example.test/data", "\"v1\"", 8)

    @Test fun noWritesSaveNewChecksumWithoutOpeningDataFile() = runBlocking {
        val temp = directory.newFile()
        val plan = DownloadSegments.open(temp, version)
        val checksum = FileChecksum.Crc64(123uL)
        plan.transfer(this, { error("不应打开数据文件") }, { _, _, _ -> fail() }) {
            plan.remember(checksum)
        }
        assertEquals(checksum, DownloadSegments.open(temp, version).checksum)
    }

    @Test fun cancellingQueuedTransferDoesNotOpenDataFile() = runBlocking {
        val plan = DownloadSegments.open(directory.newFile(), version)
        val queued = CompletableDeferred<Unit>()
        val job = launch {
            plan.transfer(this, { error("不应打开数据文件") }, { _, _, _ -> fail() }) {
                queued.complete(Unit)
                awaitCancellation()
            }
        }
        withTimeout(3000) {
            queued.await()
            job.cancelAndJoin()
        }
        assertEquals(0L, plan.downloaded)
    }

    @Test fun firstWriteDuringPauseIsCommittedAndHandlesClose() = runBlocking {
        val temp = directory.newFile()
        val plan = DownloadSegments.open(temp, version)
        val handles = ConcurrentLinkedQueue<RandomAccessFile>()
        val open = { RandomAccessFile(temp, "rw").also { handles.add(it) } }
        val ready = CompletableDeferred<Unit>()
        val job = launch {
            plan.transfer(this, open, { _, _, _ -> }) { openSegment ->
                try {
                    ready.complete(Unit)
                    awaitCancellation()
                } finally {
                    // 模拟 readBatches 在暂停时写出不足一批的已读数据。
                    openSegment().use {
                        it.writeBytes("abc")
                        plan.record(plan.segments.single(), 3, "abc".toByteArray())
                    }
                }
            }
        }
        withTimeout(3000) {
            ready.await()
            assertTrue(handles.isEmpty())
            job.cancelAndJoin()
        }
        assertEquals(2, handles.size)
        assertTrue(handles.none { it.fd.valid() })
        assertEquals(3L, DownloadSegments.open(temp, version).downloaded)
    }

    @Test fun concurrentFirstWritesShareOneSyncHandleAndCloseAllHandles() = runBlocking {
        val temp = directory.newFile()
        val plan = DownloadSegments.open(temp, version, segmentSizeBytes = 4)
        val handles = ConcurrentLinkedQueue<RandomAccessFile>()
        val ready = CyclicBarrier(2)
        val open = { RandomAccessFile(temp, "rw").also { handles.add(it) } }
        withTimeout(5000) {
            plan.transfer(this, open, { _, _, _ -> }) { openSegment ->
                assertTrue(handles.isEmpty())
                for (segment in plan.segments) launch(Dispatchers.IO) {
                    ready.await(3, TimeUnit.SECONDS)
                    openSegment().use { file ->
                        assertNotSame(handles.first(), file)
                        assertTrue(handles.first().fd.valid())
                        val bytes = ByteArray(4) { segment.start.toByte() }
                        file.seek(segment.start)
                        file.write(bytes)
                        plan.record(segment, segment.endExclusive, bytes)
                    }
                }
            }
        }
        assertEquals(3, handles.size)
        assertTrue(handles.none { it.fd.valid() })
        assertEquals(8L, DownloadSegments.open(temp, version).downloaded)
    }

    @Test fun failedFirstOpenCannotStartAnotherWriter() = runBlocking {
        val plan = DownloadSegments.open(directory.newFile(), version)
        val attempts = AtomicInteger()
        val failure = IOException("open failed")
        val result = runCatching {
            plan.transfer(this, { attempts.incrementAndGet(); throw failure }, { _, _, _ -> fail() }) { openSegment ->
                repeat(2) {
                    val error = assertThrows(CheckpointException::class.java) { openSegment() }
                    assertSame(failure, error.cause)
                }
            }
        }
        assertSame(failure, result.exceptionOrNull()?.cause)
        assertEquals(1, attempts.get())
        assertEquals(0L, plan.downloaded)
    }
}
