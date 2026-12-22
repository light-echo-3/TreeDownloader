package com.wuzhu.treedownloader

import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.async
import kotlinx.coroutines.runBlocking
import org.junit.Assert.*
import java.io.RandomAccessFile
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import org.junit.Assume.assumeFalse
import org.junit.Rule
import org.junit.Test
import org.junit.rules.TemporaryFolder
import java.io.File
import java.io.IOException

class DownloadSegmentsRecoveryTest {
    @get:Rule val folder = TemporaryFolder()
    private val version = Representation("https://example.test/file", "\"v1\"", 10)
    private val prefix = "saved".toByteArray()

    private fun partial(): File {
        val temp = folder.newFile()
        val plan = DownloadSegments.open(temp, version)
        temp.writeBytes(prefix)
        plan.saveTestOffset(temp, plan.segments.single(), prefix.size.toLong())
        return temp
    }

    @Test fun resumedCrcCoversBothOriginalAndAppendedBytes() {
        val temp = partial()
        val resumed = DownloadSegments.open(temp, version)
        temp.appendText("123")
        resumed.saveTestOffset(temp, resumed.segments.single(), 8)
        assertEquals(8L, DownloadSegments.open(temp, version).downloaded)
        java.io.RandomAccessFile(temp, "rw").use { it.writeBytes("X") }
        assertEquals(0L, DownloadSegments.open(temp, version).downloaded)
    }

    @Test fun unreadableCheckpointPreservesBothFilesAndRetryResumes() {
        val temp = partial()
        val checkpoint = DownloadSegments.checkpoint(temp)
        val original = checkpoint.readBytes()
        try {
            assertTrue(checkpoint.setReadable(false, false))
            assumeFalse("requires enforced file permissions", checkpoint.canRead())
            assertThrows(IOException::class.java) { DownloadSegments.open(temp, version) }
            assertArrayEquals(prefix, temp.readBytes())
        } finally {
            checkpoint.setReadable(true)
        }
        assertArrayEquals(original, checkpoint.readBytes())
        val resumed = DownloadSegments.open(temp, version)
        assertEquals(prefix.size.toLong(), resumed.segments.single().nextOffset)
        assertArrayEquals(prefix, temp.readBytes())
    }

    @Test fun checkpointPathThatCannotBeOpenedIsNotRemoved() {
        val temp = partial()
        val checkpoint = DownloadSegments.checkpoint(temp)
        val original = folder.newFile()
        assertTrue(checkpoint.renameTo(original))
        assertTrue(checkpoint.mkdir())
        assertThrows(IOException::class.java) { DownloadSegments.open(temp, version) }
        assertThrows(IOException::class.java) { PublishedFile.read(temp) }
        assertTrue(checkpoint.isDirectory)
        assertArrayEquals(prefix, temp.readBytes())
        assertTrue(checkpoint.delete())
        assertTrue(original.renameTo(checkpoint))
        assertEquals(prefix.size.toLong(), DownloadSegments.open(temp, version).downloaded)
    }

    private fun corruptions(record: ByteArray) = listOf(
        record.copyOf(record.size - 1),
        // 跳过 4 字节格式标识和 2 字节长度，破坏 URL 的首个 UTF 字节。
        record.copyOf().apply { this[6] = 0xff.toByte() },
        record + 0.toByte(),
    )

    @Test fun truncatedAndMalformedCheckpointsAreRebuilt() {
        val temp = partial()
        val checkpoint = DownloadSegments.checkpoint(temp)
        for (bad in corruptions(checkpoint.readBytes())) {
            temp.writeBytes(prefix)
            checkpoint.writeBytes(bad)
            assertRebuilt(temp, version)
        }
    }

    @Test fun malformedPublicationRecordsCannotValidateACachedFile() {
        val temp = folder.newFile()
        val record = PublishedFile(version.url, version.etag, version.size, FileChecksum.Crc64(1uL))
        record.save(temp)
        assertEquals(record, PublishedFile.read(temp))
        val checkpoint = DownloadSegments.checkpoint(temp)
        for (bad in corruptions(checkpoint.readBytes())) {
            checkpoint.writeBytes(bad)
            assertNull(PublishedFile.read(temp))
        }
    }

    @Test fun changedVersionDiscardsOldOffsetsEvenWithSameSize() {
        assertRebuilt(partial(), version.copy(etag = "\"v2\""))
    }

    @Test fun writesDuringSyncAreOnlyIncludedInTheNextCheckpoint() = runBlocking {
        val temp = folder.newFile()
        val plan = DownloadSegments.open(temp, version, segmentSizeBytes = 5)
        val (first, second) = plan.segments
        val syncing = CountDownLatch(1)
        val added = CountDownLatch(1)
        RandomAccessFile(temp, "rw").use { firstFile ->
            firstFile.writeBytes("ab")
            plan.record(first, 2, "ab".toByteArray())
            val commit = async(Dispatchers.IO) {
                plan.flush({
                    firstFile.fd.sync()
                    syncing.countDown()
                    check(added.await(3, TimeUnit.SECONDS))
                }) { bytes, _, _ -> assertEquals(2L, bytes) }
            }
            try {
                assertTrue(syncing.await(3, TimeUnit.SECONDS))
                firstFile.writeBytes("c")
                plan.record(first, 3, "c".toByteArray())
                RandomAccessFile(temp, "rw").use { secondFile ->
                    secondFile.seek(5)
                    secondFile.writeBytes("12345")
                    plan.record(second, 10, "12345".toByteArray())
                }
            } finally {
                added.countDown()
            }
            commit.await()
            assertEquals(2L, plan.downloaded)
            val saved = DownloadSegments.open(temp, version)
            assertEquals(listOf(2L, 5L), saved.segments.map { it.nextOffset })
            plan.flush({ firstFile.fd.sync() }) { bytes, _, _ -> assertEquals(8L, bytes) }
            assertEquals(8L, DownloadSegments.open(temp, version).downloaded)
            plan.flush({ fail("没有新写入不应同步") }) { _, _, _ -> fail() }
        }
    }

    @Test fun failedRecordReplacementKeepsThePreviousCheckpointUntilReopen() {
        val temp = partial()
        val plan = DownloadSegments.open(temp, version)
        val segment = plan.segments.single()
        temp.appendText("12345")
        val staging = File(DownloadSegments.checkpoint(temp).path + ".new")
        assertTrue(staging.mkdir())
        assertThrows(IOException::class.java) { plan.saveTestOffset(temp, segment, version.size) }
        assertTrue(staging.delete())
        assertEquals(prefix.size.toLong(), plan.downloaded)
        val resumed = DownloadSegments.open(temp, version)
        assertEquals(prefix.size.toLong(), resumed.downloaded)
        resumed.saveTestOffset(temp, resumed.segments.single(), version.size)
        assertEquals(version.size, DownloadSegments.open(temp, version).downloaded)
    }

    @Test fun oneCheckpointPersistsOffsetsFromSeveralSegmentsAndFailedSyncCannotAdvanceIt() {
        val temp = folder.newFile()
        val large = version.copy(size = 4L * 1024 * 1024)
        val plan = DownloadSegments.open(temp, large, large.size / 2)
        val (first, second) = plan.segments
        val half = ByteArray(512 * 1024)
        java.io.RandomAccessFile(temp, "rw").use { file ->
            file.write(half)
            plan.record(first, half.size.toLong(), half)
            file.seek(second.start)
            file.write(half)
            plan.record(second, second.start + half.size, half)
            assertEquals(0L, plan.downloaded)
            plan.flush({ file.fd.sync() }) { _, _, _ -> }
        }
        val persisted = DownloadSegments.open(temp, large)
        assertEquals(listOf(half.size.toLong(), second.start + half.size), persisted.segments.map { it.nextOffset })
        val before = DownloadSegments.checkpoint(temp).readBytes()
        val remainder = ByteArray((first.endExclusive - first.written.offset).toInt())
        assertThrows(IOException::class.java) {
            plan.record(first, first.endExclusive, remainder)
            plan.flush({ throw IOException("sync") }) { _, _, _ -> fail() }
        }
        assertArrayEquals(before, DownloadSegments.checkpoint(temp).readBytes())
        assertEquals(persisted.snapshot(), plan.snapshot())
    }

    private fun assertRebuilt(temp: File, nextVersion: Representation) {
        assertEquals(0L, DownloadSegments.open(temp, nextVersion).downloaded)
        assertEquals(0L, temp.length())
        assertEquals(nextVersion, DownloadSegments.open(temp, nextVersion).version)
    }
}

internal fun DownloadSegments.saveTestOffset(temp: File, segment: DownloadSegment, offset: Long) {
    java.io.RandomAccessFile(temp, "rw").use { file ->
        file.seek(segment.written.offset)
        val bytes = ByteArray((offset - segment.written.offset).toInt())
        file.readFully(bytes)
        record(segment, offset, bytes)
        flush({ file.fd.sync() }) { _, _, _ -> }
    }
}
