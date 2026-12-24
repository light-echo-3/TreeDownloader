package com.wuzhu.treedownloader

import java.io.DataInputStream
import java.io.EOFException
import java.io.File
import java.io.IOException
import java.io.RandomAccessFile
import java.util.Collections
import java.util.zip.CRC32
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.CoroutineStart
import kotlinx.coroutines.Deferred
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.async
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.ensureActive
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeoutOrNull

internal data class RangePosition(val offset: Long, val crc: Int)

internal class DownloadSegment(val start: Long, val endExclusive: Long, offset: Long, crc: Int = 0) {
    // 每段只有一个写者。提交者只读不可变的偏移和 CRC 对，不接触滚动 CRC。
    val writtenCrc = CRC32()
    @Volatile var written = RangePosition(offset, crc)
        private set
    var committed = written
    val nextOffset get() = committed.offset

    fun record(offset: Long, buffer: ByteArray, timings: DownloadTimings?) {
        val count = offset - written.offset
        require(count in 1..buffer.size.toLong() && offset <= endExclusive)
        timings?.crc32.measure { writtenCrc.update(buffer, 0, count.toInt()) }
        written = RangePosition(offset, writtenCrc.value.toInt())
    }

    fun reset() {
        writtenCrc.reset()
        written = RangePosition(start, 0)
        committed = written
    }
}

internal class CheckpointException(cause: IOException) : IOException("断点提交失败", cause)

internal data class Representation(val url: String, val etag: String, val size: Long)

/** 只保存已落盘的偏移量。数据文件中可能还有未提交的写入或空洞。 */
internal class DownloadSegments private constructor(
    private val checkpoint: File,
    val version: Representation,
    val segments: List<DownloadSegment>,
    private val timings: DownloadTimings?,
) {
    @Volatile var checksum: FileChecksum? = null
        private set
    private var savedChecksum: FileChecksum? = null
    private val commitRequests = Channel<Unit>(Channel.CONFLATED)

    @Synchronized
    fun remember(value: FileChecksum?) {
        checksum = FileChecksum.merge(checksum, value)
    }

    val downloaded: Long get() = segments.sumOf { it.nextOffset - it.start }

    fun snapshot() = SegmentProgress.Ranges(Collections.unmodifiableList(segments.map {
        SegmentSnapshot(it.start, it.endExclusive, it.nextOffset)
    }))

    fun record(segment: DownloadSegment, offset: Long, buffer: ByteArray) {
        segment.record(offset, buffer, timings)
        if (offset == segment.endExclusive) commitRequests.trySend(Unit)
    }

    // 所有分块共用一次初始化。首次写入前先打开同步句柄，排队和等正文时不持有句柄或计时器。
    suspend fun transfer(
        owner: CoroutineScope, openFile: () -> RandomAccessFile, progress: (Long, Long, SegmentProgress) -> Unit,
        write: suspend CoroutineScope.(openSegment: () -> RandomAccessFile) -> Unit,
    ) {
        // 打开失败也共享同一结果，避免其他分块重试初始化后继续写入。
        val writer = lazy { runCatching { startCommitter(owner, openFile, progress) } }
        try {
            timings?.transfer.measure {
                coroutineScope {
                    write {
                        writer.value.getOrThrow()
                        openFile()
                    }
                }
            }
        } finally {
            timings?.finalFlushWait.measure {
                commitRequests.close()
                if (writer.isInitialized()) {
                    withContext(NonCancellable) { writer.value.getOrThrow().await() }
                } else if (checksum != savedChecksum) {
                    withContext(NonCancellable + Dispatchers.IO) { checkpointIO { saveChecksum() } }
                }
            }
        }
    }

    private fun startCommitter(
        owner: CoroutineScope, openFile: () -> RandomAccessFile, progress: (Long, Long, SegmentProgress) -> Unit,
    ): Deferred<Unit> {
        val file = checkpointIO(openFile)
        // 与 HTTP 调用共享父作用域，提交失败会取消正在阻塞读取的请求。
        return owner.async(start = CoroutineStart.UNDISPATCHED) {
            withContext(NonCancellable + Dispatchers.IO) {
                checkpointIO { file.use { commitUntilClosed(it, progress) } }
            }
        }
    }

    private suspend fun commitUntilClosed(file: RandomAccessFile, progress: (Long, Long, SegmentProgress) -> Unit) {
        do {
            val closed = withTimeoutOrNull(300L) { commitRequests.receiveCatching().isClosed }
            flush({ file.fd.sync() }, progress)
        } while (closed != true)
    }

    private inline fun <T> checkpointIO(block: () -> T): T = try {
        block()
    } catch (error: IOException) {
        throw CheckpointException(error)
    }

    private fun saveChecksum() {
        val digest = checksum
        if (digest != savedChecksum) save(segments.map { it.committed }, digest)
    }

    // 仅由提交者调用。同步期间写者可继续发布新位置，留待下一次提交。
    fun flush(sync: () -> Unit, progress: (Long, Long, SegmentProgress) -> Unit) {
        if (segments.none { it.written !== it.committed }) return saveChecksum()
        val positions = segments.map { it.written }
        val digest = checksum
        timings?.dataSync.measure { sync() }
        save(positions, digest)
        segments.forEachIndexed { i, segment -> segment.committed = positions[i] }
        progress(downloaded, version.size, snapshot())
    }

    private fun save(positions: List<RangePosition>, digest: FileChecksum?) = timings?.checkpointSave.measure {
        writeRecord(checkpoint) { out ->
            out.writeInt(MAGIC)
            out.writeUTF(version.url)
            out.writeUTF(version.etag)
            out.writeLong(version.size)
            out.writeInt(segments.size)
            segments.forEachIndexed { index, segment ->
                out.writeLong(segment.start)
                out.writeLong(segment.endExclusive)
                out.writeLong(positions[index].offset)
                out.writeInt(positions[index].crc)
            }
            out.writeChecksum(digest)
        }
        savedChecksum = digest
    }

    // 只用已落盘的数据重建滚动 CRC，损坏的分块单独重新下载。
    private fun verifyRanges(temp: File, job: Job?) {
        val buffer = ByteArray(64 * 1024)
        temp.inputStream().use { input ->
            for (segment in segments) {
                var remaining = segment.nextOffset - segment.start
                if (remaining == 0L) continue
                input.channel.position(segment.start)
                while (remaining > 0) {
                    job?.ensureActive()
                    val count = input.read(buffer, 0, minOf(remaining, buffer.size.toLong()).toInt())
                    if (count < 0) throw EOFException("校验断点时临时文件提前结束")
                    segment.writtenCrc.update(buffer, 0, count)
                    remaining -= count
                }
                if (segment.writtenCrc.value.toInt() != segment.committed.crc) segment.reset()
            }
        }
    }

    companion object {
        private const val MAGIC = 0x52585333
        // 每条记录占 28 字节。限制分块数量，避免分块过小时下载计划过大。
        private const val MAX_PLAN_ENTRIES = 65536

        fun checkpoint(temp: File) = File(temp.path + ".ranges")

        fun discard(temp: File) {
            val file = checkpoint(temp)
            if (file.exists() && !file.delete()) throw IOException("无法移除旧区间断点")
        }

        fun open(
            temp: File, version: Representation,
            segmentSizeBytes: Long = DownloadConfig().segmentSizeBytes, checksum: FileChecksum? = null,
            job: Job? = null, timings: DownloadTimings? = null,
        ): DownloadSegments {
            val file = checkpoint(temp)
            val saved = readRecord(file) { input ->
                // 获取文件信息失败时，File.length() 也会返回 0。此时先通过文件描述符
                // 核实文件长度，再判断已提交的分块是否失效。
                val length = temp.length().takeIf { it > 0 }
                    ?: temp.openIfPresent()?.use { it.channel.size() }
                    ?: return@readRecord null
                read(input, file, length, version, timings)
            }
            if (saved != null) {
                saved.verifyRanges(temp, job)
                saved.remember(checksum)
                return saved
            }
            discard(temp)
            RandomAccessFile(temp, "rw").use {
                it.setLength(0)
                timings?.dataSync.measure { it.fd.sync() }
            }
            val count = minOf((version.size - 1) / segmentSizeBytes + 1, MAX_PLAN_ENTRIES.toLong()).toInt()
            var start = 0L
            val segments = List(count) { index ->
                val length = version.size / count + if (index < version.size % count) 1 else 0
                DownloadSegment(start, start + length, start).also { start = it.endExclusive }
            }
            return DownloadSegments(file, version, segments, timings).also {
                it.checksum = checksum
                it.save(segments.map { segment -> segment.committed }, checksum)
            }
        }

        private fun read(
            input: DataInputStream, file: File, length: Long, version: Representation, timings: DownloadTimings?,
        ): DownloadSegments? {
            if (input.readInt() != MAGIC || input.readUTF() != version.url ||
                input.readUTF() != version.etag || input.readLong() != version.size) return null
            val count = input.readInt()
            if (count !in 1..MAX_PLAN_ENTRIES || count > version.size) return null
            if (length > version.size) return null
            var expected = 0L
            val ranges = List(count) {
                val range = DownloadSegment(input.readLong(), input.readLong(), input.readLong(), input.readInt())
                if (range.start != expected || range.endExclusive <= expected || range.endExclusive > version.size ||
                    range.nextOffset !in expected..range.endExclusive) return null
                expected = range.endExclusive
                // 文件被截断后，只有已提交数据超出当前文件长度的分块才会失效。
                if (range.nextOffset > length) DownloadSegment(range.start, range.endExclusive, range.start)
                else range
            }
            if (expected != version.size) return null
            return DownloadSegments(file, version, ranges, timings).also {
                it.checksum = input.readChecksum()
                it.savedChecksum = it.checksum
            }
        }
    }
}
