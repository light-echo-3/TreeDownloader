package com.wuzhu.treedownloader

import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.ensureActive
import kotlinx.coroutines.job
import kotlinx.coroutines.launch
import kotlinx.coroutines.sync.withPermit
import kotlinx.coroutines.withContext
import okhttp3.OkHttpClient
import okhttp3.Request
import okhttp3.Response
import okhttp3.ResponseBody
import java.io.File
import java.io.IOException
import java.io.InputStream
import java.io.RandomAccessFile
import java.io.EOFException

// 只接受 OkHttp 能通过请求头回传的强 ETag。
internal val STRONG_ETAG = Regex(""""[!#-~]*"""")

internal data class RemoteFile(val url: String, val etag: String?, val size: Long?, val checksum: FileChecksum?) {
    fun confirmedChecksum(saved: PublishedFile?): FileChecksum? {
        if (saved == null || url != saved.url || (size != null && size != saved.size)) return null
        if (etag != null && saved.etag != null && etag != saved.etag) return null
        if (checksum == saved.checksum) return checksum
        if (etag == null || etag != saved.etag) return null
        // 强 ETag 相同时，若两次响应提供了不同的校验算法，优先使用完整文件的 MD5。
        // 若同一算法的校验值不一致，则必须重新下载。
        return when {
            checksum == null -> saved.checksum
            checksum is FileChecksum.Md5 && saved.checksum is FileChecksum.Crc64 -> checksum
            saved.checksum is FileChecksum.Md5 && checksum is FileChecksum.Crc64 -> saved.checksum
            else -> null
        }
    }
}

/** 单次传输。所有 HTTP 请求都须获取根组许可，包括探测请求和回退请求。 */
internal class RangeTransfer(
    private val client: OkHttpClient,
    url: String,
    headers: Map<String, String>,
    private val tree: DownloadTree,
    private val temp: File,
    private val onRunning: () -> Unit,
    private val progress: (Long, Long?, SegmentProgress) -> Unit,
    private val expectedSize: Long? = null,
    private val timings: DownloadTimings? = null,
) {
    private val base = Request.Builder().url(url).apply {
        headers.forEach { (name, value) -> header(name, value) }
        removeHeader("Range")
        removeHeader("If-Range")
        header("Accept-Encoding", "identity")
        addHeader("Cache-Control", "no-cache")
    }.build()

    private class UnsafeRange : IOException()
    private sealed interface Probe {
        data class Version(val value: Representation, val checksum: FileChecksum?) : Probe
        data class Full(val file: RemoteFile) : Probe
        data class Cached(val checksum: FileChecksum) : Probe
        object Fallback : Probe
    }

    /** 返回 null 表示已验证远端当前版本和本地已发布文件。 */
    suspend fun download(target: File? = null): RemoteFile? {
        var probe = inspect(target)
        if (probe is Probe.Cached) {
            val checksum = probe.checksum
            val matches = withContext(Dispatchers.IO) {
                FileChecksum.matches(checkNotNull(target), checksum, coroutineContext.job)
            }
            if (matches) return null
            probe = inspect(null)
        }
        if (probe is Probe.Full) return probe.file
        if (probe is Probe.Version) {
            try {
                return downloadRanges(probe)
            } catch (_: UnsafeRange) {
                // 所有分块写入都已停止，可以将完整响应写入同一文件。
            }
        }
        return request(base) { job, response ->
            if (response.code() != 200) throw IOException("完整下载返回 HTTP ${response.code()}")
            val (body, meta) = fullResponse(response)
            writeFull(job, body, meta)
        }
    }

    // OkHttp 在同一个 Call 内处理重定向，校验标识只对实际请求的 URL 有效。
    private fun conditionalClient(url: String, name: String, etag: String): OkHttpClient =
        client.newBuilder().addNetworkInterceptor { chain ->
            val request = chain.request()
            val scoped = request.newBuilder().apply {
                if (request.url().toString() == url) header(name, etag)
                else removeHeader(name)
            }.build()
            chain.proceed(scoped)
        }.build()

    private suspend fun inspect(target: File?): Probe = withRequestPermit { job ->
        ensureDirectory()
        val saved = if (target != null && target.isFile) {
            PublishedFile.read(temp)?.takeIf { it.size == target.length() }
        } else null
        // 完成记录和断点共用 .ranges。没有可复用的目标或临时数据时，无需探测。
        val direct = tree.config.segmentSizeBytes == Long.MAX_VALUE && saved == null && !temp.exists()
        val req = base.newBuilder().header("Range", if (direct) "bytes=0-" else "bytes=0-0").build()
        val probeClient = if (saved?.etag != null) {
            conditionalClient(saved.url, "If-None-Match", saved.etag)
        } else client
        val probeStart = if (timings != null && !direct) System.nanoTime() else 0L
        probeClient.newCall(req).executeCancellable { response ->
            val length = validatedLength(response)
            when (response.code()) {
                200 -> {
                    val (body, meta) = fullResponse(response)
                    meta.confirmedChecksum(saved)?.let(Probe::Cached) ?: Probe.Full(writeFull(job, body, meta))
                }
                304 -> {
                    val meta = metadata(response, length, false)
                    if (meta.etag != null && meta.etag == saved?.etag) {
                        meta.confirmedChecksum(saved)?.let(Probe::Cached) ?: Probe.Fallback
                    } else Probe.Fallback
                }
                206 -> try {
                    if (direct) receiveFirstRange(job, response) else probe(response, saved).also {
                        timings?.probe?.add(System.nanoTime() - probeStart)
                    }
                } catch (_: UnsafeRange) {
                    Probe.Fallback
                }
                400, 412, 416, 501 -> Probe.Fallback
                else -> throw IOException("HTTP ${response.code()}")
            }
        }
    }

    private fun metadata(response: Response, size: Long?, wholeBody: Boolean): RemoteFile {
        // 在替换断点前拒绝错误版本。304 的长度冲突仍走缓存复验失败后的完整请求。
        if (response.code() != 304 && expectedSize != null && size != null && size != expectedSize) {
            throw IOException("远端文件大小不符，预期 $expectedSize 字节，实际 $size 字节")
        }
        return RemoteFile(
            response.request().url().toString(), response.headers("ETag").singleOrNull()?.takeIf(STRONG_ETAG::matches),
            size, FileChecksum.from(response, wholeBody),
        )
    }

    private suspend fun CoroutineScope.receiveFirstRange(job: Job, response: Response): Probe.Full {
        val match = WHOLE_RANGE.matchEntire(response.headers("Content-Range").singleOrNull().orEmpty()) ?: throw UnsafeRange()
        val size = match.groupValues[2].toLongOrNull() ?: throw UnsafeRange()
        if (size <= 0 || match.groupValues[1].toLongOrNull() != size - 1) throw UnsafeRange()
        val meta = metadata(response, size, true)
        val version = Representation(meta.url, meta.etag ?: throw UnsafeRange(), size)
        val body = rangeBody(response, version, 0, size)
        val plan = timings?.prepare.measure {
            DownloadSegments.open(temp, version, checksum = meta.checksum, timings = timings)
        }
        progress(0, size, plan.snapshot())
        plan.transfer(this, ::openTemp, progress) { openSegment ->
            writeRange(job, body, plan, plan.segments.single(), openSegment)
        }
        return Probe.Full(completedRanges(plan))
    }

    private fun probe(response: Response, saved: PublishedFile?): Probe {
        val range = PROBE_RANGE.matchEntire(response.headers("Content-Range").singleOrNull().orEmpty()) ?: throw UnsafeRange()
        val size = range.groupValues[1].toLongOrNull() ?: throw UnsafeRange()
        if (size <= 0 || !identity(response)) throw UnsafeRange()
        val body = response.body() ?: throw UnsafeRange()
        val input = body.byteStream()
        if (body.contentLength() != -1L && body.contentLength() != 1L) throw UnsafeRange()
        if (input.read() < 0) throw EOFException("探测响应提前结束")
        if (input.read() != -1) throw UnsafeRange()
        val meta = metadata(response, size, size == 1L)
        meta.confirmedChecksum(saved)?.let { return Probe.Cached(it) }
        val version = Representation(meta.url, meta.etag ?: throw UnsafeRange(), size)
        return Probe.Version(version, meta.checksum)
    }

    private suspend fun downloadRanges(probe: Probe.Version): RemoteFile {
        val version = probe.value
        val plan = withContext(Dispatchers.IO) {
            timings?.prepare.measure {
                DownloadSegments.open(
                    temp, version, tree.config.segmentSizeBytes, probe.checksum, coroutineContext.job, timings,
                )
            }
        }
        progress(plan.downloaded, version.size, plan.snapshot())
        val pending = plan.segments.filter { it.nextOffset < it.endExclusive }
        val rangeClient = conditionalClient(version.url, "If-Range", version.etag)
        val work = pending.iterator()
        coroutineScope {
            plan.transfer(this, ::openTemp, progress) { openSegment ->
                repeat(minOf(pending.size, tree.config.maxConcurrentRequests)) {
                    launch {
                        while (true) {
                            val segment = synchronized(work) { if (work.hasNext()) work.next() else null } ?: break
                            downloadSegment(plan, segment, rangeClient, openSegment)
                        }
                    }
                }
            }
        }
        return completedRanges(plan)
    }

    private fun completedRanges(plan: DownloadSegments): RemoteFile {
        val version = plan.version
        if (plan.downloaded != version.size || temp.inputStream().use { it.channel.size() } != version.size) {
            throw IOException("已下载区间与临时文件长度不一致")
        }
        return RemoteFile(version.url, version.etag, version.size, plan.checksum)
    }

    private suspend fun downloadSegment(
        plan: DownloadSegments, segment: DownloadSegment, rangeClient: OkHttpClient, openSegment: () -> RandomAccessFile,
    ) {
        val version = plan.version
        val offset = segment.nextOffset
        val end = segment.endExclusive - 1
        val part = base.newBuilder()
            .header("Range", "bytes=$offset-$end")
            .build()
        request(part, rangeClient) { job, response ->
            when (response.code()) {
                206 -> Unit
                200, 400, 412, 416, 501 -> throw UnsafeRange()
                else -> throw IOException("HTTP ${response.code()}")
            }
            val body = rangeBody(response, version, offset, segment.endExclusive)
            plan.remember(FileChecksum.from(response, wholeBody = offset == 0L && segment.endExclusive == version.size))
            writeRange(job, body, plan, segment, openSegment)
        }
    }

    private fun rangeBody(response: Response, version: Representation, start: Long, endExclusive: Long): ResponseBody {
        val body = response.body() ?: throw UnsafeRange()
        val expected = "bytes $start-${endExclusive - 1}/${version.size}"
        if (response.request().url().toString() != version.url || response.headers("ETag").singleOrNull() != version.etag ||
            !expected.equals(response.headers("Content-Range").singleOrNull(), ignoreCase = true) || !identity(response) ||
            (body.contentLength() >= 0 && body.contentLength() != endExclusive - start)) throw UnsafeRange()
        return body
    }

    private fun openTemp() = RandomAccessFile(temp, "rw")

    private suspend fun writeRange(
        job: Job, body: ResponseBody, plan: DownloadSegments, segment: DownloadSegment, openSegment: () -> RandomAccessFile,
    ) {
        val input = body.byteStream()
        var position = segment.nextOffset
        var output: RandomAccessFile? = null
        try {
            input.readBatches(job, tree.rateLimiter, segment.endExclusive - position, timings) { buffer, count ->
                val file = output ?: openSegment().also {
                    output = it
                    it.seek(position)
                }
                timings?.write.measure { file.write(buffer, 0, count) }
                position += count
                if (position == segment.endExclusive) {
                    if (timings?.responseRead.measure { input.read() } != -1) throw UnsafeRange()
                    job.ensureActive()
                }
                plan.record(segment, position, buffer)
            }
        } finally {
            output?.close()
        }
    }

    // 复用缓存或清除断点前，先校验完整响应的标头。
    private fun fullResponse(response: Response): Pair<ResponseBody, RemoteFile> {
        if (!identity(response) || response.header("Content-Range") != null) throw IOException("无效的完整文件响应")
        val body = response.body() ?: throw IOException("响应体为空")
        return body to metadata(response, body.contentLength().takeIf { it >= 0 }, true)
    }

    private suspend fun writeFull(job: Job, body: ResponseBody, meta: RemoteFile): RemoteFile = timings?.transfer.measure {
        val total = meta.size ?: expectedSize
        var written = 0L
        RandomAccessFile(temp, "rw").use { file ->
            job.ensureActive()
            DownloadSegments.discard(temp)
            file.setLength(0)
            progress(0, total, SegmentProgress.Sequential)
            val input = body.byteStream()
            var reported = 0L
            var lastReport = System.nanoTime()
            try {
                input.readBatches(job, tree.rateLimiter, timings = timings) { buffer, count ->
                    if (total != null && count > total - written) {
                        if (meta.size == null) throw ChecksumMismatch("完整响应超过预期文件大小")
                        throw IOException("完整响应超过声明长度")
                    }
                    timings?.write.measure { file.write(buffer, 0, count) }
                    written += count
                    val now = System.nanoTime()
                    if (reported == 0L || written - reported >= PROGRESS_BYTES || now - lastReport >= PROGRESS_NANOS) {
                        progress(written, total, SegmentProgress.Sequential)
                        reported = written
                        lastReport = now
                    }
                }
                if (total != null && written != total) {
                    if (meta.size == null) throw ChecksumMismatch("完整响应小于预期文件大小")
                    throw EOFException("完整响应提前结束")
                }
                timings?.dataSync.measure { file.fd.sync() }
            } finally {
                if (written != reported) progress(written, total, SegmentProgress.Sequential)
            }
        }
        if (meta.size == null) meta.copy(size = written) else meta
    }

    private fun ensureDirectory() {
        temp.parentFile?.let {
            if (!it.isDirectory && !it.mkdirs() && !it.isDirectory) throw IOException("无法创建目录 $it")
        }
    }

    private suspend fun <T> request(
        req: Request, httpClient: OkHttpClient = client, consume: suspend (Job, Response) -> T,
    ): T =
        withRequestPermit { job ->
            httpClient.newCall(req).executeCancellable {
                validatedLength(it)
                consume(job, it)
            }
        }

    // OkHttp 可能只取最后一个 Content-Length 作为响应体长度。写入临时文件前，
    // 先拒绝消息边界不明确的响应。304 响应中的长度指缓存实体的长度。
    private fun validatedLength(response: Response): Long? {
        val fields = response.headers("Content-Length")
        if (fields.isEmpty()) return null
        val value = fields.distinct().singleOrNull()
        if (value == null || value.any { it !in '0'..'9' } || response.header("Transfer-Encoding") != null) {
            throw IOException("响应长度无效或冲突")
        }
        return value.toLongOrNull() ?: throw IOException("无效的 Content-Length")
    }

    private suspend fun <T> withRequestPermit(block: suspend CoroutineScope.(Job) -> T): T = tree.permits.withPermit {
        withContext(Dispatchers.IO) {
            val job = coroutineContext.job
            job.ensureActive()
            onRunning()
            block(job)
        }
    }

    private fun identity(response: Response) = response.headers("Content-Encoding").all { value ->
        value.split(',').all { it.trim().equals("identity", ignoreCase = true) }
    }

    companion object {
        private const val PROGRESS_BYTES = 256 * 1024
        private val WHOLE_RANGE = Regex("""bytes 0-(\d+)/(\d+)""", RegexOption.IGNORE_CASE)
        private val PROBE_RANGE = Regex("""bytes 0-0/(\d+)""", RegexOption.IGNORE_CASE)
    }
}

private const val PROGRESS_NANOS = 100_000_000L
private const val WRITE_BYTES = 64 * 1024

/** 合并短读。顺序下载首包立即写出，限速时仍按原有粒度读取和扣费。 */
internal suspend fun InputStream.readBatches(
    job: Job, limiter: DownloadRateLimiter?, rangeBytes: Long? = null, timings: DownloadTimings? = null,
    write: (ByteArray, Int) -> Unit,
) {
    val limit = rangeBytes ?: Long.MAX_VALUE
    val capacity = limiter?.bufferSize ?: WRITE_BYTES
    val buffer = ByteArray(minOf(limit, capacity.toLong()).toInt())
    var lastWrite = System.nanoTime()
    var received = 0L
    var buffered = 0
    while (received < limit) {
        // 首包或慢速响应提前写出后，后续批次仍对齐 64 KiB 边界。
        val space = limiter?.bufferSize ?: (WRITE_BYTES - (received % WRITE_BYTES).toInt())
        val count = try {
            job.ensureActive()
            val bytes = timings?.responseRead.measure {
                read(buffer, buffered, minOf(limit - received, space.toLong()).toInt())
            }
            if (bytes < 0 && rangeBytes != null) throw EOFException("分块响应提前结束")
            bytes
        } catch (error: CancellationException) {
            if (buffered > 0) write(buffer, buffered)
            throw error
        } catch (error: IOException) {
            // 暂停时保留已读前缀。分块异常断流只提交之前已写出的批次。
            if (buffered > 0 && (rangeBytes == null || !job.isActive)) write(buffer, buffered)
            throw error
        }
        if (count < 0) break
        limiter?.acquire(count)
        buffered += count
        val first = rangeBytes == null && received == 0L
        received += count
        val now = System.nanoTime()
        if (first || limiter != null || count == space || now - lastWrite >= PROGRESS_NANOS) {
            write(buffer, buffered)
            buffered = 0
            lastWrite = now
        }
    }
    if (buffered > 0) write(buffer, buffered)
}
