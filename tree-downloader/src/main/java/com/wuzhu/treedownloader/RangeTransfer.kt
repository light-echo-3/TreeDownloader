package com.wuzhu.treedownloader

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
                FileChecksum.matches(checkNotNull(target), null, checksum, coroutineContext.job)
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
        val direct = tree.config.segmentSizeBytes == Long.MAX_VALUE &&
            !temp.exists() && !DownloadSegments.checkpoint(temp).exists()
        val req = base.newBuilder().header("Range", if (direct) "bytes=0-" else "bytes=0-0").build()
        val probeClient = if (saved?.etag != null) {
            conditionalClient(saved.url, "If-None-Match", saved.etag)
        } else client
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
                    if (direct) receiveFirstRange(job, response) else probe(response, saved)
                } catch (_: UnsafeRange) {
                    Probe.Fallback
                }
                400, 412, 416, 501 -> Probe.Fallback
                else -> throw IOException("HTTP ${response.code()}")
            }
        }
    }

    private fun metadata(response: Response, size: Long?, wholeBody: Boolean) = RemoteFile(
        response.request().url().toString(), response.headers("ETag").singleOrNull()?.takeIf(STRONG_ETAG::matches),
        size, FileChecksum.from(response, wholeBody),
    )

    private suspend fun receiveFirstRange(job: Job, response: Response): Probe.Full {
        val match = WHOLE_RANGE.matchEntire(response.headers("Content-Range").singleOrNull().orEmpty()) ?: throw UnsafeRange()
        val size = match.groupValues[2].toLongOrNull() ?: throw UnsafeRange()
        if (size <= 0 || match.groupValues[1].toLongOrNull() != size - 1) throw UnsafeRange()
        val meta = metadata(response, size, true)
        val version = Representation(meta.url, meta.etag ?: throw UnsafeRange(), size)
        val body = rangeBody(response, version, 0, size)
        val plan = DownloadSegments.open(temp, version, checksum = meta.checksum)
        progress(0, size, plan.snapshot())
        writeRange(job, body, plan, plan.segments.single())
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
            DownloadSegments.open(temp, version, tree.config.segmentSizeBytes, probe.checksum, coroutineContext.job)
        }
        progress(plan.downloaded, version.size, plan.snapshot())
        coroutineScope {
            val pending = plan.segments.filter { it.nextOffset < it.endExclusive }
            val rangeClient = conditionalClient(version.url, "If-Range", version.etag)
            val work = pending.iterator()
            repeat(minOf(pending.size, tree.config.maxConcurrentRequests)) {
                launch {
                    while (true) {
                        val segment = synchronized(work) { if (work.hasNext()) work.next() else null } ?: break
                        downloadSegment(plan, segment, rangeClient)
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

    private suspend fun downloadSegment(plan: DownloadSegments, segment: DownloadSegment, rangeClient: OkHttpClient) {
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
            writeRange(job, body, plan, segment)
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

    private suspend fun writeRange(job: Job, body: ResponseBody, plan: DownloadSegments, segment: DownloadSegment) {
        val input = body.byteStream()
        val buffer = ByteArray(tree.rateLimiter?.bufferSize ?: DEFAULT_BUFFER_SIZE)
        var position = segment.nextOffset
        RandomAccessFile(temp, "rw").use { file ->
            file.seek(position)
            while (position < segment.endExclusive) {
                job.ensureActive()
                val count = input.read(buffer, 0, minOf(buffer.size.toLong(), segment.endExclusive - position).toInt())
                if (count < 0) throw EOFException("分块响应提前结束")
                tree.rateLimiter?.acquire(count)
                file.write(buffer, 0, count)
                position += count
                if (position == segment.endExclusive) {
                    if (input.read() != -1) throw UnsafeRange()
                    job.ensureActive()
                }
                plan.checkpointWritten(segment, position, file.fd, buffer, progress)
            }
        }
    }

    // 复用缓存或清除断点前，先校验完整响应的标头。
    private fun fullResponse(response: Response): Pair<ResponseBody, RemoteFile> {
        if (!identity(response) || response.header("Content-Range") != null) throw IOException("无效的完整文件响应")
        val body = response.body() ?: throw IOException("响应体为空")
        return body to metadata(response, body.contentLength().takeIf { it >= 0 }, true)
    }

    private suspend fun writeFull(job: Job, body: ResponseBody, meta: RemoteFile): RemoteFile {
        val total = meta.size
        var written = 0L
        RandomAccessFile(temp, "rw").use { file ->
            job.ensureActive()
            DownloadSegments.discard(temp)
            file.setLength(0)
            progress(0, total, SegmentProgress.Sequential)
            val buffer = ByteArray(tree.rateLimiter?.bufferSize ?: DEFAULT_BUFFER_SIZE)
            val input = body.byteStream()
            var reported = 0L
            var lastReport = System.nanoTime()
            try {
                while (true) {
                    job.ensureActive()
                    val count = input.read(buffer)
                    if (count < 0) break
                    if (total != null && count > total - written) throw IOException("完整响应超过声明长度")
                    tree.rateLimiter?.acquire(count)
                    file.write(buffer, 0, count)
                    written += count
                    val now = System.nanoTime()
                    if (reported == 0L || written - reported >= PROGRESS_BYTES || now - lastReport >= PROGRESS_NANOS) {
                        progress(written, total, SegmentProgress.Sequential)
                        reported = written
                        lastReport = now
                    }
                }
                if (total != null && written != total) throw EOFException("完整响应提前结束")
                file.fd.sync()
            } finally {
                if (written != reported) progress(written, total, SegmentProgress.Sequential)
            }
        }
        return if (total == null) meta.copy(size = written) else meta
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

    private suspend fun <T> withRequestPermit(block: suspend (Job) -> T): T = tree.permits.withPermit {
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
        private const val PROGRESS_NANOS = 100_000_000L
        private val WHOLE_RANGE = Regex("""bytes 0-(\d+)/(\d+)""", RegexOption.IGNORE_CASE)
        private val PROBE_RANGE = Regex("""bytes 0-0/(\d+)""", RegexOption.IGNORE_CASE)
    }
}
