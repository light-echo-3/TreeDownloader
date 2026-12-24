package com.wuzhu.treedownloader.utils

import com.wuzhu.treedownloader.DownloadTimings
import okio.ByteString
import kotlinx.coroutines.Job
import kotlinx.coroutines.ensureActive
import java.io.File
import java.io.FileInputStream
import java.security.MessageDigest
import java.util.Locale
import java.util.logging.Logger

object MD5Utils {
    private val logger = Logger.getLogger("TreeDownloader")

    @JvmOverloads
    fun calculateMD5(file: File, job: Job? = null): String = digest(file, job).hex()

    internal fun digest(file: File, job: Job?, timings: DownloadTimings? = null): ByteString {
        val digest = MessageDigest.getInstance("MD5")
        var computeNanos = 0L
        var readNanos = 0L
        FileInputStream(file).use { input ->
            val buffer = ByteArray(256 * 1024)
            while (true) {
                job?.ensureActive()
                val readStart = if (timings != null) System.nanoTime() else 0L
                val read = input.read(buffer)
                val start = System.nanoTime()
                if (timings != null) readNanos += start - readStart
                if (read < 0) break
                digest.update(buffer, 0, read)
                computeNanos += System.nanoTime() - start
            }
        }
        val start = System.nanoTime()
        val md5sum = digest.digest()
        computeNanos += System.nanoTime() - start
        timings?.md5ReadNanos = readNanos
        timings?.md5ComputeNanos = computeNanos
        val millis = String.format(Locale.US, "%.3f", computeNanos / 1_000_000.0)
        logger.info("MD5 file=${file.name} bytes=${file.length()} md5ComputeMs=$millis")
        return ByteString.of(*md5sum)
    }
}
