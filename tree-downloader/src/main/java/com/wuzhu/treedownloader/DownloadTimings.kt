package com.wuzhu.treedownloader

import java.util.concurrent.atomic.AtomicLong
import java.util.logging.Logger

/** 每次执行独享。各项 I/O 累计耗时与准备、传输和收尾阶段重叠。 */
internal class DownloadTimings {
    private val started = System.nanoTime()
    val probe = Timer()
    val prepare = Timer()
    val transfer = Timer()
    val responseRead = Timer()
    val write = Timer()
    val crc32 = Timer()
    val dataSync = Timer()
    val checkpointSave = Timer()
    val finalFlushWait = Timer()
    val verify = Timer()
    val publish = Timer()
    var md5ReadNanos = 0L
    var md5ComputeNanos = 0L

    class Timer {
        private val nanos = AtomicLong()
        private val calls = AtomicLong()
        val count get() = calls.get()
        val elapsed get() = nanos.get()

        fun add(duration: Long) {
            nanos.addAndGet(duration)
            calls.incrementAndGet()
        }
    }

    fun log(file: String, completed: Boolean) {
        val total = System.nanoTime() - started
        fun ms(nanos: Long) = nanos / 1000 / 1000.0
        Logger.getLogger("TreeDownloader").info(
            "Timing file=$file completed=$completed totalMs=${ms(total)}" +
                " probeMs=${ms(probe.elapsed)} prepareMs=${ms(prepare.elapsed)} transferMs=${ms(transfer.elapsed)}" +
                " responseReadMs=${ms(responseRead.elapsed)}" +
                " writeMs=${ms(write.elapsed)} writes=${write.count} crc32Ms=${ms(crc32.elapsed)}" +
                " dataSyncMs=${ms(dataSync.elapsed)} syncs=${dataSync.count}" +
                " checkpointSaveMs=${ms(checkpointSave.elapsed)} saves=${checkpointSave.count}" +
                " finalFlushWaitMs=${ms(finalFlushWait.elapsed)} verifyMs=${ms(verify.elapsed)}" +
                " md5ReadMs=${ms(md5ReadNanos)} md5ComputeMs=${ms(md5ComputeNanos)} publishMs=${ms(publish.elapsed)}"
        )
    }
}

internal inline fun <T> DownloadTimings.Timer?.measure(block: () -> T): T {
    if (this == null) return block()
    val start = System.nanoTime()
    try {
        return block()
    } finally {
        add(System.nanoTime() - start)
    }
}
