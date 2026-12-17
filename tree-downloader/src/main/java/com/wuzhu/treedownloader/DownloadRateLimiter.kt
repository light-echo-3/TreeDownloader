package com.wuzhu.treedownloader

import kotlinx.coroutines.delay
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock

/** 整棵下载树中读取文件内容的协程共用一个限速时钟。 */
internal class DownloadRateLimiter(private val bytesPerSecond: Long) {
    val bufferSize = (bytesPerSecond / 10).coerceIn(1L, DEFAULT_BUFFER_SIZE.toLong()).toInt()
    private val mutex = Mutex()
    private var chargedThrough = System.nanoTime()

    suspend fun acquire(bytes: Int) {
        if (bytes == 0) return
        mutex.withLock {
            val now = System.nanoTime()
            // 延迟或空闲后最多保留 10 毫秒的额度，以补偿调度抖动。
            val credit = (now - chargedThrough).coerceAtMost(10_000_000L)
            val cost = (bytes * 1_000_000_000L - 1) / bytesPerSecond + 1
            val waitNanos = cost - credit
            if (waitNanos > 0) delay((waitNanos + 999_999L) / 1_000_000L)
            // 读取协程被取消时会释放互斥锁，不会占用后续协程的额度。
            chargedThrough = now + waitNanos
        }
    }
}
