package com.wuzhu.treedownloader

import kotlinx.coroutines.CoroutineStart
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.launch
import kotlinx.coroutines.ensureActive
import kotlinx.coroutines.suspendCancellableCoroutine
import okhttp3.Call
import okhttp3.OkHttpClient
import okhttp3.Response
import java.util.concurrent.TimeUnit
import kotlin.coroutines.resume
import kotlin.coroutines.resumeWithException

internal val defaultDownloadClient by lazy {
    OkHttpClient.Builder().connectTimeout(15, TimeUnit.SECONDS).build()
}

/** 调用方在 IO 线程执行，并持有根组的请求许可，直到响应关闭。 */
internal suspend fun <T> Call.executeCancellable(consume: suspend (Response) -> T): T = coroutineScope {
    suspendCancellableCoroutine { continuation ->
        continuation.invokeOnCancellation { cancel() }
        launch(start = CoroutineStart.UNDISPATCHED) {
            try {
                ensureActive()
                val value = execute().use { response ->
                    try {
                        consume(response)
                    } catch (e: Exception) {
                        cancel()
                        throw e
                    }
                }
                continuation.resume(value)
            } catch (e: Exception) {
                continuation.resumeWithException(e)
            }
        }
    }
}
