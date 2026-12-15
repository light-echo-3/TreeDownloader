package com.wuzhu.treedownloader

import android.app.Activity
import android.content.Intent
import android.graphics.Color
import android.os.Handler
import android.os.Looper
import android.os.HandlerThread
import android.util.Log
import android.view.Choreographer
import android.view.FrameMetrics
import android.view.WindowManager
import androidx.test.ext.junit.runners.AndroidJUnit4
import androidx.test.filters.SdkSuppress
import androidx.test.platform.app.InstrumentationRegistry
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.cancel
import kotlinx.coroutines.launch
import org.junit.Assert.assertEquals
import org.junit.Assert.assertTrue
import org.junit.Assume.assumeTrue
import org.junit.Test
import org.junit.runner.RunWith
import java.io.File
import java.util.concurrent.CountDownLatch
import java.util.concurrent.LinkedBlockingQueue
import java.util.concurrent.TimeUnit
import kotlin.math.roundToInt
import kotlin.system.measureNanoTime

class TreeFrameTestActivity : Activity()

@RunWith(AndroidJUnit4::class)
@SdkSuppress(minSdkVersion = 31)
class MainThreadTreeBenchmark {
    private data class Render(val vsync: Long, val duration: Long, val deadline: Long)

    @Test fun measureTreeBuildDuringAnimation() {
        assumeTrue(InstrumentationRegistry.getArguments().getString("treeFrameBench") == "1")
        val inst = InstrumentationRegistry.getInstrumentation()
        val intent = Intent(inst.context, TreeFrameTestActivity::class.java)
            .addFlags(Intent.FLAG_ACTIVITY_NEW_TASK)
        val activity = inst.startActivitySync(intent)
        val frameThread = HandlerThread("tree-frame-metrics").apply { start() }
        val renders = LinkedBlockingQueue<Render>()
        val listener = android.view.Window.OnFrameMetricsAvailableListener { _, frame, _ ->
            renders.offer(Render(frame.getMetric(FrameMetrics.VSYNC_TIMESTAMP),
                frame.getMetric(FrameMetrics.TOTAL_DURATION), frame.getMetric(FrameMetrics.DEADLINE)))
        }
        val scope = CoroutineScope(Dispatchers.Main.immediate)
        try {
            inst.runOnMainSync {
                activity.window.addFlags(WindowManager.LayoutParams.FLAG_KEEP_SCREEN_ON)
                activity.window.addOnFrameMetricsAvailableListener(listener, Handler(frameThread.looper))
            }
            // Keep path construction and cleanup out of the timed addTask loop.
            val paths = List(8192) { File(activity.cacheDir, "tree-bench/file-$it").path }
            fun measure(width: Int, round: Int, background: Boolean) {
                val done = CountDownLatch(1)
                val intervals = mutableListOf<Long>()
                var root: DownloadGroup? = null
                val frameTimes = mutableListOf<Long>()
                var finished = false
                var build = 0L
                var error: Throwable? = null
                renders.clear()
                inst.runOnMainSync {
                    val choreographer = Choreographer.getInstance()
                    choreographer.postFrameCallback(object : Choreographer.FrameCallback {
                        var previous = 0L
                        var index = 0
                        override fun doFrame(time: Long) {
                            try {
                                activity.window.decorView.setBackgroundColor(
                                    if (index % 2 == 0) Color.DKGRAY else Color.GRAY)
                                if (index in 4..23) intervals.add(time - previous)
                                if (index >= 24) frameTimes.add(time)
                                if (index == 24) {
                                    scope.launch {
                                        try {
                                            check(Looper.myLooper() == Looper.getMainLooper())
                                            build = measureNanoTime {
                                                val group = DownloadGroup("bench")
                                                root = group
                                                val populate: DownloadGroup.() -> Unit = {
                                                    check((Looper.myLooper() != Looper.getMainLooper()) == background)
                                                    for (i in 0 until width) addTask("https://example.invalid/file", paths[i])
                                                }
                                                if (background) group.buildTree(populate) else group.populate()
                                            }
                                            check(Looper.myLooper() == Looper.getMainLooper())
                                        } catch (t: Throwable) {
                                            error = t
                                        } finally {
                                            finished = true
                                        }
                                    }
                                } else if (index > 24 && finished) {
                                    done.countDown()
                                    return
                                }
                                previous = time
                                index++
                                choreographer.postFrameCallback(this)
                            } catch (t: Throwable) {
                                error = t
                                done.countDown()
                            }
                        }
                    })
                }
                try {
                    assertTrue("animation stalled", done.await(30, TimeUnit.SECONDS))
                    error?.let { throw it }
                    assertEquals(width, root!!.children.size)
                    val deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5)
                    val frames = mutableListOf<Render>()
                    // The last callback marks the end. Its render fences delivery of earlier metrics.
                    while (true) {
                        val render = renders.poll((deadline - System.nanoTime()).coerceAtLeast(0), TimeUnit.NANOSECONDS)
                            ?: error("Missing end-of-build frame metrics")
                        if (render.vsync >= frameTimes.last()) break
                        if (render.vsync >= frameTimes.first()) frames.add(render)
                    }
                    val period = intervals.sorted()[intervals.size / 2]
                    val gaps = frameTimes.zipWithNext { a, b -> b - a }
                    val missed = gaps.sumOf { ((it.toDouble() / period).roundToInt() - 1).coerceAtLeast(0) }
                    assertTrue(frames.isNotEmpty())
                    val mode = if (background) "buildTree" else "sync"
                    Log.i("TreeFrameBench", "round=$round width=$width mode=$mode buildMs=${build / 1e6} " +
                        "maxGapMs=${gaps.max() / 1e6} periodMs=${period / 1e6} skipped=$missed " +
                        "late=${frames.count { it.duration > it.deadline }} frames=${frames.size} expected=${gaps.size}")
                } finally {
                    root?.destroy()
                }
            }
            measure(1024, -1, false)
            measure(1024, -1, true)
            val widths = listOf(1024, 4096, 8192)
            repeat(6) { round ->
                for (width in listOf(0) + widths.indices.map { widths[(round + it) % widths.size] }) {
                    measure(width, round, round % 2 == 0)
                    measure(width, round, round % 2 != 0)
                }
            }
        } finally {
            inst.runOnMainSync {
                activity.window.removeOnFrameMetricsAvailableListener(listener)
                activity.finish()
            }
            scope.cancel()
            frameThread.quitSafely()
        }
    }
}
