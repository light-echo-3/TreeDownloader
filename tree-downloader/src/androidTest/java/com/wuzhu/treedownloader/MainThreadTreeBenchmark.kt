package com.wuzhu.treedownloader

import android.app.Activity
import android.content.Intent
import android.graphics.Color
import android.os.Handler
import android.os.HandlerThread
import android.util.Log
import android.view.Choreographer
import android.view.FrameMetrics
import android.view.WindowManager
import androidx.test.ext.junit.runners.AndroidJUnit4
import androidx.test.filters.SdkSuppress
import androidx.test.platform.app.InstrumentationRegistry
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
        try {
            inst.runOnMainSync {
                activity.window.addFlags(WindowManager.LayoutParams.FLAG_KEEP_SCREEN_ON)
                activity.window.addOnFrameMetricsAvailableListener(listener, Handler(frameThread.looper))
            }
            // Keep path construction and cleanup out of the timed addTask loop.
            val paths = List(8192) { File(activity.cacheDir, "tree-bench/file-$it").path }
            fun measure(width: Int, round: Int) {
                val done = CountDownLatch(1)
                val intervals = mutableListOf<Long>()
                var root: DownloadGroup? = null
                var startFrame = 0L
                var gap = 0L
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
                                if (index == 24) {
                                    startFrame = time
                                    build = measureNanoTime {
                                        val group = DownloadGroup("bench")
                                        root = group
                                        for (i in 0 until width) group.addTask("https://example.invalid/file", paths[i])
                                    }
                                }
                                if (index == 25) {
                                    gap = time - startFrame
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
                    var render: Render
                    do {
                        render = renders.poll((deadline - System.nanoTime()).coerceAtLeast(0), TimeUnit.NANOSECONDS)
                            ?: error("No FrameMetrics for vsync $startFrame")
                    } while (render.vsync != startFrame)
                    val period = intervals.sorted()[intervals.size / 2]
                    val missed = (gap.toDouble() / period).roundToInt() - 1
                    Log.i("TreeFrameBench", "round=$round width=$width buildMs=${build / 1e6} " +
                        "frameMs=${render.duration / 1e6} deadlineMs=${render.deadline / 1e6} " +
                        "gapMs=${gap / 1e6} periodMs=${period / 1e6} skipped=${missed.coerceAtLeast(0)}")
                } finally {
                    root?.destroy()
                }
            }
            measure(1024, -1)
            val widths = listOf(1024, 4096, 8192)
            repeat(6) { round ->
                measure(0, round)
                for (offset in widths.indices) measure(widths[(round + offset) % widths.size], round)
            }
        } finally {
            inst.runOnMainSync {
                activity.window.removeOnFrameMetricsAvailableListener(listener)
                activity.finish()
            }
            frameThread.quitSafely()
        }
    }
}
