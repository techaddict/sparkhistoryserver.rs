package org.apache.spark.fasthistory

import java.io.IOException
import java.net.URI
import java.util.concurrent.{ArrayBlockingQueue, TimeUnit}

import scala.util.control.NonFatal

import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.CommonConfigurationKeysPublic.{SERVICE_SHUTDOWN_TIMEOUT, SERVICE_SHUTDOWN_TIMEOUT_DEFAULT}

import org.apache.spark.{SparkContext, SparkFirehoseListener}
import org.apache.spark.internal.Logging
import org.apache.spark.internal.config.{EVENT_LOG_COMPRESS, EVENT_LOG_ENABLE_ROLLING}
import org.apache.spark.scheduler.{EventLoggingListener, SparkListenerApplicationEnd, SparkListenerBus, SparkListenerEvent}
import org.apache.spark.util.{ShutdownHookManager, Utils}

/**
 * Passes each event on to Spark's own listener for event logs. So the events have the same form,
 * and the same secrets are hidden, as in an event log. The log goes to our program instead of a file.
 *
 * A disk or a program that doesn't answer can block a thread for good. Spark waits for its own
 * threads at the end of an application, so only a thread of ours touches either.
 */
private class EventForwarder(sc: SparkContext, dir: String) extends SparkFirehoseListener with Logging {
  import EventForwarder._

  /** In milliseconds. */
  private val timeout = {
    val text = sc.conf.get(FastHistory.StopTimeout, s"${DefaultSeconds}s").trim
    val time =
      try Utils.timeStringAsMs(if (text.forall(_.isDigit)) s"${text}s" else text) catch {
        case _: IllegalArgumentException => 0
      }
    if (time > 0) time else {
      logWarning(s"${FastHistory.StopTimeout} is '$text' and not a time such as 10s, so it is ${DefaultSeconds}s.")
      TimeUnit.SECONDS.toMillis(DefaultSeconds)
    }
  }

  /** Events for our thread, and `None` after the last. When it is full, Spark's queue fills up. */
  private val events = new ArrayBlockingQueue[Option[SparkListenerEvent]](1000)
  @volatile private var process: Option[WriterProcess] = None
  /** Whether nobody takes events any more. */
  @volatile private var over = false
  // What Spark's thread is doing.
  @volatile private var started = false
  @volatile private var passing = false
  @volatile private var ended = false

  private val worker = new Thread("fast-history-events") {
    override def run(): Unit = try write() catch {
      // Also errors such as a missing method in a Spark version that we don't know.
      case error: Throwable if !over =>
        val problem = if (process.isEmpty) "No history file is written." else "The history file is not complete."
        logWarning(problem, error)
      case _: Throwable => // `stop` has told
    } finally {
      over = true
      events.clear() // they can be large, and the application can go on for long
      process.filter(_.isAlive).foreach(_.kill())
    }
  }
  worker.setDaemon(true)

  /** Spark's thread calls this. An error that got out of here could stop the application. */
  override def onEvent(event: SparkListenerEvent): Unit = {
    passing = true
    try {
      if (!started && !over) {
        started = true
        worker.start()
      }
      pass(Some(event), left = 1)
      if (event.isInstanceOf[SparkListenerApplicationEnd]) ended = true
    } catch {
      case error: Throwable =>
        // The first of all, as memory can also be missing for the rest.
        over = true
        try {
          giveUp()
          logWarning("The history file is not complete.", error)
        } catch {
          case _: Throwable => // the application matters more than this message
        }
    } finally {
      passing = false
    }
  }

  /** Waits for room, but not when nobody makes any. Returns whether there was some in time. */
  private def pass(event: Option[SparkListenerEvent], left: => Long): Boolean = {
    var passed = false
    while (!passed && !over && left > 0) {
      passed = events.offer(event, PollMillis, TimeUnit.MILLISECONDS)
    }
    passed
  }

  /** Our thread: writes all events, and waits until the program is done with them. */
  private def write(): Unit = {
    // The application has its ID by the time of the first event.
    var event = events.take()
    val writer = startProgram()
    val logger = startLogger(writer)
    logInfo(s"Writing the history file in ${writer.folder}")
    var failed = false
    while (event.isDefined && writer.isAlive && !over) {
      try Dispatcher.send(logger, event.get) catch {
        case NonFatal(error) =>
          if (!failed) logWarning("At least one event is missing in the history file.", error)
          failed = true
      }
      event = events.take()
    }
    if (event.isEmpty && writer.isAlive) {
      try logger.stop() catch {
        case _: IOException => // the program has just ended, which `finish` finds too
      }
    }
    val done = writer.finish(sc.listenerBus.metrics.metricRegistry
      .counter(s"queue.${FastHistory.Queue}.numDroppedEvents").getCount)
    if (done && event.isEmpty) {
      logInfo(s"Wrote the history file in ${writer.folder}")
    } else if (!over) {
      logWarning(s"The history file in ${writer.folder} is not complete.")
    }
  }

  private def startProgram(): WriterProcess = {
    val name = Utils.nameForAppAndAttempt(sc.applicationId, sc.applicationAttemptId)
    val writer = WriterProcess.start(sc.conf, dir, name)
    process = Some(writer)
    writer
  }

  private def startLogger(writer: WriterProcess): EventLoggingListener = {
    val conf = sc.conf.clone().set(EVENT_LOG_ENABLE_ROLLING, false).set(EVENT_LOG_COMPRESS, false)
    val hadoopConf = new Configuration(sc.hadoopConfiguration)
    hadoopConf.setClassLoader(getClass.getClassLoader)
    hadoopConf.setClass("fs.fasthistory.impl", classOf[PipeFileSystem], classOf[PipeFileSystem])
    hadoopConf.setBoolean("fs.fasthistory.impl.disable.cache", true)
    PipeFileSystem.output.set(writer.input)
    try {
      val logger = new EventLoggingListener(
        sc.applicationId, sc.applicationAttemptId, new URI("fasthistory:/"), conf, hadoopConf)
      logger.start()
      logger
    } finally {
      PipeFileSystem.output.remove()
    }
  }

  /** Waits for the end of the history file, but in all not longer than the timeout. */
  def stop(): Unit = {
    val start = System.nanoTime()
    val limit = if (ShutdownHookManager.inShutdown()) math.min(timeout, shutdownLimit) else timeout
    def left: Long = TimeUnit.MILLISECONDS.toNanos(limit) - (System.nanoTime() - start)
    // An interrupted thread can't wait, and the rest of the file would be missing.
    var interrupted = Thread.interrupted()
    try {
      if (waitForEvents(left) && pass(None, left)) {
        // 0 would be without a limit.
        worker.join(math.max(TimeUnit.NANOSECONDS.toMillis(left), 1))
      }
    } catch {
      case _: InterruptedException => interrupted = true
    } finally {
      if (started && !over) {
        val reason = if (interrupted) "the wait was interrupted" else s"it took longer than ${limit / 1000.0} s"
        process match {
          case Some(writer) if writer.hasAll =>
            // It can still end well without us.
            logWarning(s"The history file in ${writer.folder} is still being written, but $reason.")
          case _ =>
            logWarning(s"The history file in $dir is not complete, because $reason.")
            giveUp()
        }
      }
      over = true
      if (interrupted) Thread.currentThread().interrupt()
    }
  }

  /**
   * When the driver ends without `spark.stop()`, Spark stops in a hook that Hadoop interrupts after
   * some time. Then the rest of `stop` would be missing, such as the end of Spark's own event log.
   */
  private def shutdownLimit: Long =
    // Hadoop doesn't read the settings of the application for this.
    new Configuration().getTimeDuration(
      SERVICE_SHUTDOWN_TIMEOUT, SERVICE_SHUTDOWN_TIMEOUT_DEFAULT, TimeUnit.SECONDS) * 1000 / 2

  /** Waits until Spark's thread has passed on the last event. */
  private def waitForEvents(left: => Long): Boolean = {
    val waiting = sc.listenerBus.metrics.metricRegistry.getGauges.get(s"queue.${FastHistory.Queue}.size")
    while (!over && waiting.getValue != 0 && left > 0) {
      Thread.sleep(PollMillis)
    }
    // An event that has just left the queue isn't here yet. The application's end is the last one that
    // matters. Spark may have dropped it, so this doesn't wait for long.
    val limit = System.nanoTime() + TimeUnit.SECONDS.toNanos(1)
    while (!over && started && !ended && (passing || System.nanoTime() < limit) && left > 0) {
      Thread.sleep(PollMillis)
    }
    started && !passing && left > 0
  }

  /** Frees Spark's thread, and ours if possible. */
  private def giveUp(): Unit = {
    over = true
    process.foreach(_.kill())
    worker.interrupt()
  }
}

private object EventForwarder {
  private val DefaultSeconds = 15L
  private val PollMillis = 10L

  /** Calls the method of a listener that belongs to an event. */
  private object Dispatcher extends SparkListenerBus {
    def send(listener: EventLoggingListener, event: SparkListenerEvent): Unit =
      doPostEvent(listener, event)
  }
}
