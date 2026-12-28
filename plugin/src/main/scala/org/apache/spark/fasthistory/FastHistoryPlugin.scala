package org.apache.spark.fasthistory

import java.util.{Collections, Map => JMap}

import org.apache.spark.SparkContext
import org.apache.spark.api.plugin.{DriverPlugin, ExecutorPlugin, PluginContext, SparkPlugin}
import org.apache.spark.internal.Logging

/**
 * Writes the files of the fast history server while an application runs. To use it, set
 * `spark.plugins` to this class and `spark.fasthistory.dir` to the folder for the files.
 */
class FastHistoryPlugin extends SparkPlugin {
  override def driverPlugin(): DriverPlugin = new FastHistoryDriver
  override def executorPlugin(): ExecutorPlugin = null
}

/** Whatever goes wrong here is logged, and the application goes on without a history file. */
private class FastHistoryDriver extends DriverPlugin with Logging {
  private var listener: Option[EventForwarder] = None

  override def init(sc: SparkContext, context: PluginContext): JMap[String, String] = {
    try {
      sc.conf.getOption(FastHistory.Dir) match {
        case Some(dir) =>
          val forwarder = new EventForwarder(sc, dir)
          // A queue of its own, so that it doesn't hold up others. Events from before the start of
          // the queues are kept by Spark until then.
          sc.listenerBus.addToQueue(forwarder, FastHistory.Queue)
          listener = Some(forwarder)
        case None => logWarning(s"No history file is written, because ${FastHistory.Dir} is not set.")
      }
    } catch {
      case error: Throwable => logWarning("No history file is written.", error)
    }
    Collections.emptyMap()
  }

  /** Spark calls this just before it stops the queues, when the application's end is in them. */
  override def shutdown(): Unit = listener.foreach(_.stop())
}

private object FastHistory {
  val Dir = "spark.fasthistory.dir"
  /** A program to use in place of the one in the jar, for other platforms. */
  val Writer = "spark.fasthistory.writer"
  val StopTimeout = "spark.fasthistory.stopTimeout"
  val Queue = "fasthistory"
  /** Settings of ours that the program reads. They are in its command line, so none may be a secret. */
  private val ForProgram = Set("spark.fasthistory.saveSeconds", "spark.fasthistory.memory")
  /** Limits of the UI, such as `spark.ui.retainedJobs` and `spark.sql.ui.retainedExecutions`. */
  private val Limit = """spark\.(.+\.)?ui\.(dagGraph\.)?retained\w+""".r

  def isForProgram(key: String): Boolean = ForProgram(key) || Limit.matches(key)
}
