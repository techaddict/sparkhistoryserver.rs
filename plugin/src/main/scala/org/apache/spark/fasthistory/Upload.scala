package org.apache.spark.fasthistory

import java.io.{InputStream, IOException}
import java.nio.channels.{Channels, FileChannel}
import java.nio.file.{Files, NoSuchFileException, Path}
import java.nio.file.attribute.FileTime
import java.util.concurrent.{CompletableFuture, CountDownLatch, TimeUnit}

import scala.util.control.NonFatal

import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.{CommonPathCapabilities, FileContext, FileSystem, Options, Path => HPath, StreamCapabilities, UnsupportedFileSystemException}
import org.apache.hadoop.fs.permission.FsPermission
import org.apache.hadoop.io.IOUtils
import org.apache.hadoop.util.ReflectionUtils

import org.apache.spark.internal.Logging

/**
 * Copies the history file from the driver's disk to `target`, with the access to storage that the
 * application has. Most storage can't add to a file, so what is new since the last time becomes a
 * new file, whose name says where it starts. Ten of them become one, and later ten of those.
 * In the end there is one file with everything.
 *
 * Storage that doesn't answer must not hold up the events, so this is a thread of its own.
 */
private class Upload(val local: Path, target: HPath, hadoopConf: Configuration)
  extends Thread("fast-history-upload") with Logging {
  import Upload._

  private val conf = new Configuration(hadoopConf)
  // What the application has set for itself can be for one bucket only, and that counts more.
  for (start <- Seq("fs.s3a.", s"fs.s3a.bucket.${target.toUri.getAuthority}."); (name, value) <- S3Settings) {
    conf.set(start + name, value)
  }
  private lazy val fs = {
    val fs = open()
    opened = true
    fs
  }
  // Object stores show a file when it is complete, and take long to rename one. Others are the
  // opposite in both, and can add to files.
  private lazy val renames = fs.hasPathCapability(target, CommonPathCapabilities.FS_APPEND)
  private lazy val files = FileContext.getFileContext(fs.getUri, conf)

  /** Where each part starts, and how often it was made from others. */
  private var parts = Vector.empty[(Long, Int)]
  private var uploaded = 0L
  private var lastSave: Option[FileTime] = None
  private var opened = false
  private var prepared = false
  private var failed = false
  /** When the program has ended. */
  private val ended = new CountDownLatch(1)
  /** Whether all of the file is there. */
  private val result = new CompletableFuture[Boolean]
  @volatile private var over = false

  setDaemon(true)

  override def run(): Unit = {
    try {
      var next = System.nanoTime()
      while (!ended.await(PollMillis, TimeUnit.MILLISECONDS)) {
        if (System.nanoTime() - next >= 0) {
          // The first contact can take long, and doesn't come again.
          val ready = prepared || tryTo(())
          val start = System.nanoTime()
          val saved = ready && tryTo(save())
          val end = System.nanoTime()
          // At most this part of the time, so that a large application is saved less often.
          next = end + (if (saved) (end - start) * SaveShare else RetryNanos)
        }
      }
      // The application waits for this, so not when the storage never worked.
      while (!tryTo(finishAll()) && prepared) Thread.sleep(PollMillis)
    } catch {
      case _: Throwable if over => // the driver's log says it already
      case error: Throwable =>
        val problem = if (prepared) "The history file is not complete" else "No history file is written"
        logWarning(s"$problem in $target.", error)
    } finally {
      result.complete(false)
      Thread.interrupted() // else this could not even close what is open
      try if (opened) fs.close() catch {
        case NonFatal(_) => // all that matters is there or not by now
      }
    }
  }

  /**
   * One of our own. The application can close all that are in Hadoop's cache, and those of
   * `newInstance` are in it too. Hadoop also closes them at the end of the driver, and would wait for
   * storage that is away.
   */
  private def open(): FileSystem = {
    val (uri, default) = (target.toUri, FileSystem.getDefaultUri(conf))
    val fs = ReflectionUtils.newInstance(FileSystem.getFileSystemClass(uri.getScheme, conf), conf)
    try {
      // As for all paths, the default can have the host that this one lacks.
      fs.initialize(if (uri.getAuthority == null && uri.getScheme == default.getScheme) default else uri, conf)
      fs
    } catch {
      case error: Throwable =>
        IOUtils.closeStream(fs)
        throw error
    }
  }

  /** Storage can be away for a while, so this says it once and lets the caller try again. */
  private def tryTo(work: => Unit): Boolean = {
    try {
      if (!prepared) prepare()
      prepared = true
      work
      failed = false
    } catch {
      case NonFatal(error) if !over && (prepared || canPass(error)) =>
        if (!failed) logWarning(s"Could not write in $target, will try again.", error)
        failed = true
    }
    !failed
  }

  /** Whether the first contact can still work later. */
  private def canPass(error: Throwable): Boolean =
    error.isInstanceOf[IOException] && !error.isInstanceOf[UnsupportedFileSystemException]

  private def prepare(): Unit = {
    // As on a disk. Else the first application would make a folder that others can't write in, or one
    // with a mistake in its name. Object stores have no folders.
    val base = target.getParent
    require(!renames || fs.exists(base) && fs.getFileStatus(base).isDirectory, Folders.missing(base.toString))
    for (name <- Seq(Done, Index)) {
      require(!fs.exists(new HPath(target, name)), s"$target already has a history file")
    }
    // As Spark does for event logs, whatever the umask is.
    FileSystem.mkdirs(fs, target, new FsPermission("770"))
    // Of a driver that was killed before it had an index. Ours would not fit to them.
    deleteParts()
  }

  private def deleteParts(): Unit =
    fs.listStatus(target).map(_.getPath).filter(_.getName.startsWith(PartStart)).foreach(fs.delete(_, false))

  /** The program has ended. Waits for the last upload, and returns whether all of the file is there. */
  def finish(): Boolean = {
    ended.countDown()
    result.get()
  }

  /** Ends this thread, if the storage lets it. */
  def giveUp(): Unit = {
    over = true
    interrupt()
  }

  /** Copies what the program has saved since the last time. */
  private def save(): Unit = {
    try {
      val index = local.resolve(Index)
      val time = Files.getLastModifiedTime(index)
      if (!lastSave.contains(time)) {
        // The program replaces this file as a whole, so what is open stays as it is. What it needs is
        // in the other one before that, and the other one only grows.
        val input = Files.newInputStream(index)
        try {
          val end = Files.size(local.resolve(Part))
          if (end > uploaded) {
            putPart(uploaded, end)
            parts :+= ((uploaded, 0))
            uploaded = end
          }
          put(Index, input)
        } finally {
          input.close()
        }
        lastSave = Some(time)
        merge()
      }
    } catch {
      case _: NoSuchFileException => // not saved yet, or complete by now
    }
  }

  /** Who has the old index finds the same bytes in the longer part. */
  private def merge(): Unit = {
    val last = parts.takeRight(MergeParts)
    if (last.size == MergeParts && last.forall(_._2 == last.head._2)) {
      val (start, level) = last.head
      putPart(start, uploaded)
      parts = parts.dropRight(MergeParts) :+ ((start, level + 1))
      last.tail.foreach { case (start, _) => delete(partName(start)) }
      merge()
    }
  }

  private def finishAll(): Unit = {
    val done = local.resolve(Done)
    if (Files.exists(done)) {
      // Also when the program ended before the application. It has written what it had.
      val input = Files.newInputStream(done)
      try put(Done, input) finally input.close()
      result.complete(true)
      (Index +: parts.map { case (start, _) => partName(start) }).foreach(delete)
    } else {
      save()
    }
  }

  private def putPart(start: Long, end: Long): Unit = {
    val channel = FileChannel.open(local.resolve(Part))
    try {
      channel.position(start)
      put(partName(start), Channels.newInputStream(channel), end - start)
    } finally {
      channel.close()
    }
  }

  private def put(name: String, input: InputStream, size: Long = Long.MaxValue): Unit = {
    val path = fs.makeQualified(new HPath(target, name)) // `files` has no default host
    val to = if (renames) path.suffix(".tmp") else path
    val output = fs.create(to, true)
    try {
      val buffer = new Array[Byte](1 << 16)
      var left = size
      while (left > 0) {
        val read = input.read(buffer, 0, math.min(left, buffer.length).toInt)
        if (read < 0) left = 0 else {
          output.write(buffer, 0, read)
          left -= read
        }
      }
    } catch {
      case error: Throwable =>
        // Closing it would make a file of what is there, which only does no harm before a rename.
        if (output.hasCapability(StreamCapabilities.ABORTABLE_STREAM)) output.abort()
        else if (renames) IOUtils.closeStream(output)
        throw error
    }
    output.close()
    if (renames) {
      fs.setPermission(to, new FsPermission("660"))
      files.rename(to, path, Options.Rename.OVERWRITE)
    }
  }

  /** What stays by mistake does no harm. */
  private def delete(name: String): Unit =
    try fs.delete(new HPath(target, name), false) catch {
      case NonFatal(error) => logInfo(s"Could not delete $name in $target.", error)
    }
}

private object Upload {
  private val Done = "app.shs"
  private val Part = "app.shs.tmp"
  private val Index = "index.shs"
  private val PartStart = "part-"
  private val PollMillis = 1000L
  private val RetryNanos = TimeUnit.SECONDS.toNanos(5)
  private val SaveShare = 20
  private val MergeParts = 10
  private val S3Settings = Seq(
    // This tries again itself. S3A would wait longer each time, and could still wait when the storage is
    // back and the application ends.
    "retry.limit" -> "2",
    // Blocks of a file wait on the disk and not in the driver's memory. The folder is the one where our
    // own files are, as that of S3A may not be there when the application doesn't use it.
    "fast.upload.buffer" -> "disk",
    "buffer.dir" -> System.getProperty("java.io.tmpdir"),
    // Small ones, also for the disk. S3 takes 10,000 for a file, so this is enough for 80 GB.
    "multipart.size" -> "8M",
    "fast.upload.active.blocks" -> "2")

  private def partName(start: Long): String = f"$PartStart$start%016d.shs"
}
