package org.apache.spark.fasthistory

import java.io.{ByteArrayInputStream, InputStream, IOException, RandomAccessFile, SequenceInputStream}
import java.nio.channels.{Channels, FileChannel}
import java.nio.file.{Files, NoSuchFileException, Path}
import java.nio.file.attribute.FileTime
import java.util.concurrent.{CompletableFuture, CountDownLatch, ExecutionException, FutureTask, TimeUnit}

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
  /** Uploads what nobody needs at the end. */
  private var merger: Option[Thread] = None
  /** Whether all of the file is there. */
  private val result = new CompletableFuture[Boolean]
  @volatile private var over = false
  @volatile private var readable = false

  setDaemon(true)

  override def run(): Unit = {
    try {
      var next = System.nanoTime()
      while (!ended.await(PollMillis, TimeUnit.MILLISECONDS)) {
        if (System.nanoTime() - next >= 0) {
          // The first contact can take long, and doesn't come again.
          val ready = prepared || tryTo(())
          val start = System.nanoTime()
          val saved = ready && tryTo {
            save()
            // Also when there is nothing new, as the last time can have failed.
            merge()
          }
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

  /** Whether all that the program wrote is there, although not yet as one file. */
  def isReadable: Boolean = readable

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
            putPart(local.resolve(Part), uploaded, end)
            parts :+= ((uploaded, 0))
            uploaded = end
          }
          put(Index, input)
        } finally {
          input.close()
        }
        lastSave = Some(time)
      }
    } catch {
      case _: NoSuchFileException => // not saved yet, or complete by now
    }
  }

  /** Who has the old index finds the same bytes in the longer part. */
  private def merge(): Unit = {
    val level = parts.lastOption.fold(0)(_._2)
    // There are more when it failed before.
    val (others, last) = parts.splitAt(parts.lastIndexWhere(_._2 != level) + 1)
    if (last.size >= MergeParts && putMerged(last.head._1, uploaded)) {
      parts = others :+ ((last.head._1, level + 1))
      last.tail.foreach { case (start, _) => delete(partName(start)) }
      merge()
    }
  }

  /**
   * Returns whether it is there. The end doesn't wait for it, so this has a thread of its own: one that
   * waits for an answer of S3 can't be interrupted.
   */
  private def putMerged(start: Long, end: Long): Boolean = {
    val work = new FutureTask[Unit](() => putPart(local.resolve(Part), start, end))
    val thread = new Thread(work, "fast-history-merge")
    thread.setDaemon(true)
    thread.start()
    merger = Some(thread)
    // Read before the interrupt, after which an upload can end without all of its bytes.
    var done = false
    try {
      while (!work.isDone && !ended.await(PollMillis / 20, TimeUnit.MILLISECONDS)) {}
      done = work.isDone
    } finally {
      if (!done) thread.interrupt() // helps when it still sends something
    }
    try done && { work.get(); true } catch {
      case error: ExecutionException => throw error.getCause
    }
  }

  private def finishAll(): Unit = {
    val done = local.resolve(Done)
    if (Files.exists(done)) {
      // Also when the program ended before the application. It has written what it had.
      if (uploaded > 0 && !readable) putRest(done)
      val input = Files.newInputStream(done)
      try put(Done, input) finally input.close()
      result.complete(true)
      delete(Index)
      merger.foreach(_.join(PollMillis)) // else it could still make one
      try deleteParts() catch {
        case NonFatal(error) => logInfo(s"Could not delete all parts in $target.", error)
      }
    } else {
      save()
    }
  }

  /**
   * Makes the parts as good as the whole file, for which there can be too little time. They have all but
   * its last blocks and its index, and with its first bytes that is an `index.shs`.
   */
  private def putRest(done: Path): Unit = {
    val file = new RandomAccessFile(done.toFile, "r")
    val index = try {
      // At the end: the length of the index, its checksum, and what a history file starts with.
      val end = file.length - TrailerBytes
      file.seek(end)
      end - Integer.toUnsignedLong(Integer.reverseBytes(file.readInt()))
    } finally {
      file.close()
    }
    if (index > uploaded) {
      putPart(done, uploaded, index)
      parts :+= ((uploaded, 0))
      uploaded = index
    }
    val input = Files.newInputStream(done)
    try {
      val header = input.readNBytes(HeaderBytes)
      input.skipNBytes(index - HeaderBytes)
      put(Index, new SequenceInputStream(new ByteArrayInputStream(header), input))
    } finally {
      input.close()
    }
    readable = true
  }

  private def putPart(file: Path, start: Long, end: Long): Unit = {
    val channel = FileChannel.open(file)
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
        else if (renames) {
          // Hadoop refuses this to a thread that is interrupted, as at the end.
          val interrupted = Thread.interrupted()
          IOUtils.closeStream(output)
          delete(to.getName)
          if (interrupted) Thread.currentThread().interrupt()
        }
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
  // Of `app.shs`, see `container.rs`.
  private val HeaderBytes = 6
  private val TrailerBytes = 12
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
