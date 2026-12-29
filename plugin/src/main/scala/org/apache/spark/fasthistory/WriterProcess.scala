package org.apache.spark.fasthistory

import java.io.{BufferedReader, InputStreamReader, IOException, OutputStream}
import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.{Files, Path, Paths}
import java.nio.file.attribute.PosixFilePermissions
import java.util.Locale

import scala.jdk.CollectionConverters._
import scala.util.control.NonFatal

import org.apache.hadoop.fs.{Path => HPath}

import org.apache.spark.SparkConf
import org.apache.spark.internal.Logging

/**
 * Our program, which turns events into a history file. `target` is where that is in the end. When its
 * folder is `temporary`, it only ends after the driver or when it is killed, so that it can delete the
 * files of a driver that was killed itself.
 */
private class WriterProcess(process: Process, val target: String, temporary: Boolean) extends Logging {
  val input: OutputStream = process.getOutputStream
  @volatile private var closed = false

  private val messages = new Thread("fast-history-messages") {
    override def run(): Unit =
      try {
        // Unlike Scala's `Source`, this goes on after bytes that are not UTF-8. The program would
        // wait if nobody read what it says.
        new BufferedReader(new InputStreamReader(process.getErrorStream, UTF_8)).lines()
          .forEach(line => logWarning(s"History file: $line"))
      } catch {
        case NonFatal(_) => // the program has ended
      }
  }
  messages.setDaemon(true)
  messages.start()

  def isAlive: Boolean = process.isAlive

  /** The method of `Process` for this also closes the input, and waits for a thread that is writing to it. */
  def kill(): Unit = process.toHandle.destroyForcibly()

  /** Whether the program got all that it needs to end well. */
  def hasAll: Boolean = closed

  /** Waits until the program is done with its input. Returns whether it got it, and all went well. */
  def finish(dropped: Long): Boolean = {
    try {
      input.write(s"""{"Event":"SparkFastHistoryEnd","Dropped Events":$dropped}\n""".getBytes(UTF_8))
      input.close()
      closed = true
    } catch {
      case _: IOException => // it ended before, and its own message says why
    }
    val well = if (temporary) isComplete else process.waitFor() == 0
    // The driver can end right after this. Not longer, as another process can have the same output.
    messages.join(1000)
    closed && well
  }

  /** What it says about this. A read could wait for other processes, which can have the same output. */
  private def isComplete: Boolean = {
    val output = process.getInputStream
    while (output.available() == 0 && process.isAlive) Thread.sleep(10)
    output.available() > 0 && output.read() == '1'
  }
}

private object Folders {
  /** The folder `dir`, if it is on a disk. */
  def local(dir: String): Option[Path] = {
    val uri = new HPath(dir).toUri
    if (uri.getScheme == null || uri.getScheme == "file") Some(Paths.get(uri.getPath)) else None
  }

  def missing(dir: String): String = s"${FastHistory.Dir} is $dir, which is not a folder"

  /** Makes the folder of one application. */
  def create(base: Path, dir: String, name: String): Path = {
    // Else this would write to the container's own disk when the shared one is missing.
    require(Files.isDirectory(base), missing(dir))
    val folder = base.resolve(name)
    for (file <- Seq("app.shs", "index.shs")) {
      require(!Files.exists(folder.resolve(file)), s"$folder already has a history file")
    }
    Files.createDirectories(folder)
    // As Spark does for event logs, whatever the umask is.
    Files.setPosixFilePermissions(folder, PosixFilePermissions.fromString("rwxrwx---"))
    folder
  }
}

private object WriterProcess {
  /** When the folder is `temporary`, the program deletes its files if the driver is killed. */
  def start(conf: SparkConf, folder: Path, target: String, temporary: Boolean): WriterProcess = {
    val settings = conf.getAll.collect {
      case (key, value) if FastHistory.isForProgram(key) => s"$key=$value"
    }
    val own = conf.getOption(FastHistory.Writer).map(Paths.get(_))
    val program = own.getOrElse(unpack())
    try {
      val command = Seq(program.toString, folder.toString) ++ Option.when(temporary)("--temporary") ++ settings
      val builder = new ProcessBuilder(command.asJava)
      if (!temporary) builder.redirectOutput(ProcessBuilder.Redirect.DISCARD)
      new WriterProcess(startWithRetries(builder), target, temporary)
    } catch {
      case error: IOException if own.isEmpty =>
        throw new IOException(s"could not start $program. If programs can't run in this folder, set " +
          s"java.io.tmpdir to another, or ${FastHistory.Writer} to the path of the program", error)
    } finally {
      // A running program doesn't need its file.
      if (own.isEmpty) program.toFile.delete()
    }
  }

  /**
   * When another thread of the driver starts a process while we write our file, that process has the
   * file open for a moment, and Linux doesn't run a file that is open for writing.
   */
  private def startWithRetries(builder: ProcessBuilder, left: Int = 40): Process =
    try builder.start() catch {
      case error: IOException if left > 0 && isBusy(error) =>
        Thread.sleep(50)
        startWithRetries(builder, left - 1)
    }

  /** Java has the number of the error only in its text, in one form or the other. */
  private def isBusy(error: IOException): Boolean =
    String.valueOf(error.getMessage).matches("(?s).*error[=:] ?26\\b.*")

  private def unpack(): Path = {
    val system = System.getProperty("os.name").toLowerCase(Locale.ROOT)
    val machine = System.getProperty("os.arch") match {
      case "amd64" => "x86_64"
      case other => other
    }
    val name = s"/fasthistory/shs-writer-$system-$machine"
    val program = getClass.getResourceAsStream(name)
    require(program != null,
      s"the plugin has no program for $system on $machine, so set ${FastHistory.Writer} to one")
    try {
      // Only we can change this file, so it is not replaced by a copy with other permissions.
      val file = Files.createTempFile("shs-writer", "")
      try {
        val output = Files.newOutputStream(file)
        try program.transferTo(output) finally output.close()
        file.toFile.setExecutable(true)
        file
      } catch {
        case error: IOException =>
          file.toFile.delete()
          throw error
      }
    } finally {
      program.close()
    }
  }
}
