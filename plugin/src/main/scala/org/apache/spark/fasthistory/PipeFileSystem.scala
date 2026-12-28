package org.apache.spark.fasthistory

import java.io.{FileNotFoundException, OutputStream}
import java.net.URI

import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.{FileStatus, FileSystem, FSDataInputStream, FSDataOutputStream, Path}
import org.apache.hadoop.fs.permission.FsPermission
import org.apache.hadoop.util.Progressable

/** Lets Spark write its event log to our program. The one file that it creates is the program's input. */
class PipeFileSystem extends FileSystem {
  override def getUri: URI = URI.create("fasthistory:/")

  override def create(
      path: Path,
      permission: FsPermission,
      overwrite: Boolean,
      bufferSize: Int,
      replication: Short,
      blockSize: Long,
      progress: Progressable): FSDataOutputStream = {
    val output = PipeFileSystem.output.get
    // `finish` writes one more line and then closes it.
    val open = new OutputStream {
      override def write(byte: Int): Unit = output.write(byte)
      override def write(bytes: Array[Byte], from: Int, count: Int): Unit =
        output.write(bytes, from, count)
      override def flush(): Unit = output.flush()
    }
    new FSDataOutputStream(open, null)
  }

  override def getFileStatus(path: Path): FileStatus = {
    if (!path.isRoot) throw new FileNotFoundException(path.toString)
    new FileStatus(0, true, 0, 0, 0, path)
  }

  override def mkdirs(path: Path, permission: FsPermission): Boolean = true
  override def rename(from: Path, to: Path): Boolean = true
  override def delete(path: Path, recursive: Boolean): Boolean = false
  override def listStatus(path: Path): Array[FileStatus] = Array.empty
  override def getWorkingDirectory: Path = new Path("fasthistory:/")
  override def setWorkingDirectory(path: Path): Unit = ()
  override def open(path: Path, bufferSize: Int): FSDataInputStream =
    throw new UnsupportedOperationException
  override def append(path: Path, size: Int, progress: Progressable): FSDataOutputStream =
    throw new UnsupportedOperationException
}

private object PipeFileSystem {
  /** What the next file goes to. */
  val output = new ThreadLocal[OutputStream]
}
