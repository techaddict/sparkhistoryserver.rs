"""What `match.py` and `bench/targets.py` share: how to start Spark's history server and ours without a danger for
the event logs, and how to ask whether they have looked at all of them."""
import os
import pathlib
import socket
import sys

# Whatever the settings of the user say, neither server may delete or change a log.
SAFE = {
    "spark.history.fs.cleaner.enabled": "false",
    "spark.history.fs.driverlog.cleaner.enabled": "false",
    # With fewer, Spark's server replaces the oldest files of a rolling log by a shorter one.
    "spark.history.fs.eventLog.rolling.maxFilesToRetain": 2**31 - 1,
    "spark.fasthistory.deleteEventLogsAfter": "never",
    # Spark's server doesn't know these jobs.
    "spark.fasthistory.dir": "",
}
# The oldest applications too.
ALL = "/api/v1/applications?minDate=1960-01-01&minEndDate=1960-01-01"


def free_port():
    with socket.socket() as one:
        one.bind(("127.0.0.1", 0))
        return one.getsockname()[1]


def mentions(name, file, spark):
    """Whether the user has this setting, in the file or in the options of Java for Spark's server."""
    java = pathlib.Path(os.environ.get("SPARK_CONF_DIR") or f"{spark}/conf") / "java-opts"
    return any(name in pathlib.Path(one).read_text() for one in (file, java) if one and os.path.exists(one))


def command(conf, file, settings, spark=None, memory="4g", shs=None):
    """How to start Spark's server, or ours with `shs`. `file` has settings of the user, and `settings` count more."""
    settings = SAFE | settings
    own = pathlib.Path(file).read_text() if file else ""
    # The last one of a name counts. The empty line ends a value that goes on in the next line.
    conf.write_text(own + "\n\n" + "".join(f"{name}={value}\n" for name, value in settings.items()))
    if shs:
        return [shs, "--properties-file", conf, "serve"]
    # The only place that counts more than the command.
    if "-Dspark." in os.environ.get("_JAVA_OPTIONS", ""):
        sys.exit("_JAVA_OPTIONS has settings for Spark, which could make its server delete logs")
    # For Spark a system property counts more than the file, and `conf/java-opts` can have some. The heap also comes
    # here, because `conf/spark-env.sh` can set SPARK_DAEMON_MEMORY.
    properties = [f"-D{name}={value}" for name, value in settings.items()]
    return [f"{spark}/bin/spark-class", f"-Xmx{memory}", *properties, "org.apache.spark.deploy.history.HistoryServer", "--properties-file", conf]


def busy(page):
    """Whether the server has not looked at all logs yet, from its list of applications."""
    return "currently being processed" in page or 'id="last-updated"' not in page
