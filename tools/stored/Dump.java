import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.BufferedInputStream;
import java.io.File;
import java.io.FileInputStream;
import java.io.InputStream;
import java.lang.reflect.Field;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;
import java.util.ServiceLoader;
import java.util.TreeMap;
import org.apache.spark.SparkConf;
import org.apache.spark.io.CompressionCodec$;
import org.apache.spark.scheduler.ReplayListenerBus;
import org.apache.spark.scheduler.SparkListener;
import org.apache.spark.status.AppHistoryServerPlugin;
import org.apache.spark.status.AppStatusListener;
import org.apache.spark.status.ElementTrackingStore;
import org.apache.spark.status.KVUtils;
import org.apache.spark.util.kvstore.InMemoryStore;

/**
 * Replays an event log with the listeners of Spark's history server and prints everything they
 * store, also what the REST API does not show: one line each, with the class and the JSON.
 * Usage: Dump LOG_FILE [SPARK_SETTINGS_FILE]
 */
public class Dump {
  /** Gives access to the way Spark writes stored objects as JSON. */
  static class Serializer extends KVUtils.KVStoreScalaSerializer {
    ObjectMapper json() {
      return mapper;
    }
  }

  static Object field(Object owner, String name) throws Exception {
    Field field = owner.getClass().getDeclaredField(name);
    field.setAccessible(true);
    return field.get(owner);
  }

  public static void main(String[] args) throws Exception {
    SparkConf conf = new SparkConf(false);
    if (args.length > 1) {
      for (String line : Files.readAllLines(Path.of(args[1]))) {
        if (!line.isBlank() && !line.startsWith("#")) {
          String[] setting = line.trim().split("\\s+", 2);
          conf.set(setting[0], setting[1]);
        }
      }
    }
    // Drop rows at once, so that the result is always the same.
    conf.set("spark.appStateStore.asyncTracking.enable", "false");
    InMemoryStore memory = new InMemoryStore();
    ElementTrackingStore store = new ElementTrackingStore(memory, conf);
    ReplayListenerBus bus = new ReplayListenerBus();
    bus.addListener(
        new AppStatusListener(store, conf, false, scala.Option.empty(), scala.Option.empty()));
    for (AppHistoryServerPlugin plugin : ServiceLoader.load(AppHistoryServerPlugin.class)) {
      scala.collection.Iterator<SparkListener> all = plugin.createListeners(conf, store).iterator();
      while (all.hasNext()) {
        bus.addListener(all.next());
      }
    }
    File log = new File(args[0]);
    String name = log.getName();
    InputStream input = new BufferedInputStream(new FileInputStream(log));
    if (name.contains(".")) {
      String codec = name.substring(name.lastIndexOf('.') + 1);
      input = CompressionCodec$.MODULE$.createCodec(conf, codec).compressedInputStream(input);
    }
    bus.replay(input, name, true, ReplayListenerBus.SELECT_ALL_FILTER());
    store.close(false);

    ObjectMapper json = new Serializer().json();
    TreeMap<String, Class<?>> types = new TreeMap<>();
    for (Object type : ((Map<?, ?>) field(field(memory, "inMemoryLists"), "data")).keySet()) {
      types.put(((Class<?>) type).getName(), (Class<?>) type);
    }
    for (Map.Entry<String, Class<?>> type : types.entrySet()) {
      for (Object row : memory.view(type.getValue())) {
        System.out.println(type.getKey() + "\t" + json.writeValueAsString(row));
      }
    }
  }
}
