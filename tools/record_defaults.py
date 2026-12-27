"""Prints the default settings that Spark's history server puts into its environment page.

Usage: record_defaults.py SPARK_URL > crates/web/assets/config-defaults.json
Start Spark's server with TZ=America/New_York, so that this script can find the time zone.
"""
import json
import re
import sys
import urllib.request

url = sys.argv[1]
app = json.load(urllib.request.urlopen(url + "/api/v1/applications?limit=1"))[0]
page = urllib.request.urlopen(f"{url}/history/{app['id']}/environment/").read().decode()
defaults = json.loads(re.search(r'id="spark-config-defaults"[^>]*>(.*?)</div>', page, re.S)[1])
for name, value in defaults.items():
    if value == "America/New_York":
        defaults[name] = "{time zone}"
defaults["spark.sql.warehouse.dir"] = "spark-warehouse"  # else the folder where Spark was started
lines = (f"{json.dumps(name)}: {json.dumps(value, ensure_ascii=False)}" for name, value in sorted(defaults.items()))
sys.stdout.write("{\n" + ",\n".join(lines) + "\n}")
