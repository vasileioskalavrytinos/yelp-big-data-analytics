"""Reuse existing 100d text/ZIP, or download from the official assignment URL."""
import shutil
import sys
import urllib.request
import zipfile
from pathlib import Path

course = Path(sys.argv[1])
raw = Path.home() / "yelp_data"
target = raw / "glove.6B.100d.txt"
if target.is_file() and target.stat().st_size > 100_000_000:
    sys.exit(0)
if (course / target.name).is_file():
    shutil.copyfile(course / target.name, target)
    sys.exit(0)
source = course / "glove.6B.zip"
if not source.is_file():
    source = raw / "glove.6B.zip"
if not source.is_file():
    tmp = source.with_suffix(".zip.part")
    print("Downloading official Stanford GloVe archive (~862 MB)...", flush=True)
    def progress(blocks, block_size, total):
        done = blocks * block_size
        if blocks == 0 or done // (64 * 2**20) != max(0, done - block_size) // (64 * 2**20):
            print(f"Downloaded {done / 2**20:.0f} MiB", flush=True)
    urllib.request.urlretrieve("https://nlp.stanford.edu/data/glove.6B.zip", tmp, progress)
    tmp.replace(source)
temp = target.with_suffix(".txt.part")
with zipfile.ZipFile(source) as z, z.open(target.name) as src, temp.open("wb") as dst:
    shutil.copyfileobj(src, dst, length=8 * 2**20)
temp.replace(target)
print(f"Extracted {target.name}", flush=True)
