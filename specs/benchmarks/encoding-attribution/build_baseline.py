"""Build the pre-workspace encoder control in an isolated source copy.

The working checkout is never modified. The retained temporary source directory
and source hashes are recorded alongside a successful legacy byte-vector check.
"""
import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import tempfile

args = argparse.ArgumentParser()
args.add_argument("--binary", required=True)
args.add_argument("--metadata", required=True)
options = args.parse_args()
root = Path(__file__).resolve().parents[3]
copy = Path(tempfile.mkdtemp(prefix="etsdb-encoding-timing-")).resolve()
for folder in ("internal", "point", "logger", "testdata", "replication"):
    shutil.copytree(root / folder, copy / folder)
for source_file in root.glob("*.go"):
    shutil.copyfile(source_file, copy / source_file.name)
for name in ("go.mod", "go.sum"):
    shutil.copyfile(root / name, copy / name)
codec_path = copy / "internal/column/codec.go"
source = codec_path.read_text(encoding="utf-8")
public = source.index("func Encode(values []point.Value, kind point.ValueKind)")
method = source.index("func (encoder *Encoder) Encode(")
end = source.index("func Decode(", method)
legacy = source[method:end].replace("func (encoder *Encoder) Encode(", "func Encode(", 1)
start = legacy.index("\tbitmapLen :=")
stop = legacy.index("\tvalid := 0", start)
legacy = legacy[:start] + "\tbitmap := make([]byte, (len(values)+7)/8)\n\tvar raw []byte\n\tvar words []uint64\n\tvar strings []string\n" + legacy[stop:]
start = legacy.index("\t\t\tif cap(encoder.deltas)")
stop = legacy.index("\n\t\t\tfor i := 1;", start)
legacy = legacy[:start] + "\t\t\tdeltas := make([]uint64, len(words)-1)" + legacy[stop:]
start = legacy.index("\t\tif encoder.dict == nil")
stop = legacy.index("\n\t\tfor _, x := range strings", start)
legacy = legacy[:start] + "\t\tdict := map[string]uint64{}\n\t\tvar entries []string\n\t\tvar ids []uint64" + legacy[stop:]
legacy = legacy.replace("\t\tencoder.entries = entries\n\t\tencoder.ids = ids\n", "")
old_output = "\tout := make([]byte, 3, 19+len(bitmap)+len(payload))\n\tout[0], out[1], out[2] = 1, byte(kind), codec"
assert old_output in legacy
legacy = legacy.replace(old_output, "\tout := []byte{1, byte(kind), codec}")
assert "encoder." not in legacy
baseline_codec = source[:public] + legacy + "\n" + source[method:]
codec_path.write_text(baseline_codec, encoding="utf-8")
store_path = copy / "compaction.go"
store = store_path.read_text(encoding="utf-8")
baseline_store, count = re.subn(r"^\tencoder := column\.Encoder\{[^\n]+\}\n", "", store, flags=re.MULTILINE)
assert count == 1
assert baseline_store.count("encoder.Encode(") == 3
baseline_store = baseline_store.replace("encoder.Encode(", "column.Encode(")
store_path.write_text(baseline_store, encoding="utf-8")
validation_env = dict(os.environ, ETSDB_SCHEDULE_REPORT="0")
subprocess.run(["go", "test", "./internal/column", "-run", "^TestEncodingByteVectors$", "-count=1"], cwd=copy, env=validation_env, check=True)
binary = Path(options.binary).resolve()
subprocess.run(["go", "test", "-c", "-buildvcs=false", ".", "-o", str(binary)], cwd=copy, env=validation_env, check=True)
sha = lambda text: hashlib.sha256(text.encode("utf-8")).hexdigest()
metadata = {"sourceCopy": str(copy), "workingTreeModified": False, "byteVectorsPassed": True, "binary": str(binary), "goVersion": subprocess.check_output(["go", "version"], text=True).strip(), "workspaceCodecSHA256": sha(source), "baselineCodecSHA256": sha(baseline_codec), "workspaceStoreSHA256": sha(store), "baselineStoreSHA256": sha(baseline_store)}
Path(options.metadata).write_text(json.dumps(metadata, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
print(json.dumps(metadata, ensure_ascii=False))
