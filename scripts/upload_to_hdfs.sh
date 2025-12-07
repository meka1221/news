done
done
#!/bin/bash
set -euo pipefail
LOCAL_DIR="$1"
HDFS_PREFIX="$2"
LOGFILE="/tmp/upload_$(basename "$HDFS_PREFIX").log"
echo "Upload started: $(date)" > "$LOGFILE"
cd "$LOCAL_DIR"

# helper: url-encode using python2 (available in container)
urlenc() {
  # $1 = string
  python - <<PY
import sys, urllib
print urllib.quote(sys.argv[1])
PY
}

echo "Creating directories in HDFS (prefix: $HDFS_PREFIX)" | tee -a "$LOGFILE"
find . -type d -print0 | while IFS= read -r -d '' d; do
  rel="${d#./}"
  if [ -z "$rel" ] || [ "$rel" = "." ]; then
    continue
  fi
  enc=$(python -c "import urllib,sys; print urllib.quote(sys.argv[1])" "$rel")
  url="http://localhost:9870/webhdfs/v1/$HDFS_PREFIX/$enc?op=MKDIRS"
  echo "MKDIRS $url" | tee -a "$LOGFILE"
  curl -s -S -X PUT "$url" >> "$LOGFILE" 2>&1 || true
done

echo "Uploading files..." | tee -a "$LOGFILE"
find . -type f -print0 | while IFS= read -r -d '' f; do
  rel="${f#./}"
  enc=$(python -c "import urllib,sys; print urllib.quote(sys.argv[1])" "$rel")
  echo "PUT /$HDFS_PREFIX/$rel -> encoded: $enc" | tee -a "$LOGFILE"
  # First request to NameNode returns a redirect to DataNode; follow with -i -L
  curl -s -S -i -X PUT "http://localhost:9870/webhdfs/v1/$HDFS_PREFIX/$enc?op=CREATE&overwrite=true" --data-binary @"$f" -L >> "$LOGFILE" 2>&1 && echo "OK $rel" | tee -a "$LOGFILE" || echo "FAIL $rel" | tee -a "$LOGFILE"
  sleep 0.01
done

echo "Upload finished: $(date)" | tee -a "$LOGFILE"

echo "Log file: $LOGFILE"
