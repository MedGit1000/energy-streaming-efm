#!/usr/bin/env bash
set -euo pipefail
# Tune verified Cassandra 5 YAML keys for a tiny development workload.
python3 - <<'PY'
from pathlib import Path
import re
path = Path('/etc/cassandra/cassandra.yaml')
text = path.read_text()
settings = {
    'networking_cache_size': '16MiB', 'file_cache_size': '16MiB',
    'memtable_heap_space': '32MiB', 'memtable_offheap_space': '16MiB',
    'concurrent_reads': '2', 'concurrent_writes': '2',
    'native_transport_max_threads': '8',
}
for key, value in settings.items():
    text, count = re.subn(r'^#?\s*' + key + r':[^\n]*$', key + ': ' + value, text, flags=re.MULTILINE)
    if count != 1:
        raise RuntimeError('Expected exactly one Cassandra config key: ' + key)
path.write_text(text)
PY
exec /usr/local/bin/docker-entrypoint.sh "$@"
