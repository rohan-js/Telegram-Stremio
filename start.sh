#!/bin/sh
if [ -f /usr/local/lib/libjemalloc.so.2 ]; then
    export LD_PRELOAD=/usr/local/lib/libjemalloc.so.2
elif [ -f /usr/lib/x86_64-linux-gnu/libjemalloc.so.2 ]; then
    export LD_PRELOAD=/usr/lib/x86_64-linux-gnu/libjemalloc.so.2
elif [ -f /usr/lib/aarch64-linux-gnu/libjemalloc.so.2 ]; then
    export LD_PRELOAD=/usr/lib/aarch64-linux-gnu/libjemalloc.so.2
fi
exec /app/.venv/bin/python -m Backend
