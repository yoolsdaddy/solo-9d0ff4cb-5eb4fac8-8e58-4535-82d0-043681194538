#!/bin/sh
# Entrypoint for `docker compose up`: build the samples once in the container
# (the image already ships them, this only refreshes if sources are bind
# mounted) and hand over to the web service.
set -eu
cd /app/sample
if [ ! -x report_writer ] || [ ! -x fd_helper ]; then
    make all
fi
exec python3 /app/web/app.py
