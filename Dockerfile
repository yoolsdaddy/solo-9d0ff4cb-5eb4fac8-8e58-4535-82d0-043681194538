# Multi-stage build:
#  * builder   -- compiles the bundled Linux ELF samples
#  * runtime   -- Debian-slim plus Python, carries the built samples
FROM gcc:12-bookworm AS builder
WORKDIR /src
COPY sample/ ./sample/
RUN make -C sample clean all && \
    strip sample/report_writer sample/fd_helper || true

FROM debian:bookworm-slim AS runtime
ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    SAMPLE_DIR=/app/sample \
    HOST=0.0.0.0 \
    PORT=8080

# python3 + libc are all the service needs; the samples are static-ish ELF
# binaries built against the same Debian release as the runtime image.
RUN apt-get update && \
    apt-get install -y --no-install-recommends python3 && \
    rm -rf /var/lib/apt/lists/*

WORKDIR /app
COPY web/ ./web/
COPY sample/*.c sample/Makefile ./sample/
COPY --from=builder /src/sample/report_writer /src/sample/fd_helper ./sample/
RUN chmod 0755 sample/report_writer sample/fd_helper

EXPOSE 8080
HEALTHCHECK --interval=5s --timeout=2s --start-period=2s --retries=5 \
  CMD python3 -c "import urllib.request,sys; sys.exit(0 if urllib.request.urlopen('http://127.0.0.1:8080/api/health',timeout=2).status==200 else 1)"

CMD ["python3", "/app/web/app.py"]
