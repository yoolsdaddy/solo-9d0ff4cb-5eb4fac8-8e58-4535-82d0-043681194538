# gcc explicitly: "cc" may be shadowed by unrelated wrappers on PATH
CC      = gcc
CFLAGS  ?= -O2 -Wall -Wextra -std=c11
BINS    := report_writer fd_helper

.PHONY: all clean run test docker

all: $(BINS)

report_writer: report_writer.c
	$(CC) $(CFLAGS) -o $@ $<

fd_helper: fd_helper.c
	$(CC) $(CFLAGS) -o $@ $<

clean:
	rm -f $(BINS)

run: all
	PORT=$${PORT:-8080} python3 ../web/app.py

test: all
	python3 ../tests/test_api.py
	python3 ../tests/test_lifecycle.py

docker:
	docker compose up --build
