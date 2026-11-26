# Build:                 make
# Install (per user):    make install            -> ~/.local/bin/pranali
# Elsewhere:             make install PREFIX=/usr/local [DESTDIR=]
PREFIX ?= $(HOME)/.local
BINDIR  = $(DESTDIR)$(PREFIX)/bin

.PHONY: build install uninstall test lint check site

build:
	cargo build --release --locked

install: build
	install -Dm755 target/release/pranali $(BINDIR)/pranali

uninstall:
	rm -f $(BINDIR)/pranali

test:
	cargo test --locked

lint:
	cargo fmt --check
	cargo clippy --all-targets --locked -- -D warnings

site:
	python3 scripts/build-site.py

# What CI runs.
check: lint test build
	python3 scripts/build-site.py --check
	./target/release/pranali --version
	./target/release/pranali --help >/dev/null
