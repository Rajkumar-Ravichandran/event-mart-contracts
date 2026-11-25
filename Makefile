.PHONY: check install

PY ?= .venv/bin/python
PIP ?= .venv/bin/pip

install:
	python3 -m venv .venv
	$(PIP) install -e ".[dev]"

check:
	$(PY) -m eventmart.cli refresh
	$(PY) -m eventmart.cli ingest
	$(PY) -m eventmart.cli quality
	$(PY) -m ruff check src tests
	$(PY) -m ruff format --check src tests
	$(PY) -m pytest -q