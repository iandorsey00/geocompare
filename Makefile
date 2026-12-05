.PHONY: init install-web check check-python check-web

init:
	python -m pip install -e ".[dev,web,portfolio]"

install-web:
	npm --prefix web ci

check: check-python check-web

check-python:
	python -m ruff check geocompare tests scripts
	python -m black --check geocompare tests scripts
	python -m mypy geocompare/identity geocompare/repository/sqlite_repository.py geocompare/interfaces/cli.py
	python -m pytest -q

check-web:
	npm --prefix web test
	npm --prefix web run build
