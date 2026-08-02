.PHONY: install format lint typecheck test check demo

install:
	pip install -e ".[dev]"

format:
	ruff format src tests examples
	ruff check --fix src tests examples

lint:
	ruff format --check src tests examples
	ruff check src tests examples

typecheck:
	mypy

test:
	coverage run -m pytest
	coverage report

check: lint typecheck test

demo:
	python examples/demo.py
