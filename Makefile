.PHONY: setup lint format

setup:  ## install the pinned environment from uv.lock
	uv sync --frozen

lint:  ## run the linter (same as pre-commit and CI)
	uv run --frozen ruff check .
	uv run --frozen ruff format --check .

format:
	uv run --frozen ruff format .
