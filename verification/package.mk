.PHONY: benchmark docs

benchmark:
	./scripts/check-benchmarks.sh

docs:
	./scripts/check-docs.sh
