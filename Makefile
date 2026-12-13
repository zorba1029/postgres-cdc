.PHONY: check demo crash-replay down reset

check:
	cargo fmt --all -- --check
	cargo clippy --all-targets --all-features -- -D warnings
	cargo test --all-features

demo:
	./scripts/demo.sh

crash-replay:
	./scripts/crash-replay.sh

# Stop PostgreSQL; data in ./pgdata is kept for the next start.
down:
	docker compose down

# Stop PostgreSQL and delete its data (tables, slot, checkpoint) for a clean start.
reset: down
	rm -rf pgdata
