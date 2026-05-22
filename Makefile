.PHONY: bootstrap test demo acceptance verify serve
OUT ?= out
BIN = target/release/epoch-cache
VIEWER = viewer/dist

bootstrap:
	cargo build --locked --release
	npm --prefix viewer ci --ignore-scripts
	npm --prefix viewer run build

test:
	cargo fmt --check
	cargo clippy --locked --all-targets -- -D warnings
	cargo test --locked
	npm --prefix viewer run check

demo:
	python3 scripts/accept.py --binary $(BIN) --viewer $(VIEWER) --scale quick --out $(OUT)
	cp $(OUT)/evidence.json $(VIEWER)/sample.json

acceptance:
	python3 scripts/accept.py --binary $(BIN) --viewer $(VIEWER) --scale full --out $(OUT)

verify:
	python3 scripts/verify.py $(OUT) --expect-source "$$(git rev-parse HEAD)"

serve:
	$(BIN) serve --viewer $(VIEWER)
