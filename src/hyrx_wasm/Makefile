# Hyrx WASM — Build system
#
# Targets:
#   make native     — Build native test binary
#   make wasm       — Build WASM module (freestanding, no libc)
#   make test       — Run native tests
#   make serve      — Start local HTTP server for browser demo
#   make clean      — Remove build artifacts

CC := gcc
WASM_CC := clang
CFLAGS := -O2 -Wall -Wextra -Isrc -DHYRX_TEST_ALLOCATOR
SANITIZER_CFLAGS := -O1 -g -Wall -Wextra -Isrc -DHYRX_TEST_ALLOCATOR -fsanitize=address,undefined -fno-omit-frame-pointer
WASM_CFLAGS := --target=wasm32-wasip1 -O2 -Wall -Isrc -nostdlib \
               -Wl,--no-entry -Wl,--export-all -Wl,--allow-undefined

SRC_DIR := src
BUILD_DIR := build
DIST_DIR := dist

SANITIZER_BIN := $(BUILD_DIR)/hyrx_test_sanitize

.PHONY: native test test-wasm test-sanitize test-fuzz test-fuzz-engine test-fuzz-model test-fuzz-multi-queue-model test-fuzz-topology-model test-fuzz-metadata test-wasm-exhaustion serve clean wasm

native: $(BUILD_DIR)/hyrx_test

$(BUILD_DIR)/hyrx_test: $(SRC_DIR)/test_hyrx.c $(SRC_DIR)/hyrx_wasm.c $(SRC_DIR)/hyrx_wasm.h $(SRC_DIR)/engine.h $(SRC_DIR)/queue.h $(SRC_DIR)/exchange.h $(SRC_DIR)/message.h $(SRC_DIR)/buffer.h $(SRC_DIR)/pool.h $(SRC_DIR)/freestanding.h
	@mkdir -p $(BUILD_DIR)
	$(CC) $(CFLAGS) $(SRC_DIR)/test_hyrx.c $(SRC_DIR)/hyrx_wasm.c -o $@

wasm: $(DIST_DIR)/hyrx.wasm

$(DIST_DIR)/hyrx.wasm: $(SRC_DIR)/hyrx_wasm.c $(SRC_DIR)/hyrx_wasm.h $(SRC_DIR)/engine.h $(SRC_DIR)/queue.h $(SRC_DIR)/exchange.h $(SRC_DIR)/message.h $(SRC_DIR)/buffer.h $(SRC_DIR)/pool.h $(SRC_DIR)/freestanding.h
	@mkdir -p $(DIST_DIR)
	$(WASM_CC) $(WASM_CFLAGS) $(SRC_DIR)/hyrx_wasm.c -o $@
	@echo "Built $@ ($(shell du -h $@ | cut -f1))"

$(SANITIZER_BIN): $(SRC_DIR)/test_hyrx.c $(SRC_DIR)/hyrx_wasm.c $(SRC_DIR)/hyrx_wasm.h $(SRC_DIR)/engine.h $(SRC_DIR)/queue.h $(SRC_DIR)/exchange.h $(SRC_DIR)/message.h $(SRC_DIR)/buffer.h $(SRC_DIR)/pool.h $(SRC_DIR)/freestanding.h
	@mkdir -p $(BUILD_DIR)
	$(CC) $(SANITIZER_CFLAGS) $(SRC_DIR)/test_hyrx.c $(SRC_DIR)/hyrx_wasm.c -o $@

test: native
	$(BUILD_DIR)/hyrx_test

test-sanitize: $(SANITIZER_BIN)
	ASAN_OPTIONS=detect_leaks=1:strict_string_checks=1 UBSAN_OPTIONS=halt_on_error=1:print_stacktrace=1 $(SANITIZER_BIN)

$(BUILD_DIR)/topic_match_fuzz: tests/topic_match_fuzz.c $(SRC_DIR)/exchange.h $(SRC_DIR)/freestanding.h
	@mkdir -p $(BUILD_DIR)
	$(WASM_CC) -O1 -g -Isrc -fsanitize=fuzzer,address,undefined -fno-omit-frame-pointer tests/topic_match_fuzz.c -o $@

test-fuzz: $(BUILD_DIR)/topic_match_fuzz
	@mkdir -p $(BUILD_DIR)/fuzz-corpus-topic
	$(BUILD_DIR)/topic_match_fuzz -runs=50000 -max_len=32 -timeout=5 -rss_limit_mb=512 -seed=20261231 $(BUILD_DIR)/fuzz-corpus-topic

$(BUILD_DIR)/engine_state_fuzz: tests/engine_state_fuzz.c $(SRC_DIR)/engine.h $(SRC_DIR)/queue.h $(SRC_DIR)/exchange.h $(SRC_DIR)/message.h $(SRC_DIR)/buffer.h $(SRC_DIR)/pool.h $(SRC_DIR)/freestanding.h
	@mkdir -p $(BUILD_DIR)
	$(WASM_CC) -O1 -g -Isrc -fsanitize=fuzzer,address,undefined -fno-omit-frame-pointer tests/engine_state_fuzz.c -o $@

test-fuzz-engine: $(BUILD_DIR)/engine_state_fuzz
	@mkdir -p $(BUILD_DIR)/fuzz-corpus-engine
	$(BUILD_DIR)/engine_state_fuzz -runs=50000 -max_len=1024 -timeout=5 -rss_limit_mb=1024 -seed=20261231 $(BUILD_DIR)/fuzz-corpus-engine

$(BUILD_DIR)/state_model_fuzz: tests/state_model_fuzz.c $(SRC_DIR)/engine.h $(SRC_DIR)/queue.h $(SRC_DIR)/exchange.h $(SRC_DIR)/message.h $(SRC_DIR)/buffer.h $(SRC_DIR)/pool.h $(SRC_DIR)/freestanding.h
	@mkdir -p $(BUILD_DIR)
	$(WASM_CC) -O1 -g -Isrc -fsanitize=fuzzer,address,undefined -fno-omit-frame-pointer tests/state_model_fuzz.c -o $@

test-fuzz-model: $(BUILD_DIR)/state_model_fuzz
	@mkdir -p $(BUILD_DIR)/fuzz-corpus-model
	$(BUILD_DIR)/state_model_fuzz -runs=50000 -max_len=1024 -timeout=5 -rss_limit_mb=1024 -seed=20261231 $(BUILD_DIR)/fuzz-corpus-model

$(BUILD_DIR)/multi_queue_model_fuzz: tests/multi_queue_model_fuzz.c $(SRC_DIR)/engine.h $(SRC_DIR)/queue.h $(SRC_DIR)/exchange.h $(SRC_DIR)/message.h $(SRC_DIR)/buffer.h $(SRC_DIR)/pool.h $(SRC_DIR)/freestanding.h
	@mkdir -p $(BUILD_DIR)
	$(WASM_CC) -O1 -g -Isrc -fsanitize=fuzzer,address,undefined -fno-omit-frame-pointer tests/multi_queue_model_fuzz.c -o $@

$(BUILD_DIR)/topology_model_fuzz: tests/topology_model_fuzz.c $(SRC_DIR)/engine.h $(SRC_DIR)/queue.h $(SRC_DIR)/exchange.h $(SRC_DIR)/message.h $(SRC_DIR)/buffer.h $(SRC_DIR)/pool.h $(SRC_DIR)/freestanding.h
	@mkdir -p $(BUILD_DIR)
	$(WASM_CC) -O1 -g -Isrc -fsanitize=fuzzer,address,undefined -fno-omit-frame-pointer tests/topology_model_fuzz.c -o $@

test-fuzz-topology-model: $(BUILD_DIR)/topology_model_fuzz
	@mkdir -p $(BUILD_DIR)/fuzz-corpus-topology-model
	cp tests/corpus/topology-model/* $(BUILD_DIR)/fuzz-corpus-topology-model/
	$(BUILD_DIR)/topology_model_fuzz -runs=50000 -max_len=1024 -timeout=5 -rss_limit_mb=1024 -seed=20261231 $(BUILD_DIR)/fuzz-corpus-topology-model

test-fuzz-multi-queue-model: $(BUILD_DIR)/multi_queue_model_fuzz
	@mkdir -p $(BUILD_DIR)/fuzz-corpus-multi-queue-model
	$(BUILD_DIR)/multi_queue_model_fuzz -runs=50000 -max_len=1024 -timeout=5 -rss_limit_mb=1024 -seed=20261231 $(BUILD_DIR)/fuzz-corpus-multi-queue-model

$(BUILD_DIR)/metadata_abi_fuzz: tests/metadata_abi_fuzz.c $(SRC_DIR)/hyrx_wasm.c $(SRC_DIR)/hyrx_wasm.h $(SRC_DIR)/engine.h $(SRC_DIR)/queue.h $(SRC_DIR)/exchange.h $(SRC_DIR)/message.h $(SRC_DIR)/buffer.h $(SRC_DIR)/pool.h $(SRC_DIR)/freestanding.h
	@mkdir -p $(BUILD_DIR)
	$(WASM_CC) -O1 -g -Isrc -fsanitize=fuzzer,address,undefined -fno-omit-frame-pointer tests/metadata_abi_fuzz.c $(SRC_DIR)/hyrx_wasm.c -o $@

test-fuzz-metadata: $(BUILD_DIR)/metadata_abi_fuzz
	@mkdir -p $(BUILD_DIR)/fuzz-corpus-metadata
	$(BUILD_DIR)/metadata_abi_fuzz -runs=50000 -max_len=6200 -timeout=5 -rss_limit_mb=1024 -seed=20261231 $(BUILD_DIR)/fuzz-corpus-metadata

test-wasm: wasm
	node tests/wasm_smoke.mjs

$(DIST_DIR)/hyrx-limited.wasm: $(SRC_DIR)/hyrx_wasm.c $(SRC_DIR)/hyrx_wasm.h $(SRC_DIR)/engine.h $(SRC_DIR)/queue.h $(SRC_DIR)/exchange.h $(SRC_DIR)/message.h $(SRC_DIR)/buffer.h $(SRC_DIR)/pool.h $(SRC_DIR)/freestanding.h
	@mkdir -p $(DIST_DIR)
	$(WASM_CC) $(WASM_CFLAGS) -Wl,--max-memory=16777216 $(SRC_DIR)/hyrx_wasm.c -o $@

test-wasm-exhaustion: $(DIST_DIR)/hyrx-limited.wasm
	node tests/wasm_exhaustion.mjs

serve: wasm
	@echo "Serving at http://localhost:8080"
	@cd $(DIST_DIR) && python3 -m http.server 8080

clean:
	rm -rf $(BUILD_DIR) $(DIST_DIR)
