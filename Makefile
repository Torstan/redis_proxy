.PHONY: all init update update-jemalloc update-libco update-cpp_util clean status help ensure-submodules configure build format lint test test-redis build-asan test-asan build-ubsan test-ubsan build-tsan test-tsan test-sanitizers bench verify-formal verify-formal-mutate

BUILD_TYPE ?= Release
CMAKE_ARGS ?=
ASAN_OPTIONS ?= halt_on_error=1:abort_on_error=0:detect_stack_use_after_return=0
UBSAN_OPTIONS ?= print_stacktrace=1:halt_on_error=1
TSAN_OPTIONS ?= halt_on_error=1:abort_on_error=0

# 默认目标：编译 Release 版本
all: build

# 初始化并拉取所有 submodules
init:
	@echo "Initializing and updating submodules..."
	git submodule update --init --recursive

# 更新所有 submodules 到最新版本
update:
	@echo "Updating all submodules to latest..."
	git submodule update --remote --recursive

# 更新特定的 submodule
update-jemalloc:
	@echo "Updating jemalloc..."
	git submodule update --remote thirdparty/jemalloc

update-libco:
	@echo "Updating libco..."
	git submodule update --remote thirdparty/libco

update-cpp_util:
	@echo "Updating cpp_util to main..."
	git submodule sync -- thirdparty/cpp_util
	git -C thirdparty/cpp_util fetch origin main
	git -C thirdparty/cpp_util checkout main
	git -C thirdparty/cpp_util pull --ff-only origin main

# 清理编译目录
clean:
	@echo "Removing build directories..."
	rm -rf build build-release build-asan build-ubsan build-asan-ubsan build-tsan

# 显示 submodules 状态
status:
	@echo "Submodule status:"
	git submodule status

# 帮助信息
help:
	@echo "Available targets:"
	@echo "  make                 - Build Release version (default: make build)"
	@echo "  make init            - Initialize and clone all submodules"
	@echo "  make update          - Update all submodules to latest version"
	@echo "  make update-jemalloc - Update jemalloc only"
	@echo "  make update-libco    - Update libco only"
	@echo "  make update-cpp_util - Update cpp_util to main"
	@echo "  make status          - Show submodule status"
	@echo "  make configure       - Configure CMake build directory (BUILD_TYPE=$(BUILD_TYPE))"
	@echo "  make build           - Build proxy, tests, and benchmarks ($(BUILD_TYPE))"
	@echo "  make format          - Format own C++ sources and headers with clang-format"
	@echo "  make lint            - Check C++ formatting and run clang-tidy"
	@echo "  make test            - Run all tests via CTest (including redis_unit_tests) and lint gates"
	@echo "  make test-asan       - Build with ASan (jemalloc off) and run all CTest suites"
	@echo "  make test-ubsan      - Build with UBSan (jemalloc off) and run all CTest suites"
	@echo "  make test-tsan       - Build with TSan (jemalloc off) and run all CTest suites"
	@echo "  make test-sanitizers - Run test-asan, test-ubsan, and test-tsan"
	@echo "  make test-redis      - Run Redis unit tests against a local redis_proxy"
	@echo "  make bench           - Run single-worker benchmark"
	@echo "  make verify-formal   - Run TLA+ / TLC state-machine verification (Safety + Liveness)"
	@echo "  make verify-formal-mutate - Run TLA+ defect & mutation negative checks"
	@echo "  make clean           - Remove build directories"
	@echo "  make help            - Show this help message"

# submodule.active=. 让状态检查识别手工检出的子模块。前导 "-" 标记未初始化项。
ensure-submodules:
ifneq ($(wildcard .git),)
	@set -e; status=$$(git -c submodule.active=. submodule status --recursive); \
	printf '%s\n' "$$status" | while read -r revision path; do \
		case "$$revision" in \
			-*) \
				parent=$$(dirname "$$path"); \
				mkdir -p "$$parent"; \
				git -C "$$parent" submodule update --init --recursive -- "$${path##*/}" ;; \
		esac; \
	done
endif

configure: ensure-submodules
	cmake -S . -B build -DCMAKE_BUILD_TYPE=$(BUILD_TYPE) -DCMAKE_EXPORT_COMPILE_COMMANDS=ON $(CMAKE_ARGS)

build: configure
	cmake --build build -j

format:
	bash scripts/lint.sh format

lint: build
	bash scripts/lint.sh all build

test: build
	cd build && ctest --output-on-failure
	bash scripts/lint.sh all build

test-redis: build
	bash tests/redis/run_local_unit_tests.sh ./build/redis_proxy

build-asan: ensure-submodules
	cmake -S . -B build-asan -DCMAKE_BUILD_TYPE=RelWithDebInfo -DREDIS_PROXY_USE_JEMALLOC=OFF -DREDIS_PROXY_SANITIZER=asan $(CMAKE_ARGS)
	cmake --build build-asan -j

test-asan: build-asan
	cd build-asan && ASAN_OPTIONS="$(ASAN_OPTIONS)" ctest --output-on-failure

build-ubsan: ensure-submodules
	cmake -S . -B build-ubsan -DCMAKE_BUILD_TYPE=RelWithDebInfo -DREDIS_PROXY_USE_JEMALLOC=OFF -DREDIS_PROXY_SANITIZER=ubsan $(CMAKE_ARGS)
	cmake --build build-ubsan -j

test-ubsan: build-ubsan
	cd build-ubsan && UBSAN_OPTIONS="$(UBSAN_OPTIONS)" ctest --output-on-failure

build-tsan: ensure-submodules
	cmake -S . -B build-tsan -DCMAKE_BUILD_TYPE=RelWithDebInfo -DREDIS_PROXY_USE_JEMALLOC=OFF -DREDIS_PROXY_SANITIZER=tsan $(CMAKE_ARGS)
	cmake --build build-tsan -j

test-tsan: build-tsan
	cd build-tsan && TSAN_OPTIONS="$(TSAN_OPTIONS)" ctest --output-on-failure

test-sanitizers: test-asan test-ubsan test-tsan

bench: build
	./bench/run_single_worker_qps.sh

verify-formal:
	bash formal/scripts/run_tla.sh verify

verify-formal-mutate:
	bash formal/scripts/run_tla.sh --mutate
