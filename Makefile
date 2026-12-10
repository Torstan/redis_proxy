.PHONY: all init update update-jemalloc update-libco update-cpp_util clean status help configure build test test-redis bench

BUILD_TYPE ?= Release
CMAKE_ARGS ?=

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
	rm -rf build build-release

# 显示 submodules 状态
status:
	@echo "Submodule status:"
	git submodule status

# 帮助信息
help:
	@echo "Available targets:"
	@echo "  make                - Build Release version (default: make build)"
	@echo "  make init           - Initialize and clone all submodules"
	@echo "  make update         - Update all submodules to latest version"
	@echo "  make update-jemalloc - Update jemalloc only"
	@echo "  make update-libco   - Update libco only"
	@echo "  make update-cpp_util - Update cpp_util to main"
	@echo "  make status         - Show submodule status"
	@echo "  make configure      - Configure CMake build directory (BUILD_TYPE=$(BUILD_TYPE))"
	@echo "  make build          - Build proxy, tests, and benchmarks ($(BUILD_TYPE))"
	@echo "  make test           - Run all tests via CTest (including redis_unit_tests)"
	@echo "  make test-redis     - Run Redis unit tests against a local redis_proxy"
	@echo "  make bench          - Run single-worker benchmark"
	@echo "  make clean          - Remove build directories"
	@echo "  make help           - Show this help message"

# submodule.active=. 让状态检查识别手工检出的子模块。前导 "-" 标记未初始化项。
configure:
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
	cmake -S . -B build -DCMAKE_BUILD_TYPE=$(BUILD_TYPE) $(CMAKE_ARGS)

build: configure
	cmake --build build -j

test: build
	cd build && ctest --output-on-failure

test-redis: build
	bash tests/redis/run_local_unit_tests.sh ./build/redis_proxy

bench: build
	./bench/run_single_worker_qps.sh
