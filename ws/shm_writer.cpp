#include <atomic>
#include <chrono>
#include <csignal>
#include <cerrno>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <fcntl.h>
#include <iostream>
#include <stdexcept>
#include <string>
#include <string_view>
#include <sys/mman.h>
#include <sys/stat.h>
#include <thread>
#include <unistd.h>
#include <vector>

namespace {

constexpr std::string_view kSharedMemoryName{"/isac_demo_shm"};
constexpr std::size_t kDimFrames = 40;
constexpr std::size_t kDimY = 1001;
constexpr std::size_t kDimX = 1001;
constexpr std::size_t kElementCount = kDimFrames * kDimY * kDimX;
constexpr std::size_t kPayloadSize = kElementCount * sizeof(double);

struct SharedMemoryLayout {
    std::uint64_t version;       // even = stable, odd = writer in progress
    std::uint64_t payload_size;  // bytes currently valid inside data
    alignas(64) std::uint8_t data[kPayloadSize];
};

std::atomic<bool> keep_running{true};

void handle_signal(int) {
    keep_running.store(false);
}

[[noreturn]] void throw_system_error(std::string_view what) {
    throw std::runtime_error(std::string(what) + ": " + std::strerror(errno));
}

}  // namespace

int main() {
    std::signal(SIGINT, handle_signal);
    std::signal(SIGTERM, handle_signal);

    const std::size_t shm_size = sizeof(SharedMemoryLayout);
    int fd = shm_open(kSharedMemoryName.data(), O_CREAT | O_RDWR, 0666);
    if (fd == -1) {
        throw_system_error("shm_open failed");
    }

    if (ftruncate(fd, static_cast<off_t>(shm_size)) == -1) {
        close(fd);
        throw_system_error("ftruncate failed");
    }

    void* addr =
        mmap(nullptr, shm_size, PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
    if (addr == MAP_FAILED) {
        close(fd);
        throw_system_error("mmap failed");
    }

    auto* layout = static_cast<SharedMemoryLayout*>(addr);
    std::atomic_ref<std::uint64_t> version(layout->version);
    version.store(0, std::memory_order_release);
    layout->payload_size = kPayloadSize;

    std::vector<double> buffer(kElementCount);
    {
        std::size_t idx = 0;
        for (std::size_t frame = 0; frame < kDimFrames; ++frame) {
            const double base_frame = static_cast<double>(frame) * 1e-2;
            for (std::size_t row = 0; row < kDimY; ++row) {
                const double base_row =
                    base_frame + static_cast<double>(row) * 1e-6;
                for (std::size_t col = 0; col < kDimX; ++col) {
                    buffer[idx++] =
                        base_row + static_cast<double>(col) * 1e-10;
                }
            }
        }
    }

    std::uint64_t sequence = 0;

    const double payload_mb =
        static_cast<double>(kPayloadSize) / (1024.0 * 1024.0);
    std::cout << "Shared memory name: " << kSharedMemoryName
              << "\nTensor shape: " << kDimFrames << "x" << kDimY << "x"
              << kDimX << " (" << kElementCount << " doubles)"
              << "\nPayload size: " << payload_mb
              << " MB\nPress Ctrl+C to stop.\n";

    while (keep_running.load(std::memory_order_relaxed)) {

        // Odd version signals that a write is happening.
        const std::uint64_t write_version = (sequence << 1U) | 1U;
        version.store(write_version, std::memory_order_release);

        std::memcpy(layout->data, buffer.data(), kPayloadSize);

        // Even version signals a stable snapshot.
        version.store(write_version + 1, std::memory_order_release);
        ++sequence;

        std::this_thread::sleep_for(std::chrono::seconds(1));
    }

    std::cout << "\nStopping writer..." << std::endl;

    if (munmap(addr, shm_size) == -1) {
        std::cerr << "munmap failed: " << std::strerror(errno) << std::endl;
    }
    close(fd);
    if (shm_unlink(kSharedMemoryName.data()) == -1) {
        std::cerr << "shm_unlink failed: " << std::strerror(errno) << std::endl;
    }
    return 0;
}
