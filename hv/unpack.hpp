#pragma once

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <stdexcept>
#include <string>
#include <vector>

namespace hv {

enum class UnpackMode {
    None,
    FixedLength,
    Delimiter,
    LengthField,
};

struct UnpackSetting {
    UnpackMode mode = UnpackMode::None;
    size_t fixed_length = 0;
    std::string delimiter;
    size_t max_packet_size = 16 * 1024 * 1024;
    size_t length_field_offset = 0;
    size_t length_field_bytes = 4;
    int length_adjustment = 0;
    size_t initial_bytes_to_strip = 0;
    bool length_field_big_endian = true;
};

class Unpacker {
public:
    using PacketCallback = std::function<void(std::vector<uint8_t>)>;

    Unpacker() = default;
    explicit Unpacker(UnpackSetting setting) : setting_(std::move(setting)) {}

    void set_setting(UnpackSetting setting) {
        setting_ = std::move(setting);
        buffer_.clear();
    }

    const UnpackSetting& setting() const { return setting_; }

    void feed(const void* data, size_t size, const PacketCallback& cb) {
        const auto* bytes = static_cast<const uint8_t*>(data);
        buffer_.insert(buffer_.end(), bytes, bytes + size);
        parse(cb);
    }

    void clear() { buffer_.clear(); }

private:
    void parse(const PacketCallback& cb) {
        while (true) {
            if (setting_.mode == UnpackMode::None) {
                if (!buffer_.empty()) {
                    auto packet = std::move(buffer_);
                    buffer_.clear();
                    cb(std::move(packet));
                }
                return;
            }

            if (setting_.mode == UnpackMode::FixedLength) {
                if (setting_.fixed_length == 0 || buffer_.size() < setting_.fixed_length) {
                    return;
                }
                emit(setting_.fixed_length, 0, cb);
                continue;
            }

            if (setting_.mode == UnpackMode::Delimiter) {
                if (setting_.delimiter.empty()) {
                    throw std::invalid_argument("delimiter unpack mode requires a delimiter");
                }
                auto it = std::search(buffer_.begin(), buffer_.end(), setting_.delimiter.begin(), setting_.delimiter.end());
                if (it == buffer_.end()) {
                    enforce_max_size();
                    return;
                }
                const size_t packet_size = static_cast<size_t>(std::distance(buffer_.begin(), it)) + setting_.delimiter.size();
                emit(packet_size, 0, cb);
                continue;
            }

            if (setting_.mode == UnpackMode::LengthField) {
                const size_t header_need = setting_.length_field_offset + setting_.length_field_bytes;
                if (buffer_.size() < header_need) {
                    return;
                }
                uint64_t length = 0;
                for (size_t i = 0; i < setting_.length_field_bytes; ++i) {
                    const size_t idx = setting_.length_field_big_endian ? i : (setting_.length_field_bytes - 1 - i);
                    length = (length << 8) | buffer_[setting_.length_field_offset + idx];
                }
                const int64_t total_signed = static_cast<int64_t>(header_need) + static_cast<int64_t>(length) + setting_.length_adjustment;
                if (total_signed < 0) {
                    throw std::runtime_error("negative length-field packet size");
                }
                const size_t total = static_cast<size_t>(total_signed);
                if (total > setting_.max_packet_size) {
                    throw std::runtime_error("length-field packet exceeds max_packet_size");
                }
                if (buffer_.size() < total) {
                    return;
                }
                emit(total, std::min(setting_.initial_bytes_to_strip, total), cb);
                continue;
            }
        }
    }

    void emit(size_t packet_size, size_t strip, const PacketCallback& cb) {
        if (packet_size > setting_.max_packet_size) {
            throw std::runtime_error("packet exceeds max_packet_size");
        }
        std::vector<uint8_t> packet(buffer_.begin() + static_cast<std::ptrdiff_t>(strip),
                                    buffer_.begin() + static_cast<std::ptrdiff_t>(packet_size));
        buffer_.erase(buffer_.begin(), buffer_.begin() + static_cast<std::ptrdiff_t>(packet_size));
        cb(std::move(packet));
    }

    void enforce_max_size() const {
        if (buffer_.size() > setting_.max_packet_size) {
            throw std::runtime_error("unpack buffer exceeds max_packet_size");
        }
    }

    UnpackSetting setting_;
    std::vector<uint8_t> buffer_;
};

} // namespace hv
