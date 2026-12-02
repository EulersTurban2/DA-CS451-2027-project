#pragma once

#include <cstdint>
#include <functional>
#include <utility>

namespace Utils {

    // Message key packed into 64 bits: [id:16][origSender:16][seqNr:32].
    // id = destId in pendingMessages, senderId in deliveredMessages.
    // Assumes process IDs < 65536 and seqNr >= 0. std::hash<uint64_t> works as-is.
    using MsgKey = uint64_t;

    inline MsgKey packKey(unsigned long id, unsigned long origSender, int seqNr) noexcept {
        return (static_cast<uint64_t>(id & 0xFFFFul) << 48) |
               (static_cast<uint64_t>(origSender & 0xFFFFul) << 32) |
               static_cast<uint64_t>(static_cast<uint32_t>(seqNr));
    }

    inline unsigned long keyId(MsgKey k) noexcept     { return static_cast<unsigned long>(k >> 48); }
    inline unsigned long keyOrig(MsgKey k) noexcept   { return static_cast<unsigned long>((k >> 32) & 0xFFFFul); }
    inline int           keySeq(MsgKey k) noexcept    { return static_cast<int>(static_cast<uint32_t>(k)); }


};