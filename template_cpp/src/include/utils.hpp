#pragma once

#include <cstddef>
#include <cstdint>
#include <deque>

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

    // Remembers which sequence numbers of one stream (1, 2, 3, ...) have been seen, in memory that grows with
    // how far out of order they arrive, not with how many there are: every number <= contiguous has been
    // seen, and window[i] says whether contiguous + 1 + i has. window[0] is always false (the first gap).
    class SeqTracker {
    public:
        // Marks seq as seen. Returns false if it had been seen already.
        bool insert(int seq){
            if(contains(seq)){
                return false;
            }
            const size_t offset = static_cast<size_t>(seq - contiguous - 1);
            if(offset >= window.size()){
                window.resize(offset + 1, false);
            }
            window[offset] = true;
            // If that closed the first gap, absorb everything that was waiting right behind it.
            while(!window.empty() && window.front()){
                window.pop_front();
                ++contiguous;
            }
            return true;
        }

        bool contains(int seq) const {
            if(seq <= contiguous){
                return true;
            }
            const size_t offset = static_cast<size_t>(seq - contiguous - 1);
            return offset < window.size() && window[offset];
        }

    private:
        int contiguous = 0;
        std::deque<bool> window; // a deque, not a vector: absorbing a gap pops from the front
    };

};