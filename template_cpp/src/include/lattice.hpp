#pragma once

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstring>
#include <iostream>
#include <iterator>
#include <stdexcept>
#include <unordered_map>
#include <vector>

#include <netinet/in.h>
#include <poll.h>
#include <sys/socket.h>
#include <sys/uio.h>
#include <unistd.h>

#include "la_config.hpp"
#include "logger.hpp"
#include "parser.hpp"

namespace la {

using Clock = std::chrono::steady_clock;

// a ⊆ b (both sorted)
inline bool isSubset(const Set& a, const Set& b) {
    return std::includes(b.begin(), b.end(), a.begin(), a.end());
}

// a ← a ∪ b, using `scratch` as the output buffer (no allocation once it is large enough)
inline void unionInto(Set& a, const Set& b, Set& scratch) {
    scratch.clear();
    scratch.reserve(a.size() + b.size());
    std::set_union(a.begin(), a.end(), b.begin(), b.end(), std::back_inserter(scratch));
    a.swap(scratch);
}

// Multi-shot lattice agreement: slot k runs the single-shot algorithm of the project description
// (Algorithms 1 and 2) on every process's k-th proposal, and the k-th line of the output is this process's
// decision in slot k.
//
// Everything runs on ONE thread (run()), so the protocol state needs no locks. The only other thread is the
// signal thread in main, which touches nothing here: it sets `stopping` and closes the logger.
//
// Reliability without a separate link layer: a proposer sends each round to a majority (itself included) and
// resends, with exponential backoff, to acceptors that have not answered; from the second resend on, to every
// process that has not answered, so a crashed acceptor is replaced. An acceptor answers every copy it receives,
// and the answer (ACK or NACK) is the acknowledgement. Answering a copy twice is safe: an acceptor's accepted value
// only grows, and a proposer counts at most one answer per acceptor and round, ignoring answers to older rounds.
//
// A process works on up to `window` consecutive slots at once and writes decisions in slot order. Messages to the
// same process are batched, at most 8 per UDP packet (project FAQ), and packets go out with sendmmsg/recvmmsg:
// with all processes sharing two cores, the number of packets is what limits throughput.
class Engine {
public:
    Engine(const std::vector<Parser::Host>& hosts, unsigned long selfId, ConfigReader& config, Logger& logger,
           const std::atomic<bool>& stopping)
        : config(config), logger(logger), stopping(stopping) {
        n = hosts.size();
        if (n == 0 || n > 65535 || selfId == 0 || selfId > n) {
            throw std::runtime_error("process ids must be 1..n");
        }
        self = static_cast<uint16_t>(selfId);
        addr.resize(n + 1);
        for (const auto& host : hosts) {
            if (host.id == 0 || host.id > n) {
                throw std::runtime_error("process ids must be 1..n");
            }
            sockaddr_in a{};
            a.sin_family = AF_INET;
            a.sin_addr.s_addr = host.ip;
            a.sin_port = host.port;
            addr[host.id] = a;
        }
        quorum = n / 2 + 1; // any two majorities intersect, and a majority of processes is correct
        window = std::clamp<size_t>(WINDOW_BUDGET / n, MIN_WINDOW, MAX_WINDOW);
        maxLag = 4 * window;
        heartbeatEvery = std::clamp<Clock::duration>(HEARTBEAT_PER_PROCESS * static_cast<int>(n), HEARTBEAT_MIN,
                                                     HEARTBEAT_MAX);
        suspectAfter = std::max<Clock::duration>(4 * heartbeatEvery, SUSPECT_MIN);
        totalSlots = config.proposals();
        // Each value prints as at most 10 digits plus a separator, and a decision holds at most ds values.
        lineReserve = 11 * std::clamp<uint64_t>(config.maxDistinct(), 1, 10000000);

        ring.resize(window);
        for (Slot& s : ring) {
            s.responded.assign(n + 1, 0);
            s.contacted.assign(n + 1, 0);
        }
        prefix.assign(n + 1, 0);
        heard.assign(n + 1, 0);
        lastHeard.assign(n + 1, Clock::time_point{});
        out.resize(n + 1);

        fd = socket(AF_INET, SOCK_DGRAM, 0);
        if (fd < 0) {
            throw std::runtime_error("cannot create a UDP socket");
        }
        int bufferBytes = 8 * 1024 * 1024; // capped by net.core.rmem_max / wmem_max
        setsockopt(fd, SOL_SOCKET, SO_RCVBUF, &bufferBytes, static_cast<socklen_t>(sizeof(bufferBytes)));
        setsockopt(fd, SOL_SOCKET, SO_SNDBUF, &bufferBytes, static_cast<socklen_t>(sizeof(bufferBytes)));
        if (bind(fd, reinterpret_cast<const sockaddr*>(&addr[self]), sizeof(sockaddr_in)) < 0) {
            close(fd);
            throw std::runtime_error("cannot bind the UDP socket");
        }
        std::cout << "Lattice agreement: n=" << n << " quorum=" << quorum << " window=" << window
                  << " p=" << totalSlots << "\n" << std::flush;
    }

    ~Engine() {
        if (fd >= 0) {
            close(fd);
        }
    }

    Engine(const Engine&) = delete;
    Engine& operator=(const Engine&) = delete;

    // Runs the protocol until `stopping` is set. Keeps answering other processes after this process has decided
    // all its slots: they may still need its acceptor.
    void run() {
        // Receive up to RECV_BATCH packets per system call.
        std::vector<uint8_t> buffers(RECV_BATCH * RECV_BYTES);
        std::vector<iovec> iov(RECV_BATCH);
        std::vector<mmsghdr> msgs(RECV_BATCH);
        for (size_t i = 0; i < RECV_BATCH; ++i) {
            iov[i].iov_base = buffers.data() + i * RECV_BYTES;
            iov[i].iov_len = RECV_BYTES;
            msgs[i] = mmsghdr{};
            msgs[i].msg_hdr.msg_iov = &iov[i];
            msgs[i].msg_hdr.msg_iovlen = 1;
        }
        Clock::time_point nextTick = Clock::now();
        while (!stopping.load(std::memory_order_relaxed)) {
            Clock::time_point now = Clock::now();
            startSlots(now);
            if (now >= nextTick) {
                onTick(now);
                nextTick = now + TICK;
            }
            const Clock::time_point wake = std::min(nextTick, flushDue(now));
            const auto waitNs = std::chrono::duration_cast<std::chrono::nanoseconds>(wake - now).count();
            const long long ns = std::clamp<long long>(waitNs, 0, 999999999);
            timespec timeout{0, static_cast<long>(ns)};
            pollfd pfd{fd, POLLIN, 0};
            if (ppoll(&pfd, 1, &timeout, nullptr) <= 0) {
                continue;
            }
            now = Clock::now();
            for (unsigned round = 0; round < 8 && !stopping.load(std::memory_order_relaxed); ++round) {
                const int got = recvmmsg(fd, msgs.data(), static_cast<unsigned int>(RECV_BATCH), MSG_DONTWAIT, nullptr);
                if (got <= 0) {
                    break;
                }
                for (int i = 0; i < got; ++i) {
                    const size_t k = static_cast<size_t>(i);
                    handlePacket(buffers.data() + k * RECV_BYTES, msgs[k].msg_len, now);
                }
                if (static_cast<size_t>(got) < RECV_BATCH) {
                    break;
                }
            }
        }
    }

private:
    enum Kind : uint8_t { PROPOSAL = 1, ACK = 2, NACK = 3 };

    // Wire format (native byte order):
    //   packet  = [sender id u16][sender's decided prefix u64][message count u8] message*
    //   message = [kind u8][slot u32][proposal number u32][value count u16][value u32]*
    // A packet with no message is a heartbeat: it only carries the prefix and shows that the sender is alive.
    static constexpr size_t HEADER_BYTES = 2 + 8 + 1;
    static constexpr size_t MSG_HEADER_BYTES = 1 + 4 + 4 + 2;
    static constexpr size_t MAX_MSGS_PER_PACKET = 8;   // project FAQ Q3: at most 8 messages per packet
    static constexpr size_t MAX_PACKET_BYTES = 65000;  // a UDP datagram carries at most 65507 bytes
    static constexpr uint64_t MAX_OUTPUT_BYTES = 64ull * 1024 * 1024; // each output file holds at most 64 MiB
    static constexpr uint64_t DONE = UINT64_MAX;       // prefix of a process that will never propose again

    static constexpr size_t WINDOW_BUDGET = 1024;      // slots in flight per process: about WINDOW_BUDGET / n
    static constexpr size_t MIN_WINDOW = 8;
    static constexpr size_t MAX_WINDOW = 256;

    static constexpr std::chrono::milliseconds TICK{10};      // retransmission, heartbeat and cleanup timer
    // A packet that is not full waits up to 1/16 of the round-trip time for more messages, within these bounds:
    // 0.5 ms on a fast network, up to 20 ms when packets take hundreds of milliseconds anyway.
    static constexpr std::chrono::microseconds HOLD_MIN{500};
    static constexpr std::chrono::milliseconds HOLD_MAX{20};
    static constexpr std::chrono::milliseconds RTO_MIN{100};  // first resend of an unanswered proposal, at least
    static constexpr std::chrono::milliseconds RTO_MAX{2000}; // backoff cap
    // Heartbeats go on idle links only. Every process sends one to every idle peer, n * (n - 1) per interval in
    // all, so the interval grows with n: total heartbeat traffic stays about 40 packets per second per process.
    // (With 32 processes and a fixed 200 ms, heartbeats alone would be 5,000 packets per second, a whole netem
    // queue's worth.) A process not heard from for 4 intervals is suspected: not waited for (see lagFloor).
    static constexpr std::chrono::milliseconds HEARTBEAT_PER_PROCESS{25};
    static constexpr std::chrono::milliseconds HEARTBEAT_MIN{200};
    static constexpr std::chrono::milliseconds HEARTBEAT_MAX{1500};
    static constexpr std::chrono::milliseconds SUSPECT_MIN{1000};

    // Proposer state of one of our slots. inUse && active: still proposing; inUse && !active: decided, waiting
    // for the slots before it so that the decision can be written in order.
    struct Slot {
        bool inUse = false;
        bool active = false;
        uint64_t slot = 0;
        uint32_t pn = 0;                 // active proposal number (round)
        Set value;                       // proposed in round pn; decided as is
        Set extra;                       // values learned from this round's NACKs, proposed in the next round
        size_t acks = 0, nacks = 0;
        std::vector<uint8_t> responded;  // per process id: answered round pn
        std::vector<uint8_t> contacted;  // per process id: was sent round pn when it started
        Clock::time_point sentAt;        // when round pn started
        Clock::time_point nextResend;
        Clock::duration rto{};
        uint32_t retries = 0;            // resends in round pn
    };

    struct Outbox {
        std::vector<uint8_t> buf;
        size_t count = 0;                // messages in buf
        Clock::time_point lastSend;      // for heartbeats
        Clock::time_point firstQueued;   // when the first message of buf was added
    };

    ConfigReader& config;
    Logger& logger;
    const std::atomic<bool>& stopping;

    size_t n = 0;
    uint16_t self = 0;
    size_t quorum = 0;
    std::vector<sockaddr_in> addr;       // by process id (index 0 unused)
    int fd = -1;

    // proposer
    size_t window = 0;
    uint64_t maxLag = 0;                 // never start a slot this far ahead of a live process's prefix
    uint64_t totalSlots = 0;
    std::vector<Slot> ring;              // slot s lives in ring[s % window]
    uint64_t nextSlot = 0;               // next slot to start
    uint64_t logged = 0;                 // decisions written = our decided prefix
    bool proposing = true;               // false once the config is exhausted or the output is full
    bool announcedDone = false;
    uint64_t bytesLogged = 0;
    uint64_t lineReserve = 0;            // upper bound on one decision line

    Clock::duration heartbeatEvery{};    // see HEARTBEAT_PER_PROCESS
    Clock::duration suspectAfter{};

    // smoothed round-trip time of proposals, for the retransmission timer
    Clock::duration srtt{};
    Clock::duration rttvar{};            // mean deviation of the round-trip time
    bool haveRtt = false;
    Clock::duration rtoBackoff{};        // raised by timeouts, see initialRto
    uint32_t resendShare = 0;            // share of recent rounds that needed a resend, in 1/1024 (see lossy)
    Clock::duration holdFor = HOLD_MIN;  // see HOLD_MIN

    // acceptor: accepted value per slot, kept until every process has decided the slot
    std::unordered_map<uint32_t, Set> accepted;
    uint64_t gcFloor = 0;                // every slot below has been decided by every process: state freed

    // what we know about the other processes
    std::vector<uint64_t> prefix;        // highest decided prefix each process reported
    std::vector<uint8_t> heard;
    std::vector<Clock::time_point> lastHeard;
    std::vector<Outbox> out;

    // send queue, drained with sendmmsg
    static constexpr size_t SEND_BATCH = 64;
    static constexpr size_t RECV_BATCH = 32;
    static constexpr size_t RECV_BYTES = 65536;
    std::vector<std::vector<uint8_t>> sendBufs = std::vector<std::vector<uint8_t>>(SEND_BATCH);
    std::vector<size_t> sendDest = std::vector<size_t>(SEND_BATCH);
    std::vector<iovec> sendIov = std::vector<iovec>(SEND_BATCH);
    std::vector<mmsghdr> sendMsgs = std::vector<mmsghdr>(SEND_BATCH);
    size_t queued = 0;

    Set rx, diffScratch, unionScratch;
    const Set none;

    bool done() const { return !proposing && logged == nextSlot; }
    uint64_t reportedPrefix() const { return done() ? DONE : logged; }

    // ---- proposer --------------------------------------------------------------------------------------

    // Starts as many new slots as the window, the flow control and the output limit allow.
    void startSlots(Clock::time_point now) {
        if (!proposing) {
            return;
        }
        const uint64_t limit = lagFloor(now) + maxLag;
        while (nextSlot < totalSlots && nextSlot - logged < window && nextSlot < limit) {
            if (bytesLogged + lineReserve > MAX_OUTPUT_BYTES) {
                proposing = false; // not even one more decision is guaranteed to fit
                break;
            }
            if (bytesLogged + (nextSlot - logged + 1) * lineReserve > MAX_OUTPUT_BYTES) {
                break; // wait until decisions in flight are written and their exact size is known
            }
            Slot& s = ring[nextSlot % window];
            if (!config.next(s.value)) {
                proposing = false; // fewer proposal lines than p
                break;
            }
            s.inUse = true;
            s.active = true;
            s.slot = nextSlot;
            s.pn = 0;
            s.extra.clear();
            ++nextSlot;
            propose(s, now);
        }
        if (nextSlot >= totalSlots) {
            proposing = false;
        }
        logReady(); // a process with nothing left to propose reports DONE
    }

    // The lowest decided prefix among this process and the processes heard from recently. Waiting for a
    // process we have not heard from in suspectAfter would block forever if it crashed, so it is left out: this
    // bounds how far a live process can fall behind (and so the acceptor state kept for it) without ever
    // waiting for a crashed one.
    uint64_t lagFloor(Clock::time_point now) const {
        uint64_t floor = logged;
        for (size_t j = 1; j <= n; ++j) {
            if (j != self && isAlive(j, now)) {
                floor = std::min(floor, prefix[j]);
            }
        }
        return floor;
    }

    // Starts round pn + 1 of slot s with s.value (Algorithm 1, lines 7-13 and 19-23).
    //
    // First, s.value takes in everything our own acceptor has accepted in this slot. Those are values other
    // processes proposed in this slot, so validity still holds, and consistency does not depend on what a
    // proposer proposes (any two ACK quorums share an acceptor, whose accepted value only grows). It saves rounds:
    // a proposal that already contains what the acceptors hold is ACKed instead of NACKed.
    void propose(Slot& s, Clock::time_point now) {
        const auto known = accepted.find(static_cast<uint32_t>(s.slot));
        if (known != accepted.end() && !isSubset(known->second, s.value)) {
            unionInto(s.value, known->second, unionScratch);
        }
        ++s.pn;
        s.acks = 0;
        s.nacks = 0;
        std::fill(s.responded.begin(), s.responded.end(), 0);
        std::fill(s.contacted.begin(), s.contacted.end(), 0);
        s.sentAt = now;
        s.retries = 0;
        s.rto = initialRto();
        s.nextResend = now + s.rto;
        sendToQuorum(s, now);
        // Our own acceptor answers without the network.
        Set diff;
        const bool ack = accept(static_cast<uint32_t>(s.slot), s.value, diff);
        onResponse(self, s.slot, s.pn, ack, diff, now);
    }

    // Retransmission timeout of a new round, as TCP computes it: smoothed round-trip time + 4 times its mean
    // deviation, between RTO_MIN and RTO_MAX. A timeout also raises rtoBackoff, which new rounds respect until
    // rounds complete without resends again. Without it, a timeout shorter than the real round trip would never
    // correct itself: every round would be resent before its answers arrive, and a resent round gives no sample.
    Clock::duration initialRto() const {
        const Clock::duration estimate = haveRtt ? srtt + 4 * rttvar : RTO_MIN;
        return std::clamp<Clock::duration>(std::max(estimate, rtoBackoff), RTO_MIN, RTO_MAX);
    }

    // Sends the proposal to quorum - 1 other processes (plus a few spares, below): with our own acceptor that is
    // enough answers to decide. Which processes depends on the slot, so every acceptor gets the same share of the work, and
    // processes we have not heard from lately are skipped while enough others are left. If an answer is missing
    // when the retransmission timer fires, onTick sends the proposal to every process that has not answered,
    // so a crashed or slow process delays a decision by one timeout, never forever. Safety does not depend on
    // who receives a proposal: a decision still needs ACKs from a majority.
    void sendToQuorum(Slot& s, Clock::time_point now) {
        const size_t others = n - 1;
        // A few spare acceptors let the round finish with the fastest majority of answers, so one straggler (a
        // process the CPU has not run yet) costs nothing instead of a timeout: n/32 spares, none below 32
        // processes. On a lossy network (many recent rounds needed a resend) everyone is asked, so lost packets
        // cost nothing either.
        const size_t base = quorum - 1;
        if (base == 0) {
            return;
        }
        const size_t want = lossy() ? others : std::min(others, base + base / 16);
        const size_t start = static_cast<size_t>((s.slot * want) % others);
        size_t picked = 0;
        for (unsigned pass = 0; pass < 2 && picked < want; ++pass) {
            for (size_t i = 0; i < others && picked < want; ++i) {
                size_t j = (start + i) % others + 1; // the others' ids, skipping self
                if (j >= self) {
                    ++j;
                }
                if (isAlive(j, now) == (pass == 0)) {
                    enqueue(j, PROPOSAL, s.slot, s.pn, s.value, now);
                    s.contacted[j] = 1;
                    ++picked;
                }
            }
        }
    }

    bool lossy() const { return resendShare > 1024u / 8; }

    bool isAlive(size_t j, Clock::time_point now) const { return heard[j] && now - lastHeard[j] < suspectAfter; }

    // An ACK or NACK for (slot, pn) from process `from` (Algorithm 1, lines 14-26).
    void onResponse(size_t from, uint64_t slot, uint32_t pn, bool ack, const Set& diff, Clock::time_point now) {
        Slot& s = ring[slot % window];
        if (!s.inUse || !s.active || s.slot != slot || s.pn != pn || s.responded[from]) {
            return; // an older round, a decided slot, or a second copy of an answer already counted
        }
        s.responded[from] = 1;
        if (from != self && s.retries == 0) {
            // Round-trip sample (only from rounds never resent, so the answer surely belongs to the first copy).
            const Clock::duration sample = now - s.sentAt;
            if (haveRtt) {
                const Clock::duration error = sample - srtt;
                srtt += error / 8;
                rttvar += ((error < Clock::duration::zero() ? -error : error) - rttvar) / 4;
            } else {
                srtt = sample;
                rttvar = sample / 2;
                haveRtt = true;
            }
            holdFor = std::clamp<Clock::duration>(srtt / 16, HOLD_MIN, HOLD_MAX);
        }
        if (ack) {
            ++s.acks;
        } else {
            ++s.nacks;
            unionInto(s.extra, diff, unionScratch);
        }
        const bool roundOver = s.acks >= quorum || (s.nacks > 0 && s.acks + s.nacks >= quorum);
        if (roundOver) {
            if (s.retries == 0) {
                rtoBackoff -= rtoBackoff / 16; // rounds complete without resends: let the timeout come back down
            }
            // moving average of the share of rounds that needed a resend, in 1/1024
            resendShare = resendShare - resendShare / 16 + (s.retries > 0 ? 1024u / 16 : 0u);
        }
        if (s.nacks > 0 && s.acks + s.nacks >= quorum) {
            // Refine: propose the union in a new round. Checked first, so a round with a NACK never decides,
            // and the decided value is exactly the value the ACKs accepted.
            unionInto(s.value, s.extra, unionScratch);
            s.extra.clear();
            propose(s, now);
        } else if (s.acks >= quorum) {
            s.active = false; // decided s.value
            logReady();
        }
    }

    // Writes every decision whose predecessors are all written.
    void logReady() {
        while (logged < nextSlot) {
            Slot& s = ring[logged % window];
            if (!s.inUse || s.active || s.slot != logged) {
                break;
            }
            const uint64_t bytes = lineBytes(s.value);
            if (bytesLogged + bytes > MAX_OUTPUT_BYTES) {
                abandonAll(); // cannot happen with valid input (lineReserve), but never exceed the limit
                break;
            }
            logger.logDecision(s.value);
            bytesLogged += bytes;
            s.inUse = false;
            s.value.clear();
            s.extra.clear();
            ++logged;
        }
        if (done() && !announcedDone) {
            announcedDone = true;
            std::cout << "Decided " << logged << " of " << totalSlots << " slots.\n" << std::flush;
        }
    }

    // Stops proposing for good: slots not decided yet are given up (they are never written).
    void abandonAll() {
        proposing = false;
        for (uint64_t s = logged; s < nextSlot; ++s) {
            ring[s % window].inUse = false;
            ring[s % window].active = false;
        }
        nextSlot = logged;
    }

    static uint64_t lineBytes(const Set& values) {
        uint64_t bytes = values.empty() ? 1 : values.size(); // separators and the newline
        for (uint32_t v : values) {
            do {
                ++bytes;
                v /= 10;
            } while (v != 0);
        }
        return bytes;
    }

    // ---- acceptor (Algorithm 2) ------------------------------------------------------------------------

    // Returns true (ACK) if the accepted value is a subset of `values`; otherwise merges `values` into it and
    // returns false (NACK) with `diff` = what the proposer is missing (accepted \ values). The NACK carries only
    // that difference: the proposer's union with it equals its union with the whole accepted value.
    bool accept(uint32_t slot, const Set& values, Set& diff) {
        Set& acc = accepted[slot];
        if (isSubset(acc, values)) {
            acc = values;
            return true;
        }
        diff.clear();
        std::set_difference(acc.begin(), acc.end(), values.begin(), values.end(), std::back_inserter(diff));
        unionInto(acc, values, unionScratch);
        return false;
    }

    void onProposal(size_t from, uint32_t slot, uint32_t pn, const Set& values, Clock::time_point now) {
        if (slot < gcFloor) {
            return; // every process has decided this slot: a late copy, nobody waits for the answer
        }
        if (accept(slot, values, diffScratch)) {
            enqueue(from, ACK, slot, pn, none, now);
        } else {
            enqueue(from, NACK, slot, pn, diffScratch, now);
        }
    }

    // Frees the acceptor state of every slot that all processes have decided. A process that crashed never
    // reports again, so its slots are kept: the project only runs short tests with crashes (FAQ Q34).
    void collectGarbage() {
        uint64_t floor = reportedPrefix();
        for (size_t j = 1; j <= n; ++j) {
            if (j != self) {
                floor = std::min(floor, prefix[j]);
            }
        }
        if (floor <= gcFloor) {
            return;
        }
        if (floor - gcFloor <= accepted.size()) {
            for (uint64_t s = gcFloor; s < floor; ++s) {
                accepted.erase(static_cast<uint32_t>(s));
            }
        } else {
            for (auto it = accepted.begin(); it != accepted.end();) {
                it = (it->first < floor) ? accepted.erase(it) : std::next(it);
            }
        }
        gcFloor = floor;
    }

    // ---- network ---------------------------------------------------------------------------------------

    void handlePacket(const uint8_t* p, size_t len, Clock::time_point now) {
        if (len < HEADER_BYTES) {
            return;
        }
        uint16_t from = 0;
        uint64_t reported = 0;
        std::memcpy(&from, p, sizeof(from));
        std::memcpy(&reported, p + 2, sizeof(reported));
        const size_t count = p[10];
        if (from == 0 || from > n || from == self) {
            return;
        }
        heard[from] = 1;
        lastHeard[from] = now;
        prefix[from] = std::max(prefix[from], reported);

        size_t off = HEADER_BYTES;
        for (size_t i = 0; i < count; ++i) {
            if (len - off < MSG_HEADER_BYTES) {
                return;
            }
            const uint8_t kind = p[off];
            uint32_t slot = 0, pn = 0;
            uint16_t size = 0;
            std::memcpy(&slot, p + off + 1, sizeof(slot));
            std::memcpy(&pn, p + off + 5, sizeof(pn));
            std::memcpy(&size, p + off + 9, sizeof(size));
            off += MSG_HEADER_BYTES;
            const size_t bytes = size_t{size} * sizeof(uint32_t);
            if (len - off < bytes) {
                return;
            }
            rx.resize(size);
            if (bytes > 0) {
                std::memcpy(rx.data(), p + off, bytes);
            }
            off += bytes;
            if (kind == PROPOSAL) {
                onProposal(from, slot, pn, rx, now);
            } else if (kind == ACK || kind == NACK) {
                onResponse(from, slot, pn, kind == ACK, rx, now);
            }
        }
    }

    // Appends a message to the packet being built for `to`; sends the packet when it is full.
    void enqueue(size_t to, Kind kind, uint64_t slot, uint32_t pn, const Set& values, Clock::time_point now) {
        Outbox& o = out[to];
        const size_t bytes = MSG_HEADER_BYTES + values.size() * sizeof(uint32_t);
        if (o.count > 0 && o.buf.size() + bytes > MAX_PACKET_BYTES) {
            flush(to, now);
        }
        if (o.count == 0) {
            o.buf.resize(HEADER_BYTES);
            o.firstQueued = now;
        }
        const size_t off = o.buf.size();
        o.buf.resize(off + bytes);
        uint8_t* q = o.buf.data() + off;
        const uint32_t slot32 = static_cast<uint32_t>(slot);
        const uint16_t size = static_cast<uint16_t>(values.size());
        q[0] = kind;
        std::memcpy(q + 1, &slot32, sizeof(slot32));
        std::memcpy(q + 5, &pn, sizeof(pn));
        std::memcpy(q + 9, &size, sizeof(size));
        if (!values.empty()) {
            std::memcpy(q + MSG_HEADER_BYTES, values.data(), values.size() * sizeof(uint32_t));
        }
        if (++o.count == MAX_MSGS_PER_PACKET) {
            flush(to, now);
        }
    }

    void writeHeader(uint8_t* buf, size_t count) const {
        const uint64_t reported = reportedPrefix();
        std::memcpy(buf, &self, sizeof(self));
        std::memcpy(buf + 2, &reported, sizeof(reported));
        buf[10] = static_cast<uint8_t>(count);
    }

    // Moves the packet being built for `to` to the send queue (swapping buffers: no copy).
    void flush(size_t to, Clock::time_point now) {
        Outbox& o = out[to];
        if (o.count == 0) {
            return;
        }
        writeHeader(o.buf.data(), o.count);
        queuePacket(to, o.buf);
        o.count = 0;
        o.lastSend = now;
    }

    // Sends every packet that is full or has waited holdFor. Returns when the next waiting packet is due.
    // Holding a packet that is not full a little lets more messages join it: the processes share two cores,
    // and the kernel's cost per packet, not the bytes, is what limits throughput.
    Clock::time_point flushDue(Clock::time_point now) {
        Clock::time_point next = Clock::time_point::max();
        for (size_t j = 1; j <= n; ++j) {
            const Outbox& o = out[j];
            if (o.count == 0) {
                continue;
            }
            if (now - o.firstQueued >= holdFor) {
                flush(j, now);
            } else {
                next = std::min(next, o.firstQueued + holdFor);
            }
        }
        sendQueued();
        return next;
    }

    void flushAll(Clock::time_point now) {
        for (size_t j = 1; j <= n; ++j) {
            flush(j, now);
        }
        sendQueued();
    }

    void sendHeartbeat(size_t to, Clock::time_point now) {
        std::vector<uint8_t> packet(HEADER_BYTES);
        writeHeader(packet.data(), 0);
        queuePacket(to, packet);
        out[to].lastSend = now;
    }

    // Takes the bytes of `packet` (leaving it empty) and queues them for `to`.
    void queuePacket(size_t to, std::vector<uint8_t>& packet) {
        if (queued == SEND_BATCH) {
            sendQueued();
        }
        sendBufs[queued].swap(packet);
        packet.clear();
        sendDest[queued] = to;
        ++queued;
    }

    // Sends every queued packet, up to SEND_BATCH per system call. UDP may drop packets anyway: one that cannot
    // be sent is dropped too, and the retransmission timer covers it.
    void sendQueued() {
        if (queued == 0) {
            return;
        }
        for (size_t i = 0; i < queued; ++i) {
            sendIov[i].iov_base = sendBufs[i].data();
            sendIov[i].iov_len = sendBufs[i].size();
            sendMsgs[i] = mmsghdr{};
            sendMsgs[i].msg_hdr.msg_name = &addr[sendDest[i]];
            sendMsgs[i].msg_hdr.msg_namelen = sizeof(sockaddr_in);
            sendMsgs[i].msg_hdr.msg_iov = &sendIov[i];
            sendMsgs[i].msg_hdr.msg_iovlen = 1;
        }
        size_t sent = 0;
        while (sent < queued) {
            const int r = sendmmsg(fd, sendMsgs.data() + sent, static_cast<unsigned int>(queued - sent), 0);
            if (r <= 0) {
                break;
            }
            sent += static_cast<size_t>(r);
        }
        queued = 0;
    }

    // Every TICK: resend unanswered proposals, send heartbeats on idle links, free decided slots.
    void onTick(Clock::time_point now) {
        for (uint64_t k = logged; k < nextSlot; ++k) {
            Slot& s = ring[k % window];
            if (!s.inUse || !s.active || s.slot != k || now < s.nextResend) {
                continue;
            }
            // First resend: to the processes that were asked and did not answer (lost packet, busy process).
            // Later resends: to every process that has not answered, so a crashed one is replaced.
            for (size_t j = 1; j <= n; ++j) {
                if (j != self && !s.responded[j] && (s.retries > 0 || s.contacted[j])) {
                    enqueue(j, PROPOSAL, s.slot, s.pn, s.value, now);
                }
            }
            if (s.retries == 0) {
                rtoBackoff = std::max(rtoBackoff, std::min<Clock::duration>(2 * s.rto, RTO_MAX));
            }
            ++s.retries;
            s.rto = std::min<Clock::duration>(s.rto * 2, RTO_MAX);
            s.nextResend = now + s.rto;
        }
        flushAll(now);
        // A process with nothing left to propose only needs to show that it is alive and DONE: less often.
        const Clock::duration heartbeat = done() ? 2 * heartbeatEvery : heartbeatEvery;
        for (size_t j = 1; j <= n; ++j) {
            if (j != self && now - out[j].lastSend >= heartbeat) {
                sendHeartbeat(j, now);
            }
        }
        sendQueued();
        collectGarbage();
    }
};

} // namespace la
