#pragma once

#include <cstddef>
#include <functional>
#include <mutex>
#include <unordered_map>
#include <unordered_set>

#include "beb.hpp"
#include "utils.hpp"

// Majority-Ack Uniform Reliable Broadcast (Algorithm 3.5, Cachin/Guerraoui/Rodrigues).
// Needs n = 2f+1 and no failure detector: m is delivered once more than n/2 processes are known to have it.
class UniformReliableBroadcast {

public:
    using DeliverCallback = std::function<void(unsigned long origSender, int seqNr)>;

    // Registers itself as BEB's delivery callback.
    UniformReliableBroadcast(BestEffortBroadcast& bebLayer, size_t numProcesses, unsigned long selfId) :
            beb(bebLayer), numProcesses(numProcesses), selfId(selfId) {
        beb.setDeliverCallback([this](unsigned long senderId, unsigned long origSender, int seqNr) {
            onBebDeliver(senderId, origSender, seqNr);
        });
    }

    // The BEB callback captures `this`, so a URB must stay where it was constructed.
    UniformReliableBroadcast(const UniformReliableBroadcast&) = delete;
    UniformReliableBroadcast& operator=(const UniformReliableBroadcast&) = delete;

    // Must be called before the PerfectLink is started.
    void setDeliverCallback(DeliverCallback callback){
        deliverCallback = std::move(callback);
    }

    void broadcast(int seqNr){
        {
            std::lock_guard<std::mutex> lock(mtx);
            // We are the author: mark it relayed so we never relay our own message a second time.
            state[msgId(selfId, seqNr)].relayed = true;
        }
        // Outside the lock: BEB delivers to us synchronously, which re-enters onBebDeliver on this thread.
        beb.broadcast(selfId, seqNr);
    }

private:
    struct MsgState {
        std::unordered_set<unsigned long> ackedBy; // processes we have received m from, self included
        bool relayed = false;
    };

    BestEffortBroadcast& beb;
    size_t numProcesses;
    unsigned long selfId;
    DeliverCallback deliverCallback;

    // Only messages not yet delivered have a state. Once m is delivered it has been relayed too (we relay on
    // first sight), so later copies of m can change nothing: all we keep is the fact that it was delivered.
    std::unordered_map<Utils::MsgKey, MsgState> state;          // keyed by message identity (origSender, seqNr)
    std::unordered_map<unsigned long, Utils::SeqTracker> deliveredFrom; // per origSender
    std::mutex mtx;

    // A message's identity is (origSender, seqNr). The id field of the packed key is unused here.
    static Utils::MsgKey msgId(unsigned long origSender, int seqNr){
        return Utils::packKey(0, origSender, seqNr);
    }

    void onBebDeliver(unsigned long senderId, unsigned long origSender, int seqNr){
        bool relay = false;
        bool deliver = false;
        {
            std::lock_guard<std::mutex> lock(mtx);
            if(deliveredFrom[origSender].contains(seqNr)){
                return; // already delivered (and so already relayed)
            }
            const Utils::MsgKey id = msgId(origSender, seqNr);
            MsgState& st = state[id];
            st.ackedBy.insert(senderId);
            if(!st.relayed){
                st.relayed = true;
                relay = true;
            }
            if(st.ackedBy.size() > numProcesses / 2){
                deliver = true;
                state.erase(id); // st dangles from here on
                deliveredFrom[origSender].insert(seqNr);
            }
        }
        // Decide under the lock, act outside it: relaying re-enters onBebDeliver (self-delivery).
        if(relay){
            beb.broadcast(origSender, seqNr);
        }
        if(deliver){
            deliverCallback(origSender, seqNr);
        }
    }
};
