#pragma once

#include <functional>
#include <mutex>
#include <unordered_map>
#include <unordered_set>
#include <vector>

#include "urb.hpp"

// FIFO-order uniform reliable broadcast: URB plus per-sender reordering.
class FifoBroadcast {

public:
    using DeliverCallback = std::function<void(unsigned long origSender, int seqNr)>;

    // Registers itself as URB's delivery callback.
    explicit FifoBroadcast(UniformReliableBroadcast& urbLayer) : urb(urbLayer) {
        urb.setDeliverCallback([this](unsigned long origSender, int seqNr) {
            onUrbDeliver(origSender, seqNr);
        });
    }

    // The URB callback captures `this`, so a FIFO must stay where it was constructed.
    FifoBroadcast(const FifoBroadcast&) = delete;
    FifoBroadcast& operator=(const FifoBroadcast&) = delete;

    // Must be called before the PerfectLink is started.
    void setDeliverCallback(DeliverCallback callback){
        deliverCallback = std::move(callback);
    }

    void broadcast(int seqNr){
        urb.broadcast(seqNr);
    }

private:
    UniformReliableBroadcast& urb;
    DeliverCallback deliverCallback;

    std::unordered_map<unsigned long, int> last_delivered;               // last seqNr to be delivered, per sender
    std::unordered_map<unsigned long, std::unordered_set<int>> holding;  // URB-delivered, waiting for a gap
    std::mutex mtx;

    void onUrbDeliver(unsigned long origSender, int seqNr){
        std::vector<int> ready;
        {
            std::lock_guard<std::mutex> lock(mtx);
            int& nextSeq = last_delivered[origSender];
            std::unordered_set<int>& held = holding[origSender];
            held.insert(seqNr);
            while(held.erase(nextSeq+1) > 0){
                ready.push_back(nextSeq+1);
                ++nextSeq;
            }
            for(int k : ready){
                deliverCallback(origSender, k);
            }
        }
        
    }
};
