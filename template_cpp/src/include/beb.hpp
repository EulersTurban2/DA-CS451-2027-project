#pragma once

#include <functional>
#include <string>
#include <vector>

#include "plink.hpp"

class BestEffortBroadcast {

public:
    using DeliverCallback = std::function<void(unsigned long senderId, unsigned long origSender, int seqNr)>;

    BestEffortBroadcast(PerfectLink& link, const std::vector<unsigned long>& processIds,
                        unsigned long selfId, DeliverCallback callback) :
            pl(link), processIds(processIds), selfId(selfId), deliverCallback(std::move(callback)) {
            pl.setDeliverCallback([this](unsigned long senderId, unsigned long origSender, int seqNr) {
                onPlDeliver(senderId, origSender, seqNr);
            });
            pl.start();
    }

    // The PL callback captures `this`, so a BEB must stay where it was constructed.
    BestEffortBroadcast(const BestEffortBroadcast&) = delete;
    BestEffortBroadcast& operator=(const BestEffortBroadcast&) = delete;

    void broadcast(unsigned long origSender, int seqNr){
        for(unsigned long id : processIds){
            if(id == selfId) continue;
            pl.send(id, origSender, seqNr, "");
        }
        // Deliver to ourselves through the same upward path as network deliveries.
        deliverCallback(selfId, origSender, seqNr);
    }

private:
    PerfectLink& pl;
    std::vector<unsigned long> processIds;
    unsigned long selfId;
    DeliverCallback deliverCallback;

    void onPlDeliver(unsigned long senderId, unsigned long origSender, int seqNr){
        deliverCallback(senderId, origSender, seqNr);
    }
};
