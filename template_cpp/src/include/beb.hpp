#pragma once

#include <functional>
#include <string>
#include <vector>

#include "plink.hpp"

class BestEffortBroadcast {

public:
    using DeliverCallback = std::function<void(unsigned long senderId, unsigned long origSender, int seqNr)>;

    // Registers itself as the PerfectLink's delivery callback. Does not start the link:
    // main starts it once every layer above has registered its callback too.
    BestEffortBroadcast(PerfectLink& link, const std::vector<unsigned long>& processIds, unsigned long selfId) :
            pl(link), processIds(processIds), selfId(selfId) {
            pl.setDeliverCallback([this](unsigned long senderId, unsigned long origSender, int seqNr) {
                onPlDeliver(senderId, origSender, seqNr);
            });
    }

    // The PL callback captures `this`, so a BEB must stay where it was constructed.
    BestEffortBroadcast(const BestEffortBroadcast&) = delete;
    BestEffortBroadcast& operator=(const BestEffortBroadcast&) = delete;

    // Must be called before the PerfectLink is started.
    void setDeliverCallback(DeliverCallback callback){
        deliverCallback = std::move(callback);
    }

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
