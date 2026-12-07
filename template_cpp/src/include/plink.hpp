#pragma once

#include <algorithm>
#include <arpa/inet.h>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstring>
#include <netinet/in.h>
#include <string>
#include <mutex>
#include <functional>
#include <thread>
#include <unordered_map>
#include <iostream>

#include "udpsocket.hpp"
#include "utils.hpp"


#define DEBUG 0

class PerfectLink{

public:
    PerfectLink(UDPSocket& socket, std::function<void(unsigned long senderId, unsigned long origSender, int seqNr)> callback, 
    const std::unordered_map<unsigned long, sockaddr_in>& processIdToAddress, unsigned long processId) : 
            udpSocket(socket), deliverCallback(callback), processIdToAddress(processIdToAddress), processId(processId) {}
    ~PerfectLink() {
        stop();
    }

    // Must be called before start(): the receive thread reads deliverCallback without a lock.
    void setDeliverCallback(std::function<void(unsigned long senderId, unsigned long origSender, int seqNr)> callback){
        deliverCallback = std::move(callback);
    }

    // Queues (origSender, seqNr) for receiverId. The sender thread transmits it, batched with whatever
    // else is queued for the same destination. The message string is not transmitted: receivers never read it.
    void send(unsigned long receiverId, unsigned long origSender, int seqNr, const std::string& /*message*/){
        Utils::MsgKey key = Utils::packKey(receiverId, origSender, seqNr);
        {
            std::lock_guard<std::mutex> lock(mtx);
            pendingMessages[key] = FIRST_RETRANSMIT_ROUNDS;
            wheel[(round + FIRST_RETRANSMIT_ROUNDS) % WHEEL_SLOTS].push_back(key);
            outbox[receiverId].push_back(key);
        }
        outboxCv.notify_one();
    }

    // Drains the outbox in batches. While it is busy in sendto(), new messages pile up in the outbox,
    // so batches grow by themselves under load and stay small (low latency) when the load is light.
    void senderLoop(){
        while(!stopRetransmission.load()){
            std::unordered_map<unsigned long, std::vector<Utils::MsgKey>> toSend;
            {
                std::unique_lock<std::mutex> lock(mtx);
                // Timed wait: stopRetransmission is set without a notify.
                outboxCv.wait_for(lock, std::chrono::milliseconds(50), [this] { return !outbox.empty(); });
                toSend = outbox;
                outbox.clear();
            }
            for(const auto& [dest, keys] : toSend){
                for(size_t from = 0; from < keys.size(); from += MAX_BATCH){
                    sendBatch(dest, keys, from, std::min(keys.size(), from + MAX_BATCH));
                }
            }
        }
    }


    void retransmissionLoop(){
        while(!stopRetransmission.load()){
            // Snapshot under the lock, send outside it: sendto() is slow, and holding mtx for the
            // whole round would block receive() and send() until every retransmission is out.
            std::unordered_map<unsigned long, std::vector<Utils::MsgKey>> groups;
            {
                std::lock_guard<std::mutex> lock(mtx);
                ++round;
                // Only the entries due this round, not every pending one: scanning all of them under mtx
                // every 100 ms was the most expensive thing PerfectLink did, and it blocked receive().
                std::vector<Utils::MsgKey> due;
                due.swap(wheel[round % WHEEL_SLOTS]);
                for(Utils::MsgKey entry : due){
                    auto it = pendingMessages.find(entry);
                    if(it == pendingMessages.end()){
                        continue; // ACKed since it was scheduled
                    }
                    groups[Utils::keyId(entry)].push_back(entry);
                    // Exponential backoff: wait 2, 4, then 8 rounds (200 ms ... 800 ms) between copies.
                    // Under load the ACK is usually just late, not lost; resending at a fixed rate would add
                    // duplicates to the very queues that are delaying it. Also limits what a crashed
                    // destination, which never ACKs, costs us.
                    it->second = std::min(it->second * 2, MAX_RETRANSMIT_ROUNDS);
                    wheel[(round + it->second) % WHEEL_SLOTS].push_back(entry);
                }
            }
            for(const auto& [dest, keys] : groups){
                for(size_t from = 0; from < keys.size(); from += MAX_BATCH){
                    sendBatch(dest, keys, from, std::min(keys.size(), from + MAX_BATCH));
                }
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(100));
        }
    }

    void stopRetransmissionLoop(){
        stopRetransmission.store(true);
    }

    void receive(){
        sockaddr_in sender{};
        uint8_t buffer[RECV_BUFFER_SIZE]{};
        size_t bufferSize = sizeof(buffer);
        while(!stopRetransmission.load()){
            ssize_t receivedBytes = udpSocket.receive(sender, buffer, bufferSize);
            #if DEBUG 
            std::cout << "Received " << receivedBytes << " bytes from " << inet_ntoa(sender.sin_addr) << ":" << ntohs(sender.sin_port) << "\n";
            #endif
            if(receivedBytes > 0){
                uint8_t count = buffer[1];
                if(static_cast<size_t>(receivedBytes) < PACKET_HEADER + count*ENTRY_SIZE){
                    continue; // truncated or garbage packet
                }
                if(buffer[0] == 1){
                    //ACK: [1][count][ackSender] then [origSender, seq] x count
                    unsigned long ackSender = *reinterpret_cast<unsigned long*>(buffer + 2);
                    std::lock_guard<std::mutex> lock(mtx);
                    for(size_t i = 0; i < count; i++){
                        size_t off = PACKET_HEADER + i*ENTRY_SIZE;
                        unsigned long origSender = *reinterpret_cast<unsigned long*>(buffer + off);
                        int seqNr = *reinterpret_cast<int*>(buffer + off + sizeof(unsigned long));
                        pendingMessages.erase(Utils::packKey(ackSender, origSender, seqNr));
                    }
                }
                else{
                    //Message
                    unsigned long senderId = *reinterpret_cast<unsigned long*>(buffer + 2);
                    std::vector<Utils::MsgKey> toAck;
                    std::vector<Utils::MsgKey> toDeliver;
                    {
                        std::lock_guard<std::mutex> lock(mtx);
                    
                        for(int i = 0; i < count;i++){
                            unsigned long off = i*ENTRY_SIZE;
                            unsigned long origSender = *reinterpret_cast<unsigned long*>(buffer + 2 + sizeof(unsigned long) + off);
                            int seqNr = *reinterpret_cast<int*>(buffer + 2 + sizeof(unsigned long) + off + sizeof(unsigned long));
                            auto deliveredKey = Utils::packKey(senderId, origSender, seqNr);
                            // One stream per (sender, origSender): seqNr 0 in the key selects the stream.
                            if(delivered[Utils::packKey(senderId, origSender, 0)].insert(seqNr)){
                                toDeliver.push_back(deliveredKey);
                            }
                            toAck.push_back(deliveredKey);
                        }
                    }
                    // One ACK packet for the whole data packet, sent before delivering: delivering may relay
                    // to every process (slow), and a late ACK only triggers needless retransmissions.
                    std::vector<uint8_t> ack = encodePacket(1, toAck, 0, toAck.size());
                    udpSocket.send(sender, ack.data(), ack.size());

                    for(auto& delivery: toDeliver){
                        auto _senderId = Utils::keyId(delivery);
                        auto origId = Utils::keyOrig(delivery);
                        auto seqNr = Utils::keySeq(delivery);
                        deliverCallback(_senderId,origId,seqNr);
                    }

                }
            } else if(receivedBytes < 0){
                continue; // Error occurred, continue to the next iteration
            }
        }
    }


    void start(){
        receiveThread = std::thread(&PerfectLink::receive, this);
        retransmissionThread = std::thread(&PerfectLink::retransmissionLoop, this);
        senderThread = std::thread(&PerfectLink::senderLoop, this);
    }

    void stop(){
        stopRetransmissionLoop();
        outboxCv.notify_all();
        if(receiveThread.joinable()){
            udpSocket.closeSocket(); // Close the socket to unblock the receive call
            receiveThread.join();
        }
        if(retransmissionThread.joinable()){
            retransmissionThread.join();
        }
        if(senderThread.joinable()){
            senderThread.join();
        }
    }

private:
    static constexpr size_t ENTRY_SIZE = sizeof(unsigned long) + sizeof(int); // one [origSender, seq] entry
    static constexpr size_t PACKET_HEADER = 2 + sizeof(unsigned long); // [flag][count][senderId], data and ACK
    static constexpr size_t MAX_BATCH = 255; // entries per data packet (an ACK has as many)
    static constexpr size_t RECV_BUFFER_SIZE = 4096;
    static_assert(MAX_BATCH <= 255, "the entry count is sent in one byte");
    static_assert(PACKET_HEADER + MAX_BATCH*ENTRY_SIZE <= RECV_BUFFER_SIZE, "a full batch must fit the receive buffer");
    static constexpr uint32_t FIRST_RETRANSMIT_ROUNDS = 2;  // first resend after 200 ms without an ACK
    static constexpr uint32_t MAX_RETRANSMIT_ROUNDS = 8;    // backoff cap: at least one copy every 800 ms
    static constexpr uint32_t WHEEL_SLOTS = MAX_RETRANSMIT_ROUNDS + 1;

    UDPSocket& udpSocket;
    std::function<void(unsigned long senderId, unsigned long origSender, int seqNr)> deliverCallback;
    std::unordered_map<unsigned long, sockaddr_in> processIdToAddress;
    unsigned long processId;


    std::thread receiveThread;
    std::thread retransmissionThread;
    std::thread senderThread;

    // Delivered seqNrs per (senderId, origSender) stream, key packKey(senderId, origSender, 0). Grows with how far
    // out of order a stream arrives, not with the number of messages: a set of every delivered key would not.
    std::unordered_map<Utils::MsgKey, Utils::SeqTracker> delivered;
    std::unordered_map<Utils::MsgKey, uint32_t> pendingMessages;          // sent, not yet ACKed -> backoff interval (rounds)
    std::vector<std::vector<Utils::MsgKey>> wheel = std::vector<std::vector<Utils::MsgKey>>(WHEEL_SLOTS);
    uint32_t round = 0;                                                   // retransmission rounds so far (every 100 ms)
    std::unordered_map<unsigned long, std::vector<Utils::MsgKey>> outbox; // queued first transmissions, per destination

    std::mutex mtx; // guards delivered, pendingMessages, wheel, round, outbox
    std::condition_variable outboxCv;
    std::atomic<bool> stopRetransmission{false};


    // Encodes [flag][count][processId] followed by [origSender, seq] for keys[from, to).
    // Data packets use flag 0, ACKs flag 1: both share this layout.
    std::vector<uint8_t> encodePacket(uint8_t flag, const std::vector<Utils::MsgKey>& keys, size_t from, size_t to) const {
        std::vector<uint8_t> buffer(PACKET_HEADER + (to - from)*ENTRY_SIZE);
        buffer[0] = flag;
        buffer[1] = static_cast<uint8_t>(to - from);
        *reinterpret_cast<unsigned long*>(buffer.data() + 2) = processId;
        for(size_t i = from; i < to; i++){
            size_t off = PACKET_HEADER + (i - from)*ENTRY_SIZE;
            *reinterpret_cast<unsigned long*>(buffer.data() + off) = Utils::keyOrig(keys[i]);
            *reinterpret_cast<int*>(buffer.data() + off + sizeof(unsigned long)) = Utils::keySeq(keys[i]);
        }
        return buffer;
    }

    // Sends keys[from, to) to destId as one data packet. Called without holding mtx.
    void sendBatch(unsigned long destId, const std::vector<Utils::MsgKey>& keys, size_t from, size_t to){
        std::vector<uint8_t> buffer = encodePacket(0, keys, from, to);
        udpSocket.send(processIdToAddress.at(destId), buffer.data(), buffer.size());
    }


};