#pragma once

#include <arpa/inet.h>
#include <atomic>
#include <chrono>
#include <cstring>
#include <netinet/in.h>
#include <string>
#include <mutex>
#include <functional>
#include <thread>
#include <unordered_map>
#include <unordered_set>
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

    void send(unsigned long receiverId, unsigned long origSender, int seqNr, const std::string& message){
        std::vector<uint8_t> buffer;
        buffer.resize(HEADER_SIZE + message.size());
        buffer[0] = 0; // ACK flag
        buffer[1] = 1; // Count
        *reinterpret_cast<unsigned long*>(buffer.data() + 2) = processId;
        *reinterpret_cast<unsigned long*>(buffer.data() + 2 + sizeof(unsigned long)) = origSender;
        *reinterpret_cast<int*>(buffer.data() + 2 + 2*sizeof(unsigned long)) = seqNr;
        memcpy(buffer.data() + HEADER_SIZE, message.data(), message.size());
        struct sockaddr_in receiver = processIdToAddress.at(receiverId);
        udpSocket.send(receiver, buffer.data(), buffer.size());
        std::lock_guard<std::mutex> lock(mtx);
        pendingMessages.insert(Utils::packKey(receiverId, origSender, seqNr));
        #if DEBUG
        std::cout << "Sent message to receiver ID: " << receiverId << ", with original sender: " << origSender << ", sequence number: " << seqNr << ", message: " << message << "\n";
        #endif 
    }


    void retransmissionLoop(){
        while(!stopRetransmission.load()){
            {
                std::lock_guard<std::mutex> lock(mtx);
                std::unordered_map<unsigned long, std::vector<Utils::MsgKey>> groups;
                for(auto& entry: pendingMessages){
                    unsigned long receiver = Utils::keyId(entry);
                    groups[receiver].push_back(entry);
                    if(groups[receiver].size() == 8){
                        sendBatch(receiver, groups[receiver]);
                        groups[receiver].clear();
                    }
                }
                for(auto& [rec, vecId] : groups){
                    sendBatch(rec, vecId);
                    vecId.clear();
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
        uint8_t buffer[2048]{};
        size_t bufferSize = sizeof(buffer);
        while(!stopRetransmission.load()){
            ssize_t receivedBytes = udpSocket.receive(sender, buffer, bufferSize);
            #if DEBUG 
            std::cout << "Received " << receivedBytes << " bytes from " << inet_ntoa(sender.sin_addr) << ":" << ntohs(sender.sin_port) << "\n";
            #endif
            if(receivedBytes > 0){
                if(buffer[0] == 1){
                    //ACK
                    unsigned long senderId = *reinterpret_cast<unsigned long*>(buffer + 1);
                    unsigned long origSender = *reinterpret_cast<unsigned long*>(buffer + 1 + sizeof(unsigned long));
                    int seqNr = *reinterpret_cast<int*>(buffer + 1 + 2*sizeof(unsigned long));
                    std::lock_guard<std::mutex> lock(mtx);
                    Utils::MsgKey key = Utils::packKey(senderId, origSender, seqNr);
                    pendingMessages.erase(key);
                    #if DEBUG
                    std::cout << "Received ACK for message from sender ID: " << senderId << ", sequence number: " << seqNr << "\n";
                    #endif
                }
                else{
                    //Message
                    uint8_t count = buffer[1];
                    unsigned long senderId = *reinterpret_cast<unsigned long*>(buffer + 2);
                    std::vector<Utils::MsgKey> toAck;
                    std::vector<Utils::MsgKey> toDeliver;
                    {
                        std::lock_guard<std::mutex> lock(mtx);
                    
                        for(int i = 0; i < count;i++){
                            unsigned long off = i*ENTRY_SIZE ;
                            unsigned long origSender = *reinterpret_cast<unsigned long*>(buffer + 2 + sizeof(unsigned long) + off);
                            int seqNr = *reinterpret_cast<int*>(buffer + 2 + sizeof(unsigned long) + off + sizeof(unsigned long));
                            auto deliveredKey = Utils::packKey(senderId, origSender, seqNr);
                            if(deliveredMessages.find(deliveredKey) == deliveredMessages.end()){
                                // Deliver the message
                                toDeliver.push_back(deliveredKey);
                                deliveredMessages.insert(deliveredKey);
                            }
                            
                            toAck.push_back(deliveredKey);
                        }
                    }
                    for(auto& delivery: toDeliver){
                        auto _senderId = Utils::keyId(delivery);
                        auto origId = Utils::keyOrig(delivery);
                        auto seqNr = Utils::keySeq(delivery);
                        deliverCallback(_senderId,origId,seqNr);
                    }

                    for(Utils::MsgKey key: toAck){
                        uint8_t ackBuffer[ACK_SIZE];
                        ackBuffer[0] = 1; // ACK flag
                        *reinterpret_cast<unsigned long*>(ackBuffer + 1) = processId;
                        *reinterpret_cast<unsigned long*>(ackBuffer + 1 + sizeof(unsigned long)) = Utils::keyOrig(key);
                        *reinterpret_cast<int*>(ackBuffer + 1 + 2*sizeof(unsigned long)) = Utils::keySeq(key);
                        udpSocket.send(sender, ackBuffer, sizeof(ackBuffer));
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
    }

    void stop(){
        stopRetransmissionLoop();
        if(receiveThread.joinable()){
            udpSocket.closeSocket(); // Close the socket to unblock the receive call
            receiveThread.join();
        }
        if(retransmissionThread.joinable()){
            retransmissionThread.join();
        }
    }

private:
    static constexpr size_t HEADER_SIZE = 2 + 2*sizeof(unsigned long) + sizeof(int);
    static constexpr size_t ENTRY_SIZE = sizeof(unsigned long) + sizeof(int); // one [origSender, seq] entry
    static constexpr size_t ACK_SIZE = 1 + 2*sizeof(unsigned long) + sizeof(int); // [1][ackSender][origSender][seq]

    UDPSocket& udpSocket;
    std::function<void(unsigned long senderId, unsigned long origSender, int seqNr)> deliverCallback;
    std::unordered_map<unsigned long, sockaddr_in> processIdToAddress;
    unsigned long processId;


    std::thread receiveThread;
    std::thread retransmissionThread;

    std::unordered_set<Utils::MsgKey> deliveredMessages;
    std::unordered_set<Utils::MsgKey> pendingMessages;

    std::mutex mtx;
    std::atomic<bool> stopRetransmission{false};


    void sendBatch(unsigned long destId, const std::vector<Utils::MsgKey>& keys){
        std::vector<uint8_t> buffer;
        buffer.resize(2 + sizeof(unsigned long) + keys.size()*ENTRY_SIZE);
        buffer[0] = 0;
        buffer[1] = static_cast<uint8_t>(keys.size());
        *reinterpret_cast<unsigned long*>(buffer.data()+2) = processId;
        for(size_t i = 0; i < keys.size(); i++){
            size_t off = 2 + sizeof(unsigned long) + i*ENTRY_SIZE;
            *reinterpret_cast<unsigned long*>(buffer.data() + off) = Utils::keyOrig(keys[i]);
            *reinterpret_cast<int*>(buffer.data() + off + sizeof(unsigned long)) = Utils::keySeq(keys[i]);
        }
        struct sockaddr_in receiver = processIdToAddress.at(destId);
        udpSocket.send(receiver, buffer.data(), buffer.size());
    }


};