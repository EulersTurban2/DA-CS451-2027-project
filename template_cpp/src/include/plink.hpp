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
    PerfectLink(UDPSocket& socket, std::function<void(unsigned long senderId, int seqNr)> callback, 
    const std::unordered_map<unsigned long, sockaddr_in>& processIdToAddress, unsigned long processId) : 
            udpSocket(socket), deliverCallback(callback), processIdToAddress(processIdToAddress), processId(processId) {}
    ~PerfectLink() {
        stop();
    }

    void send(unsigned long receiverId, int seqNr, const std::string& message){
        // First part we create the message buffer with the format: [ACK flag(1 byte)][senderId(8 bytes)][seqNr(4 bytes)][message]
        std::vector<uint8_t> buffer;
        buffer.resize(HEADER_SIZE + message.size());
        buffer[0] = 0; // ACK flag
        buffer[1] = 1; // Count
        *reinterpret_cast<unsigned long*>(buffer.data() + 2) = processId;
        *reinterpret_cast<int*>(buffer.data() + 2 + sizeof(unsigned long)) = seqNr;
        memcpy(buffer.data() + HEADER_SIZE, message.data(), message.size());
        struct sockaddr_in receiver = processIdToAddress.at(receiverId);
        udpSocket.send(receiver, buffer.data(), buffer.size());
        std::lock_guard<std::mutex> lock(mtx);
        pendingMessages.emplace(receiverId, seqNr);
        #if DEBUG
        std::cout << "Sent message to receiver ID: " << receiverId << ", sequence number: " << seqNr << ", message: " << message << "\n";
        #endif 
    }


    void retransmissionLoop(){
        while(!stopRetransmission.load()){
            {
                std::lock_guard<std::mutex> lock(mtx);
                std::unordered_map<unsigned long, std::vector<int>> groups;
                for(auto& entry: pendingMessages){
                    const auto& receiver = entry.first;
                    const auto& seqNr = entry.second;
                    groups[receiver].push_back(seqNr);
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
                    int seqNr = *reinterpret_cast<int*>(buffer + 1 + sizeof(unsigned long));
                    std::lock_guard<std::mutex> lock(mtx);
                    pendingMessages.erase(std::make_pair(senderId, seqNr));
                    #if DEBUG
                    std::cout << "Received ACK for message from sender ID: " << senderId << ", sequence number: " << seqNr << "\n";
                    #endif
                }
                else{
                    //Message
                    uint8_t count = buffer[1];
                    unsigned long senderId = *reinterpret_cast<unsigned long*>(buffer + 2);
                    std::vector<int> toAck;

                    {
                        std::lock_guard<std::mutex> lock(mtx);
                    
                        for(int i = 0; i < count;i++){
                            int seqNr = *reinterpret_cast<int*>(buffer + 2 + sizeof(unsigned long) + i * sizeof(int));
                            auto deliveredKey = std::make_pair(senderId, seqNr);
                            if(deliveredMessages.find(deliveredKey) == deliveredMessages.end()){
                                // Deliver the message
                                deliverCallback(senderId, seqNr);
                                deliveredMessages.insert(deliveredKey);
                            }
                            
                            toAck.push_back(seqNr);
                        }
                    }


                    for(int seqNr: toAck){
                        uint8_t ackBuffer[HEADER_SIZE];
                        ackBuffer[0] = 1; // ACK flag
                        *reinterpret_cast<unsigned long*>(ackBuffer + 1) = processId;
                        *reinterpret_cast<int*>(ackBuffer + 1 + sizeof(unsigned long)) = seqNr;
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
    static constexpr size_t HEADER_SIZE = 2 + sizeof(unsigned long) + sizeof(int);

    UDPSocket& udpSocket;
    std::function<void(unsigned long senderId, int seqNr)> deliverCallback;
    std::unordered_map<unsigned long, sockaddr_in> processIdToAddress;
    unsigned long processId;


    std::thread receiveThread;
    std::thread retransmissionThread;

    std::unordered_set<std::pair<unsigned long, int>, Utils::hashPair> deliveredMessages;
    std::unordered_set<std::pair<unsigned long, int>, Utils::hashPair> pendingMessages;

    std::mutex mtx;
    std::atomic<bool> stopRetransmission{false};


    void sendBatch(unsigned long destId, const std::vector<int>& seqNr){
        std::vector<uint8_t> buffer;
        buffer.resize(2 + sizeof(unsigned long) + seqNr.size()*sizeof(int));
        buffer[0] = 0;
        buffer[1] = static_cast<uint8_t>(seqNr.size());
        *reinterpret_cast<unsigned long*>(buffer.data()+2) = processId;
        for(int i = 0; i < static_cast<int>(seqNr.size());i++){
            *reinterpret_cast<int*>(buffer.data()+2+sizeof(unsigned long) + i*sizeof(int)) = seqNr[i];
        }
        struct sockaddr_in receiver = processIdToAddress.at(destId);
        udpSocket.send(receiver, buffer.data(), buffer.size());
    }


};