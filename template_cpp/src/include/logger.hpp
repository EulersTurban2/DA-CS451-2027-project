#pragma once

#include <mutex>
#include <string>
#include <vector>
#include <fstream>

class Logger {

public:
    Logger() = default;
    ~Logger() = default;

    void logBroadcast(int seqNr){
        std::lock_guard<std::mutex> lock(mtx);
        std::string msg = "b " + std::to_string(seqNr)+"\n";
        msgs.push_back(msg);
    }
    void logDeliver(unsigned long senderId, int seqNr){
        std::lock_guard<std::mutex> lock(mtx);
        std::string msg = "d " + std::to_string(senderId) + " " + std::to_string(seqNr) + "\n";
        msgs.push_back(msg);
    }

    void flush(const std::string& output_path){
        std::lock_guard<std::mutex> lock(mtx);
        std::ofstream of(output_path);
        for(const std::string& msg : msgs){
            of << msg;
        }
        msgs.clear();
    }

private:
    std::vector<std::string> msgs;
    std::mutex mtx;

};