#pragma once

#include <charconv>
#include <fstream>
#include <mutex>
#include <string>

// Appends log lines to a buffer and writes it to the output file whenever it passes WRITE_THRESHOLD,
// so memory stays bounded however many messages are logged. close() writes the rest.
class Logger {

public:
    Logger() = default;
    ~Logger() = default;

    // Opens (truncates) the output file. Lines logged before open() are kept and written later.
    void open(const std::string& output_path){
        std::lock_guard<std::mutex> lock(mtx);
        file.open(output_path, std::ios::out | std::ios::trunc);
        buffer.reserve(WRITE_THRESHOLD + 64);
    }

    void logBroadcast(int seqNr){
        std::lock_guard<std::mutex> lock(mtx);
        if(closed) return;
        buffer += "b ";
        appendNumber(seqNr);
        buffer += '\n';
        writeIfFull();
    }

    void logDeliver(unsigned long senderId, int seqNr){
        std::lock_guard<std::mutex> lock(mtx);
        if(closed) return;
        buffer += "d ";
        appendNumber(senderId);
        buffer += ' ';
        appendNumber(seqNr);
        buffer += '\n';
        writeIfFull();
    }

    // Milestone 3: one decision per line, values separated by single spaces.
    template <typename Values>
    void logDecision(const Values& values){
        std::lock_guard<std::mutex> lock(mtx);
        if(closed) return;
        bool first = true;
        for(const auto v : values){
            if(!first) buffer += ' ';
            first = false;
            appendNumber(v);
        }
        buffer += '\n';
        writeIfFull();
    }

    // Writes everything logged so far and closes the file. Lines logged afterwards are dropped: once the
    // process has been told to stop, the output must describe what happened before that.
    void close(){
        std::lock_guard<std::mutex> lock(mtx);
        if(closed) return;
        closed = true;
        writeBuffer();
        if(file.is_open()){
            file.close(); // flushes the stream: the caller may _exit right after
        }
    }

private:
    static constexpr size_t WRITE_THRESHOLD = 1 << 20; // 1 MiB of text per write

    std::ofstream file;
    std::string buffer;
    bool closed = false;
    std::mutex mtx; // guards file, buffer, closed

    template <typename T>
    void appendNumber(T value){
        char digits[24];
        auto result = std::to_chars(digits, digits + sizeof(digits), value);
        buffer.append(digits, result.ptr);
    }

    void writeIfFull(){
        if(buffer.size() >= WRITE_THRESHOLD && file.is_open()){
            writeBuffer();
        }
    }

    void writeBuffer(){
        if(file.is_open()){
            file.write(buffer.data(), static_cast<std::streamsize>(buffer.size()));
        }
        buffer.clear();
    }
};
