#pragma once

#include <algorithm>
#include <cstdint>
#include <cstdlib>
#include <fstream>
#include <stdexcept>
#include <string>
#include <vector>

namespace la {

// A set of values: sorted ascending, no duplicates. Every set in the protocol is kept in this form,
// so subset, union and difference are linear merges.
using Set = std::vector<uint32_t>;

// Reads a lattice agreement config file: a first line "p vs ds", then one proposal per line.
// Proposals are read one at a time, when a slot starts: p can be as large as 2^32, so the file is never
// loaded whole.
class ConfigReader {
public:
    explicit ConfigReader(const std::string& path) : in(path) {
        if (!in.is_open()) {
            throw std::runtime_error("cannot open config file " + path);
        }
        std::string first;
        std::getline(in, first);
        std::vector<uint64_t> header;
        parseNumbers(first, header);
        if (header.size() < 3) {
            throw std::runtime_error("config file: the first line must be \"p vs ds\"");
        }
        p = header[0];
        vs = header[1];
        ds = header[2];
    }

    uint64_t proposals() const { return p; }       // p: proposals per process (one per slot)
    uint64_t maxProposalSize() const { return vs; } // vs: at most this many values per proposal
    uint64_t maxDistinct() const { return ds; }     // ds: at most this many distinct values in all proposals

    // Reads the next proposal into `out` (sorted, no duplicates). Returns false at the end of the file.
    bool next(Set& out) {
        if (!std::getline(in, line)) {
            return false;
        }
        numbers.clear();
        parseNumbers(line, numbers);
        out.clear();
        out.reserve(numbers.size());
        for (uint64_t v : numbers) {
            out.push_back(static_cast<uint32_t>(v));
        }
        std::sort(out.begin(), out.end());
        out.erase(std::unique(out.begin(), out.end()), out.end());
        return true;
    }

private:
    std::ifstream in;
    uint64_t p = 0, vs = 0, ds = 0;
    std::string line;
    std::vector<uint64_t> numbers;

    // Appends every unsigned integer in `text` to `out`; anything else (spaces, '\r') separates them.
    static void parseNumbers(const std::string& text, std::vector<uint64_t>& out) {
        const char* s = text.c_str();
        while (*s != '\0') {
            if (*s < '0' || *s > '9') {
                ++s;
                continue;
            }
            char* end = nullptr;
            out.push_back(std::strtoull(s, &end, 10));
            s = end;
        }
    }
};

} // namespace la
