#include <algorithm>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <fstream>
#include <iostream>
#include <mutex>
#include <netinet/in.h>
#include <vector>
#include <unordered_map>
#include <thread>

#include "parser.hpp"
#include "logger.hpp"
#include "udpsocket.hpp"
#include "plink.hpp"
#include "beb.hpp"
#include "urb.hpp"
#include "fifo.hpp"
#include "hello.h"
#include <pthread.h>
#include <signal.h>
#include <unistd.h>

/**GLOBALS */

static Logger logger;
static std::atomic<PerfectLink*> pLinkPointer{nullptr}; // read by the signal thread
static std::atomic<bool> stopBroadcasting{false};

// Flow control: at most broadcastWindow of our own messages are broadcast but not yet FIFO-delivered by us.
// A process holds about window * n * n unacknowledged PerfectLink entries (n senders, each with up to `window`
// undelivered broadcasts, each relayed to n processes), so the window shrinks with n to keep that near WINDOW_BUDGET.
static constexpr int WINDOW_BUDGET = 100000;
static constexpr int MAX_BROADCAST_WINDOW = 5000;  // small n keep the window they always had
static int broadcastWindow = MAX_BROADCAST_WINDOW; // set once in main, before the broadcast loop reads it
static std::mutex windowMtx;
static std::condition_variable windowCv;
static int ownDelivered = 0; // highest own seqNr we have FIFO-delivered (FIFO delivers ours in order)


/** STATIC METHODS */

static void buildMapFromIdToAddress(const std::vector<Parser::Host>& hosts, std::unordered_map<unsigned long, sockaddr_in>& processIdToAddress) {
    for (const auto& host : hosts) {
        sockaddr_in address;
        address.sin_family = AF_INET;
        address.sin_addr.s_addr = host.ip;
        address.sin_port = host.port;
        processIdToAddress[host.id] = address;
    }
}

// Milestone 2 config: a single integer m, the number of messages each process broadcasts.
static void parseConfigFile(const std::string& configPath, int& noMsg){
  std::ifstream configFile(configPath);
  if (!configFile.is_open()) {
    std::cerr << "Error opening config file: " << configPath << std::endl;
    exit(EXIT_FAILURE);
  }
  configFile >> noMsg;
  configFile.close();
}

// Output limit: each output file may hold at most 64 MiB. We log one "b k" line per own broadcast and at most one
// "d s k" line per (sender s, k), and every process broadcasts 1..noMsg, so the largest possible file is known up front.
static constexpr long long MAX_OUTPUT_BYTES = 64LL * 1024 * 1024;

static long long numDigits(unsigned long long x) {
  long long d = 1;
  for (; x >= 10; x /= 10) {
    ++d;
  }
  return d;
}

// Total number of decimal digits in 1, 2, ..., c.
static long long digitsUpTo(long long c) {
  long long total = 0;
  for (long long lo = 1, d = 1; lo <= c; lo *= 10, ++d) {
    total += (std::min(c, lo * 10 - 1) - lo + 1) * d;
  }
  return total;
}

// Largest possible output if every process broadcasts c messages: c "b k" lines, and c "d s k" lines per sender s.
static long long worstCaseOutputBytes(long long c, const std::vector<unsigned long>& ids) {
  long long bytes = 3 * c + digitsUpTo(c);             // "b " k "\n"
  for (unsigned long s : ids) {
    bytes += (4 + numDigits(s)) * c + digitsUpTo(c);   // "d " s " " k "\n"
  }
  return bytes;
}

// The largest c <= m whose worst-case output fits in MAX_OUTPUT_BYTES: m itself whenever all m messages fit.
static int capToOutputLimit(int m, const std::vector<unsigned long>& ids) {
  long long lo = 0, hi = m; // worstCaseOutputBytes grows with c: binary search for the last c that fits
  while (lo < hi) {
    const long long mid = lo + (hi - lo + 1) / 2;
    if (worstCaseOutputBytes(mid, ids) <= MAX_OUTPUT_BYTES) {
      lo = mid;
    } else {
      hi = mid - 1;
    }
  }
  return static_cast<int>(lo);
}

// Runs on the dedicated signal thread (see main), as ordinary code rather than inside a signal handler,
// so it may take locks such as the logger's.
static void stop(int) {
  // immediately stop network packet processing
  std::cout << "Immediately stopping network packet processing.\n";
  stopBroadcasting.store(true);
  PerfectLink* pl = pLinkPointer.load();
  if (pl != nullptr) {
    pl->stopRetransmissionLoop();
  }
  // write/flush output file if necessary
  std::cout << "Writing output.\n" << std::flush;
  logger.close(); // writes what is still buffered; anything logged after this is dropped
  // _exit, not exit: exit() runs static destructors (the window's condition variable, the logger) while
  // other threads still use them; destroying a condition variable that a thread waits on hangs forever.
  _exit(0);
}

int main(int argc, char **argv) {
  
  // Block SIGTERM/SIGINT and receive them on one dedicated thread with sigwait, so stop() runs as
  // ordinary code instead of interrupting a thread that may be holding a lock stop() needs.
  sigset_t stopSignals;
  sigemptyset(&stopSignals);
  sigaddset(&stopSignals, SIGTERM);
  sigaddset(&stopSignals, SIGINT);
  pthread_sigmask(SIG_BLOCK, &stopSignals, nullptr);
  std::thread([stopSignals]() {
    int sig = 0;
    sigwait(&stopSignals, &sig);
    stop(sig);
  }).detach();
  
  // `true` means that a config file is required.
  // Call with `false` if no config file is necessary.
  bool requireConfig = true;

  Parser parser(argc, argv);
  parser.parse();

  hello();
  std::cout << std::endl;

  std::cout << "My PID: " << getpid() << "\n";
  std::cout << "From a new terminal type `kill -SIGINT " << getpid() << "` or `kill -SIGTERM "
            << getpid() << "` to stop processing packets\n\n";

  std::cout << "My ID: " << parser.id() << "\n\n";

  std::cout << "List of resolved hosts is:\n";
  std::cout << "==========================\n";
  auto hosts = parser.hosts();
  for (auto &host : hosts) {
    std::cout << host.id << "\n";
    std::cout << "Human-readable IP: " << host.ipReadable() << "\n";
    std::cout << "Machine-readable IP: " << host.ip << "\n";
    std::cout << "Human-readbale Port: " << host.portReadable() << "\n";
    std::cout << "Machine-readbale Port: " << host.port << "\n";
    std::cout << "\n";
  }
  std::cout << "\n";

  std::cout << "Path to output:\n";
  std::cout << "===============\n";
  std::cout << parser.outputPath() << "\n\n";
  logger.open(parser.outputPath()); // the logger writes as it goes, so it needs the file before any thread logs

  std::cout << "Path to config:\n";
  std::cout << "===============\n";
  std::cout << parser.configPath() << "\n\n";
  
  int noMsg = 0;
  parseConfigFile(parser.configPath(), noMsg);

  std::cout << "Doing some initialization...\n\n";

  UDPSocket udpSocket;
  udpSocket.setReceiveBufferSize(4 * 1024 * 1024);

  std::unordered_map<unsigned long, sockaddr_in> processIdToAddress;
  buildMapFromIdToAddress(hosts, processIdToAddress);

  const unsigned long selfId = parser.id();
  udpSocket.bind(processIdToAddress.at(selfId));

  std::vector<unsigned long> processIds;
  for (const auto& host : hosts) {
    processIds.push_back(host.id);
  }
  const int n = static_cast<int>(processIds.size()); // the parser guarantees n >= 2
  broadcastWindow = std::clamp(WINDOW_BUDGET / (n * n), 1, MAX_BROADCAST_WINDOW);
  const int configuredMsg = noMsg;
  noMsg = capToOutputLimit(noMsg, processIds); // same result on every process: same m, same hosts
  if (noMsg < configuredMsg) {
    std::cout << "Broadcasting " << noMsg << " of the " << configuredMsg
              << " configured messages: all of them could make the output exceed 64 MiB.\n\n";
  }

  // Build the stack bottom-up. Each layer registers itself as the delivery callback of the layer below.
  PerfectLink perfectLink(udpSocket, nullptr, processIdToAddress, selfId);
  pLinkPointer = &perfectLink;
  
  BestEffortBroadcast beb(perfectLink, processIds, selfId);
  UniformReliableBroadcast urb(beb, processIds.size(), selfId);
  FifoBroadcast fifo(urb);
  fifo.setDeliverCallback([selfId](unsigned long origSender, int seqNr) {
    logger.logDeliver(origSender, seqNr);
    if (origSender == selfId) {
      // Runs under FIFO's lock: only leaf work here (record progress, wake the broadcasting thread),
      // never a call back into the broadcast stack.
      {
        std::lock_guard<std::mutex> lock(windowMtx);
        ownDelivered = seqNr;
      }
      windowCv.notify_one();
    }
  });
  perfectLink.start();

  

  std::cout << "Broadcasting and delivering messages...\n\n";

  for (int i = 1; i <= noMsg && !stopBroadcasting.load(); ++i) {
    {
      std::unique_lock<std::mutex> lock(windowMtx);
      windowCv.wait(lock, [i] { return i - ownDelivered <= broadcastWindow; });
    }
    logger.logBroadcast(i);
    fifo.broadcast(i);
  }

  while (true) {
    std::this_thread::sleep_for(std::chrono::hours(1));
  }

  return 0;
}
