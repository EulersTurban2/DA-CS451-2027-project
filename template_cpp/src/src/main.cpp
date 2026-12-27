#include <atomic>
#include <chrono>
#include <exception>
#include <iostream>
#include <thread>
#include <vector>

#include "hello.h"
#include "la_config.hpp"
#include "lattice.hpp"
#include "logger.hpp"
#include "parser.hpp"
#include <pthread.h>
#include <signal.h>
#include <unistd.h>

/** GLOBALS */

static Logger logger;
static std::atomic<bool> stopping{false};

// Runs on the dedicated signal thread (see main), as ordinary code rather than inside a signal handler,
// so it may take locks such as the logger's.
static void stop(int) {
  // immediately stop network packet processing
  std::cout << "Immediately stopping network packet processing.\n";
  stopping.store(true);
  // write/flush output file if necessary
  std::cout << "Writing output.\n" << std::flush;
  logger.close(); // writes what is still buffered; decisions logged after this are dropped
  // _exit, not exit: exit() would run destructors while the engine thread may still use the objects.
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
  logger.open(parser.outputPath()); // the logger writes as it goes, so it needs the file before anything is logged

  std::cout << "Path to config:\n";
  std::cout << "===============\n";
  std::cout << parser.configPath() << "\n\n";

  std::cout << "Doing some initialization...\n\n";

  try {
    // Reads the proposals one line at a time as slots start: p may be far too large to hold them all.
    la::ConfigReader config(parser.configPath());
    la::Engine engine(hosts, parser.id(), config, logger, stopping);

    std::cout << "Proposing and deciding...\n\n" << std::flush;
    engine.run(); // returns only once stopping is set; stop() then exits the process
  } catch (const std::exception& e) {
    std::cerr << "Error: " << e.what() << std::endl;
    return 1;
  }

  // stop() is on its way to _exit: wait for it instead of returning, which would destroy the logger under it.
  while (true) {
    std::this_thread::sleep_for(std::chrono::hours(1));
  }

  return 0;
}
