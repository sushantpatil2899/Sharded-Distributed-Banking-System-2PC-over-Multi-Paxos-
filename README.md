# PBFT Implementation (CSE535 Project 3)

This is an implementation of the Sharded Distributed Banking System (2PC over Multi Paxos) for CSE535.

## Implementation Details

### Bonus Features Implemented

1. **Reconfiguration**


## Project Structure

- `client.cpp`: Client implementation
- `node.cpp`: Replica node implementation
- `orchestrator.cpp`: System orchestrator
- `messages.proto`: Protocol buffer message definitions
- `logger.h`: Logging functionality
- `threadpool.h`: Thread pool implementation
- `resettable_timer.h`: Timer implementation
- `ballot.h`: Ballot handler
- `resharder.h`: Resharding Utility
- `db_setup_helper.h`: To setup SQLite after every run
- `db_access_helper.h`: To access DB tables

## Build Instructions

```bash
mkdir build
cd build
cmake ..
```

## Running Instructions

```bash
cmake --build . --target run_orchestrator # inside build directory
```

## Dependencies
- CMake (>= 3.10)
- gRPC/Protocol Buffers
- C++17 compiler

## References
- ChatGPT : Used chatGPT to discuss design scenarios, optimise data structure usage, discussion on resharding strategy, usage of gRPC streamers.
