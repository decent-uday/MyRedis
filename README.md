# org.udaykiran.myredis.MyRedis

A Redis-compatible in-memory key-value server implemented from scratch in Java.

## Goals

- Implement a TCP server
- Implement RESP2
- Implement an extensible command engine
- Support in-memory key-value storage
- Support key expiration
- Support concurrent clients
- Implement persistence
- Implement cache eviction
- Add benchmarks and observability

## Non-goals

This project is not intended to be a production replacement for Redis.

The purpose is to understand how an in-memory database,
network protocol, and concurrent server work internally.