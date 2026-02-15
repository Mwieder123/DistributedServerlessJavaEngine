# Distributed Serverless Java Engine

## Overview

This project implements a distributed, fault-tolerant serverless
computing platform capable of compiling and executing Java programs
across a cluster of networked nodes.

The system demonstrates core distributed systems concepts including
leader election, master--worker coordination, failure detection, automatic
recovery, and multi-protocol communication.

This project showcases practical experience with distributed
architecture, concurrency, networking, and high-availability system
design.

------------------------------------------------------------------------

## System Architecture

The cluster consists of:

-   **Gateway Server (HTTP Layer)**\
    Public-facing endpoint that routes client requests and caches
    responses.

-   **Leader Node (Master)**\
    Distributes work to worker nodes using round-robin scheduling and
    aggregates results.

-   **Worker Nodes (Followers)**\
    Compile and execute submitted Java source code.

-   **Observer Node**\
    Tracks cluster state without participating in voting.

------------------------------------------------------------------------

## Key Features

-   Distributed leader election algorithm (UDP-based)
-   Master--worker architecture
-   Round-robin task scheduling
-   Asynchronous request handling
-   TCP-based intra-cluster communication
-   HTTP client-facing API
-   Gateway-level response caching
-   Gossip-style heartbeat failure detection
-   Automatic leader re-election and failover
-   Thread-safe concurrent data structures
-   Per-thread structured logging

------------------------------------------------------------------------

## Protocol Separation

The system uses three independent communication layers:

-   **HTTP** --- Client ↔ Gateway
-   **TCP** --- Gateway ↔ Leader ↔ Workers
-   **UDP** --- Cluster coordination and elections

This mirrors real-world cloud and distributed infrastructure design
patterns.

------------------------------------------------------------------------

## Technologies Used

-   Java 21
-   Multithreading & Concurrency Utilities
-   java.net (TCP/UDP Sockets)
-   jdk.httpserver
-   Concurrent Collections
-   Thread Pools
-   Maven
-   JUnit 5

------------------------------------------------------------------------

## What This Demonstrates

-   Distributed systems design and implementation
-   Consensus and coordination mechanisms
-   Fault tolerance and automatic recovery
-   Concurrency and thread lifecycle management
-   Network protocol design and separation of concerns
-   Production-style logging and observability

------------------------------------------------------------------------

## Why This Project Matters

This system simulates infrastructure patterns used in real-world
distributed systems and cloud platforms. It demonstrates the ability to
design and implement scalable, fault-tolerant backend systems from
scratch using core Java and networking primitives.
