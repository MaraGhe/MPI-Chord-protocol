# CHORD Protocol Implementation with MPI

Author: Gheorghe Mara, Politehnica University of Bucharest

This project implements a simplified version of the CHORD protocol using MPI processes. Each process represents a node in a distributed ring. The primary goal is to demonstrate a decentralized search mechanism built around the Finger Table, a logarithmic routing structure.

While this implementation focuses on a static scenario with a set node structure, it incorporates the CHORD essentials: ring-based identifiers, successor/predecessor relationships, logarithmic routing ($O(\log N)$), and distributed termination.

---

## 1. Defining and Transmitting MPI Structures
To facilitate the transmission of `LookupMsg` structures between processes via `MPI_Send`, a derived MPI data type named `MPI_LOOKUP_MSG` is defined. This custom type is created using `MPI_Type_create_struct`, allowing for efficient serialization and transmission of lookup messages across the distributed system.

## 2. Finger Table and Logarithmic Routing
The algorithm constructs the Finger Table by mapping specific start positions to the corresponding nodes within the network ring. During the routing process, the current node inspects this table to find the farthest known node that is strictly preceding the searched key. This strategy ensures "large jumps" across the ring, significantly reducing the number of hops required to reach the destination.

## 3. Distributed Lookup Logic
The `handle_lookup_request` function manages the message flow. Each node waits to receive messages until all nodes have completed their searches. When it receives a `LookupMsg`, it adds its own ID to the path and checks if the key belongs to either itself or its successor, in which case the search is considered finished and the initiator node receives a message of type `TAG_LOOKUP_REP` (if it is not the very node that finished the search). The initiator node displays the search result. If the search has not finished, the request is propagated with `TAG_LOOKUP_REQ` to the nearest finger.

## 4. Service Loop and Controlled Termination
The main loop in `main` processes any message received through `MPI_Recv`. When a node finishes its lookup operations, it sends a message with `TAG_DONE` to all other nodes in the system. The process stops only when it has received the completion confirmation from all other participants. For a consistent output, the display is made by building a string with all the nodes in the path and using a single `printf` call.