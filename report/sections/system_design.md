# System design: synchronous baseline

## Goal and boundary

The baseline models a finite set of application requests moving from a traffic source, through a socket-like communication stage, to one FIFO application server and back as acknowledgments. It is a discrete-event model implemented with the supplied `Simulation`, `BkSysLogicalProcess`, `Event`, and sequential dispatcher APIs. It does not open real network sockets and makes no claims about TCP latency.

## Entities and event flow

Three logical processes represent the source (LP 1), socket (LP 2), and application server (LP 3). The source assigns stable IDs of the form `<run_id>-000001` and schedules `REQUEST` arrivals. The socket counts receipt and schedules `DELIVER` to the application after `network_delay`. The application serializes work in FIFO order, schedules `PROCESS_COMPLETE` after `processing_delay`, then sends `ACK` back to the socket after `network_delay`. The run ends at `end_time`, or at a derived horizon long enough for the configured finite workload to complete.

## Inputs, outputs, and assumptions

Inputs are `num_requests`, `arrival_interval`, `processing_delay`, `network_delay`, `end_time`, `run_id`, `seed`, and `bucket_width`. `seed` is reserved for interface compatibility; this deterministic baseline does not sample randomness. Results keep simulated time, modeled request latency, measured wall time, and measured process CPU time in separate fields. Request counters and event traces are returned for reconciliation. Queue capacity is unlimited, service is one-at-a-time, arrivals are deterministic, and a request beyond the selected simulation horizon is incomplete rather than silently counted as acknowledged.

The asynchronous scenario must use the same request IDs, event names, input semantics, service capacity, delays, and stopping rule. Confirm that contract with Dev 2 and Dev 3 before treating cross-mode comparison as accepted.
