---
layout: page
title: Use-cases
description: Practical system patterns for embedded messaging, local IPC, event-driven services, simulation, agent systems and AMQP interoperability.
eyebrow: APPLICATION PATTERNS / 01
permalink: /use-cases/
---

<div class="usecases-intro">
  <p class="usecases-thesis">Messaging is not synonymous with operating a broker.</p>
  <p>Hyrx gives an application a native messaging substrate it can embed, then lets the deployment cross process and network boundaries when those boundaries become useful. HyrxMQ supplies the separately operated AMQP 0-9-1 broker when interoperability and independent service operation are required.</p>
  <div class="usecases-tags"><span>EMBEDDED FIRST</span><span>BOUNDARY AWARE</span><span>PROTOCOL INDEPENDENT</span><span>EXPLICIT DELIVERY</span></div>
</div>

## Start with the system you are building

The useful question is not simply “does this application need a message broker?” It is: **which components need to communicate, what must be isolated, and what delivery behaviour must survive failure?**

Hyrx supports a progression of deployment boundaries. Begin with the least expensive boundary that satisfies the system's requirements; introduce process separation, transport, protocol and operational infrastructure deliberately.

<figure class="usecase-figure usecase-figure-wide">
  <img src="{{ '/assets/images/use-case-deployment.svg' | relative_url }}" alt="Deployment continuum from embedded Hyrx Core to local IPC, networked services and HyrxMQ using AMQP 0-9-1.">
  <figcaption><span>FIG. 01</span> Deployment boundaries are deliberate architectural choices, not mandatory stages.</figcaption>
</figure>

## 1. Embedded application architecture

<div class="usecase-pattern-meta" aria-label="Pattern characteristics">
  <div class="usecase-pattern-meta-item"><span>DEPLOYMENT</span><strong>Same process</strong></div>
  <div class="usecase-pattern-meta-item"><span>BEST STARTING POINT</span><strong>Hyrx Core</strong></div>
</div>

An application often contains components that should be independently understandable without needing independent operating-system processes. A user interface, domain service, scheduler, persistence adapter and background worker can communicate through explicit messages while remaining within one application runtime.

Hyrx Core provides the messaging mechanism: message identity and metadata, logical endpoints, routing, queues, consumer delivery, acknowledgement and resource limits. It does not impose the application's domain model or dictate how components are internally structured.

<div class="usecase-flow" role="img" aria-label="Application components publish to Hyrx Core, which routes messages to bounded queues and dispatches them to consumers.">
  <div class="usecase-components"><span>COMMAND HANDLER</span><span>DOMAIN SERVICE</span><span>SCHEDULER</span><span>ADAPTERS</span></div>
  <div class="usecase-flow-arrow">↓ publish / route</div>
  <div class="usecase-core"><b>HYRX CORE</b><small>Exchange · bindings · queues · delivery state</small></div>
  <div class="usecase-flow-arrow">↓ enqueue / dispatch</div>
  <div class="usecase-components usecase-consumers"><span>WORKER A</span><span>WORKER B</span><span>EVENT HANDLER</span></div>
</div>

**Useful when**
- Internal components need explicit contracts without a broker daemon.
- Work should be decoupled from the component that initiates it.
- A modular monolith needs a path to later process separation.
- An application needs local event distribution or worker queues.

**Design considerations**
- Keep message schemas and domain ownership in the application.
- Use bounded queues and define what happens when admission fails.
- Decide which handlers acknowledge only after their work has reached the required completion point.
- Treat in-process messaging as a concurrency and lifecycle design, not as a magical guarantee of parallel execution.

The embedded path avoids serialisation, socket calls and a separate broker hop. It does not automatically make handlers concurrent, durable or fault-isolated. A process crash remains a process-wide failure domain unless the application adds a separate persistence or recovery mechanism.

## 2. Worker pools and background processing

<div class="usecase-pattern-meta" aria-label="Pattern characteristics">
  <div class="usecase-pattern-meta-item"><span>DEPLOYMENT</span><strong>Embedded or brokered</strong></div>
  <div class="usecase-pattern-meta-item"><span>PRIMARY CONCERN</span><strong>Load isolation</strong></div>
</div>

A request-facing component should not necessarily perform every expensive operation itself. It can validate a command, publish a work item and return an acceptance response while one or more workers process the task.

<div class="usecase-flow" role="img" aria-label="A producer publishes jobs to a work queue consumed by a pool of workers, each acknowledging completed work.">
  <div class="usecase-single">REQUEST / JOB PRODUCER</div>
  <div class="usecase-flow-arrow">↓ publish job</div>
  <div class="usecase-core"><b>WORK QUEUE</b><small>Admission limit · ready messages · outstanding deliveries</small></div>
  <div class="usecase-flow-arrow">↓ competing consumers</div>
  <div class="usecase-components usecase-consumers"><span>WORKER 01</span><span>WORKER 02</span><span>WORKER N</span></div>
  <div class="usecase-flow-arrow">↓ acknowledge / reject</div>
  <div class="usecase-single">COMPLETION OR FAILURE HANDLER</div>
</div>

This pattern is useful for document conversion, image processing, report generation, imports, batch calculations, notifications and other work whose completion need not be synchronous with the initiating request.

<figure class="usecase-figure">
  <img src="{{ '/assets/images/use-case-worker-pool.svg' | relative_url }}" alt="A job producer publishes to a bounded work queue consumed by multiple workers, with results acknowledged after processing.">
  <figcaption><span>FIG. 02</span> Competing consumers share work; prefetch and queue admission bound the amount of outstanding work.</figcaption>
</figure>

**The important semantics are not the queue diagram; they are the failure rules.**

- A delivery is not the same thing as a message. The delivery tag identifies a particular outstanding delivery.
- A worker should acknowledge only after the work has reached the application's defined completion point.
- Rejection/requeue is not a substitute for a retry policy. A poison message can otherwise circulate indefinitely.
- Prefetch constrains outstanding deliveries; it should be chosen in relation to worker concurrency and task memory.
- Queue capacity and broker resource limits must be treated as admission control, not as optional tuning.

Hyrx Core provides queue and delivery primitives. Application-level retry budgets, idempotency keys, dead-letter policy and job-result storage remain application design responsibilities unless supplied by a higher-level component.

## 3. Local services and process isolation

<div class="usecase-pattern-meta" aria-label="Pattern characteristics">
  <div class="usecase-pattern-meta-item"><span>DEPLOYMENT</span><strong>Same host</strong></div>
  <div class="usecase-pattern-meta-item"><span>TRANSPORT</span><strong>Unix-domain socket</strong></div>
</div>

Sometimes components should not share a process: they may have different restart policies, privilege levels, language runtimes, dependency sets or resource budgets. Local IPC allows them to communicate without turning a same-host interaction into a network deployment.

Typical arrangements include a desktop application with helper processes, a local automation service, a device gateway with isolated drivers, or a group of cooperating services on one workstation or edge computer.

<div class="usecase-local-grid">
  <div><b>APPLICATION</b><small>Producer / consumer</small></div>
  <div class="usecase-local-link"><span>Unix-domain socket</span><i>↔</i></div>
  <div><b>LOCAL SERVICE</b><small>Independent process</small></div>
</div>

**Why choose a process boundary?**
- Fault containment: a helper can be restarted without restarting the parent application.
- Privilege separation: the service can run under a narrower operating-system identity.
- Runtime independence: components need not share a language or dependency graph.
- Resource governance: process-level limits can complement queue-level limits.

A socket is not a security policy by itself. File-system permissions, peer identity, service ownership, message validation and the service's own authorization model still matter. Nor should local IPC be presumed to have embedded-path latency: serialisation, kernel transitions, scheduling and copying are real costs.

Use the <a href="{{ '/transports/' | relative_url }}">transport guide</a> and benchmark the actual workload before choosing between direct calls and IPC.

## 4. Distributed services and integration

<div class="usecase-pattern-meta" aria-label="Pattern characteristics">
  <div class="usecase-pattern-meta-item"><span>DEPLOYMENT</span><strong>Across hosts</strong></div>
  <div class="usecase-pattern-meta-item"><span>CHOICE</span><strong>Hyrx transport or HyrxMQ</strong></div>
</div>

When components run on different machines, messaging becomes a network and operations concern. Connections fail, latency varies, consumers become unavailable and capacity must be managed across independently deployed services.

Hyrx's architecture keeps the message semantics conceptually separate from the transport. A native Hyrx transport and AMQP 0-9-1 are nevertheless different protocol contracts; they are not interchangeable merely because both carry messages.

<div class="usecase-service-map" role="img" aria-label="Two services on separate hosts communicate through a network transport or through an independently deployed HyrxMQ broker.">
  <div><b>SERVICE A</b><small>Host / process A</small></div>
  <div class="usecase-network"><span>NETWORK BOUNDARY</span><i>↔</i><small>Native Hyrx transport or AMQP client protocol</small></div>
  <div><b>SERVICE B</b><small>Host / process B</small></div>
</div>

Choose this pattern when independent deployment, remote consumers, network segmentation or shared broker access justify the operational cost.

**Distributed-systems responsibilities remain.** A messaging engine does not provide distributed transactions, consensus, global ordering, service discovery, orchestration or exactly-once business effects. Applications should assume that network operations can fail ambiguously and design idempotent handlers, explicit timeouts, bounded retries and observable correlation.

For AMQP-speaking applications, HyrxMQ is the broker product. Its current scope is single-instance; clustering is not an implied capability.

## 5. Event-driven systems and domain integration

<div class="usecase-pattern-meta" aria-label="Pattern characteristics">
  <div class="usecase-pattern-meta-item"><span>STYLE</span><strong>Publish / subscribe</strong></div>
  <div class="usecase-pattern-meta-item"><span>CORE MECHANISM</span><strong>Exchange routing</strong></div>
</div>

A domain event records that something happened: an order was accepted, a device changed state, a payment was reconciled, or a document was indexed. Multiple downstream components can react without the producer knowing their implementation details.

A publisher sends an event to an exchange. Bindings determine which queues receive it; consumers process their own queue copies. This is a useful way to reduce direct dependencies between independently evolving components.

<figure class="usecase-figure">
  <img src="{{ '/assets/images/use-case-event-routing.svg' | relative_url }}" alt="A domain event publisher sends a message to an exchange, which routes it to separate analytics, search-index and notification queues.">
  <figcaption><span>FIG. 03</span> One publisher; routing determines the destination set; each queue owns its delivery lifecycle.</figcaption>
</figure>

Routing semantics provide several useful patterns:

| Requirement | Exchange approach | Example |
|---|---|---|
| Exact destination selection | Direct | `billing.invoice.created` |
| Hierarchical event categories | Topic | `device.*.alarm` or `order.#` |
| Broadcast to every bound queue | Fanout | Configuration invalidation |
| Match message attributes | Headers | Events selected by metadata |

Multiple matching bindings to the same destination do not imply multiple copies to that queue: routing resolves a destination set. Each distinct destination receives its own routed message ownership.

**Do not confuse event distribution with an event store.** Queues are delivery structures, not automatically a permanent domain-event log. Retention, replay, schema evolution, ordering scope, deduplication and audit history need explicit designs.

See <a href="{{ '/routing-delivery/' | relative_url }}">messaging and routing semantics</a> for the exact exchange, queue and delivery model.

## 6. Workflow and pipeline processing

<div class="usecase-pattern-meta" aria-label="Pattern characteristics">
  <div class="usecase-pattern-meta-item"><span>STYLE</span><strong>Staged processing</strong></div>
  <div class="usecase-pattern-meta-item"><span>CORE MECHANISM</span><strong>Queues between stages</strong></div>
</div>

A pipeline decomposes a long-running operation into stages with explicit inputs and outputs. Each stage can have its own worker pool, resource limits and operational visibility.

<div class="usecase-pipeline" role="img" aria-label="A staged workflow from intake to validation to transformation to persistence, with a queue between each stage.">
  <div><b>INTAKE</b><small>Validate request</small></div><i>→</i>
  <div><b>QUEUE 01</b><small>Accepted work</small></div><i>→</i>
  <div><b>TRANSFORM</b><small>Process payload</small></div><i>→</i>
  <div><b>QUEUE 02</b><small>Next stage</small></div><i>→</i>
  <div><b>COMMIT</b><small>Persist result</small></div>
</div>

This is appropriate for ETL, media pipelines, document ingestion, data enrichment, report production and multi-step business processes.

<figure class="usecase-figure">
  <img src="{{ '/assets/images/use-case-pipeline.svg' | relative_url }}" alt="A staged pipeline passes work through intake, a queue, transformation, a second queue and persistence.">
  <figcaption><span>FIG. 04</span> Queues isolate stage capacity and failure, but do not create a transaction across the complete workflow.</figcaption>
</figure>

The queue between stages is a decoupling point, not a transaction spanning the whole workflow. If a stage commits an external side effect and crashes before acknowledging its message, the work may be delivered again. Make side effects idempotent or record completion in a durable application-level ledger. Where ordering matters, define the ordering key and scope rather than assuming a global order.

Use bounded admission to prevent an upstream stage from overwhelming a slower downstream stage. Monitor queue depth, age of oldest work, processing latency, rejection rate and consumer utilisation; throughput alone can conceal a growing backlog.

## 7. Robotics, simulation and real-time-adjacent systems

<div class="usecase-pattern-meta" aria-label="Pattern characteristics">
  <div class="usecase-pattern-meta-item"><span>DOMAIN</span><strong>Robotics / simulation</strong></div>
  <div class="usecase-pattern-meta-item"><span>STARTING POINT</span><strong>Embedded Core</strong></div>
</div>

A robotics or simulation application may contain perception, state estimation, planning, control, telemetry and scenario-management components. A simulation may also contain many logical agents, each with its own state and decision loop.

Hyrx can provide explicit communication paths between these components without needing to understand what a robot, agent, sensor or simulated world means.

<figure class="usecase-figure">
  <img src="{{ '/assets/images/use-case-robotics.svg' | relative_url }}" alt="Robotics and simulation components for perception, world state, planning and action communicate through Hyrx Core.">
  <figcaption><span>FIG. 05</span> Messaging can coordinate supervisory and asynchronous components without replacing deterministic control.</figcaption>
</figure>

Potential applications include:
- Sensor and telemetry fan-out to independent consumers.
- Coordination between simulation subsystems and logical agents.
- Work distribution for planning, search or environment analysis.
- Separation of hardware-facing adapters from application logic.
- Local observability and diagnostic event streams.

**A critical boundary:** Hyrx is not a hard real-time scheduler, deterministic simulation kernel, control loop, safety controller or shared-memory data plane. Do not place a deadline-critical actuator loop behind an unqualified asynchronous queue. Keep hard real-time control in the appropriate execution environment; use messaging for supervisory commands, state exchange, asynchronous work and telemetry where its latency and failure model are acceptable.

Shared memory is an optimisation candidate with additional lifecycle and synchronisation obligations, not a capability to assume from the existence of a transport-independent core.

## 8. Agentic and multi-agent applications

<div class="usecase-pattern-meta" aria-label="Pattern characteristics">
  <div class="usecase-pattern-meta-item"><span>DOMAIN</span><strong>Agent systems</strong></div>
  <div class="usecase-pattern-meta-item"><span>STARTING POINT</span><strong>Embedded or local IPC</strong></div>
</div>

An agentic application can be decomposed into components for perception, context retrieval, planning, tool execution, memory updates, evaluation and supervision. Messaging makes the boundaries between those components explicit and allows work to be queued, observed and independently scaled.

For example, a supervisor may publish a task; a planner may emit a proposed action; a policy component may approve or reject it; a tool worker may execute it; and a result handler may publish completion.

<figure class="usecase-figure">
  <img src="{{ '/assets/images/use-case-agent-workflow.svg' | relative_url }}" alt="A supervised agent workflow from task to plan, policy check, tool execution and result, with audit and evaluation paths.">
  <figcaption><span>FIG. 06</span> Separate reasoning, authorisation and execution; do not mistake message delivery for policy enforcement.</figcaption>
</figure>

This architecture can support:
- Explicit work queues for expensive model or tool operations.
- Separation of untrusted tool execution from orchestration.
- Independent consumers for audit, evaluation and telemetry.
- Correlation of task, decision and execution events.
- Bounded concurrency and backpressure around scarce resources.

Hyrx does not provide agent cognition, model inference, tool permissions, policy evaluation, durable conversational memory or workflow orchestration. Those are application services. A message broker can carry an instruction; it cannot establish that the instruction is safe, authorised or correct.

## 9. Existing AMQP 0-9-1 applications

<div class="usecase-pattern-meta" aria-label="Pattern characteristics">
  <div class="usecase-pattern-meta-item"><span>INTEGRATION</span><strong>Existing AMQP clients</strong></div>
  <div class="usecase-pattern-meta-item"><span>PRODUCT</span><strong>HyrxMQ</strong></div>
</div>

Teams with applications already using AMQP 0-9-1 can evaluate HyrxMQ as an alternative broker implementation without rewriting clients to a Hyrx-native API.

HyrxMQ exposes AMQP at the product boundary and translates protocol operations into Hyrx Core operations. This preserves the architectural distinction: AMQP is the client-facing interoperability contract, not the internal definition of Hyrx Core.

Use the compatibility matrix and migration guide to test the actual methods, properties, queue arguments, exchange types, acknowledgement patterns, publisher confirms, transactions, TLS configuration and client-library behaviour used by the estate. “Speaks AMQP” is not a sufficient migration test.

- <a href="{{ '/compatibility/' | relative_url }}">AMQP compatibility and supported behaviour</a>
- <a href="https://github.com/zharia/HyrxMQ/blob/main/docs/MIGRATION_FROM_RABBITMQ.md">Migration from RabbitMQ</a>
- <a href="{{ '/deployment/' | relative_url }}">Deployment and operating model</a>

HyrxMQ is currently a single-instance broker product. Do not infer clustering, cross-node replication or distributed queue semantics from its AMQP interface.

## Choosing an architecture

The following is a starting-point matrix, not a universal prescription. It deliberately separates the communication requirement from the mechanism used to satisfy it.

| System requirement | Recommended starting point | Why |
|---|---|---|
| Components within one application | Embedded Hyrx Core | Avoid an unnecessary process and network hop |
| Background jobs within one process | Embedded Core queues and consumers | Separate work from request handling |
| Independent local processes | Unix-domain socket path | Process isolation without remote networking |
| Services across hosts | Qualified Hyrx network transport | Explicit network boundary |
| Existing AMQP 0-9-1 clients | HyrxMQ | Established client ecosystem |
| Durable business workflow | HyrxMQ `file`/`rust-wal` mode where broker restart recovery is required, plus an application-owned durable ledger for business transactions | Keep domain state, transaction boundaries and idempotency in the application; broker persistence protects broker delivery state, not business completion |
| Agent or simulation internals | Embedded Core first | Keep domain logic outside the messaging substrate |
| Deadline-critical control loop | Dedicated real-time mechanism | Messaging is not a hard real-time guarantee |

### A practical decision sequence

1. **Identify the communication graph.** Which components publish, consume, broadcast or compete for work?
2. **Define delivery semantics.** What constitutes success? When is acknowledgement valid? Can work be repeated?
3. **Choose the failure boundary.** Must a component survive another component's crash? Does it need a separate privilege or resource budget?
4. **Choose the transport.** Direct calls for one process; local IPC for local isolation; network transport for remote components; AMQP through HyrxMQ for external AMQP clients.
5. **Set resource limits.** Bound queue depth, message size, consumer concurrency and memory. Specify what the producer observes when capacity is exhausted.
6. **Define state ownership.** Select HyrxMQ's storage mode deliberately. `disabled` and `memory` are volatile; `file` and `rust-wal` persist broker delivery state. Keep domain records, transactions and idempotency in an application-owned system; do not equate broker durability with business completion.
7. **Measure the actual path.** Include payload size, fan-out, concurrency, consumer speed, acknowledgement mode and transport.

## What Hyrx does not make disappear

Messaging can reduce coupling. It does not abolish distributed-systems problems or replace application architecture. The distinction matters: Hyrx supplies message-routing and delivery machinery; the application remains accountable for business correctness.

| Concern | Who owns it? |
|---|---|
| Message identity, routing and delivery state | Hyrx Core |
| Domain schemas and versioning | Application |
| Idempotency and business deduplication | Application |
| Retry budgets and poison-message handling | Application / higher-level service |
| Distributed transactions and sagas | Application architecture |
| Service discovery and orchestration | Deployment platform |
| Hard real-time scheduling | Real-time runtime / operating system |
| Agent reasoning and tool policy | Agent application |
| Broker authentication, selectable persistence, delivery and operations | HyrxMQ product boundary |

A queue is not a database, an acknowledgement is not a business transaction, and a successful publish is not proof that a downstream business process has completed.

## Implementation and evidence boundary

These use-cases describe architectural patterns that can be built with the platform; they do not assert that Hyrx ships a turnkey workflow engine, robotics framework, agent runtime or distributed orchestration system.

The current engineering record distinguishes specified behaviour, implementation, tests and demonstrated qualification. The HyrxMQ v0.0.4 sign-off is a historical engineering record. The 1 January 2027 volatile-only broker scope was superseded on 2 January 2027. HyrxMQ now supports selectable persistence; the earlier experiments remain historical evidence and do not replace exact-head qualification of the restored runtime path. Security, interoperability, capacity and operational gaps remain tracked separately. Core and transport capabilities must be assessed separately from broker-product qualification.

For implementation decisions, consult:
- <a href="{{ '/hyrx-core/' | relative_url }}">Hyrx Core</a> — core responsibility and API boundary.
- <a href="{{ '/routing-delivery/' | relative_url }}">Messaging and routing semantics</a> — exchanges, bindings, queues and delivery.
- <a href="{{ '/transports/' | relative_url }}">Transports</a> — deployment boundary and transport status.
- <a href="{{ '/reliability/' | relative_url }}">Reliability and volatile delivery</a> — failure and recovery questions.
- <a href="{{ '/security/' | relative_url }}">Security</a> and <a href="{{ '/operations/' | relative_url }}">Operations</a> — broker concerns.
- <a href="{{ '/status/' | relative_url }}">Project status</a> — evidence and qualification boundary.
- <a href="https://github.com/zharia/HyrxMQ/blob/main/docs/CORE_ENGINE.md">Core engine contract</a> and <a href="https://github.com/zharia/HyrxMQ/blob/main/docs/SEMANTIC_INVARIANTS.md">semantic invariant register</a> — engineering source of truth.

<div class="usecases-outro">
  <span>THE DESIGN PRINCIPLE</span>
  <strong>Start with the smallest useful messaging boundary. Preserve the semantics as the system grows.</strong>
  <p>Embed first. Isolate when necessary. Distribute when justified. Interoperate at the edge.</p>
</div>
