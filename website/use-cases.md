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

<div class="usecase-boundary-map" role="img" aria-label="A progression from embedded components through local processes and networked services to external AMQP clients served by HyrxMQ.">
  <div class="usecase-boundary-heading"><span>DEPLOYMENT CONTINUUM</span><span>ADD A BOUNDARY ONLY WHEN IT EARNS ITS KEEP</span></div>
  <div class="usecase-boundary-track">
    <div class="usecase-boundary-node"><b>01</b><strong>Embedded</strong><small>Direct Core API</small><em>One process</em></div>
    <i aria-hidden="true">→</i>
    <div class="usecase-boundary-node"><b>02</b><strong>Local IPC</strong><small>Unix-domain socket</small><em>One host</em></div>
    <i aria-hidden="true">→</i>
    <div class="usecase-boundary-node"><b>03</b><strong>Networked</strong><small>Hyrx transport</small><em>Across hosts</em></div>
    <i aria-hidden="true">→</i>
    <div class="usecase-boundary-node usecase-boundary-product"><b>04</b><strong>HyrxMQ</strong><small>AMQP 0-9-1</small><em>Broker product</em></div>
  </div>
  <p>Conceptual deployment choices, not a claim that all transports share identical maturity or guarantees. Consult <a href="{{ '/transports/' | relative_url }}">transport status</a> before selecting a production path.</p>
</div>

## 1. Embedded application architecture

<aside class="usecase-pattern-meta"><span>DEPLOYMENT</span><b>Same process</b><span>BEST STARTING POINT</span><b>Hyrx Core</b></aside>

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

<aside class="usecase-pattern-meta"><span>DEPLOYMENT</span><b>Embedded or brokered</b><span>PRIMARY CONCERN</span><b>Load isolation</b></aside>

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

**The important semantics are not the queue diagram; they are the failure rules.**

- A delivery is not the same thing as a message. The delivery tag identifies a particular outstanding delivery.
- A worker should acknowledge only after the work has reached the application's defined completion point.
- Rejection/requeue is not a substitute for a retry policy. A poison message can otherwise circulate indefinitely.
- Prefetch constrains outstanding deliveries; it should be chosen in relation to worker concurrency and task memory.
- Queue capacity and broker resource limits must be treated as admission control, not as optional tuning.

Hyrx Core provides queue and delivery primitives. Application-level retry budgets, idempotency keys, dead-letter policy and job-result storage remain application design responsibilities unless supplied by a higher-level component.

## 3. Local services and process isolation

<aside class="usecase-pattern-meta"><span>DEPLOYMENT</span><b>Same host</b><span>TRANSPORT</span><b>Unix-domain socket</b></aside>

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

<aside class="usecase-pattern-meta"><span>DEPLOYMENT</span><b>Across hosts</b><span>CHOICE</span><b>Hyrx transport or HyrxMQ</b></aside>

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

<aside class="usecase-pattern-meta"><span>STYLE</span><b>Publish / subscribe</b><span>CORE MECHANISM</span><b>Exchange routing</b></aside>

A domain event records that something happened: an order was accepted, a device changed state, a payment was reconciled, or a document was indexed. Multiple downstream components can react without the producer knowing their implementation details.

A publisher sends an event to an exchange. Bindings determine which queues receive it; consumers process their own queue copies. This is a useful way to reduce direct dependencies between independently evolving components.

<div class="usecase-event-map" role="img" aria-label="One event publisher sends an event to an exchange that routes it to three independent consumer queues.">
  <div class="usecase-single">DOMAIN EVENT PUBLISHER</div>
  <div class="usecase-flow-arrow">↓ publish event</div>
  <div class="usecase-core"><b>EXCHANGE</b><small>Direct · topic · fanout · headers</small></div>
  <div class="usecase-fanout-lines"><span></span><span></span><span></span></div>
  <div class="usecase-event-destinations">
    <div><b>QUEUE A</b><small>Analytics</small></div>
    <div><b>QUEUE B</b><small>Search index</small></div>
    <div><b>QUEUE C</b><small>Notifications</small></div>
  </div>
</div>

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

<aside class="usecase-pattern-meta"><span>STYLE</span><b>Staged processing</b><span>CORE MECHANISM</span><b>Queues between stages</b></aside>

A pipeline decomposes a long-running operation into stages with explicit inputs and outputs. Each stage can have its own worker pool, resource limits and operational visibility.

<div class="usecase-pipeline" role="img" aria-label="A staged workflow from intake to validation to transformation to persistence, with a queue between each stage.">
  <div><b>INTAKE</b><small>Validate request</small></div><i>→</i>
  <div><b>QUEUE 01</b><small>Accepted work</small></div><i>→</i>
  <div><b>TRANSFORM</b><small>Process payload</small></div><i>→</i>
  <div><b>QUEUE 02</b><small>Next stage</small></div><i>→</i>
  <div><b>COMMIT</b><small>Persist result</small></div>
</div>

This is appropriate for ETL, media pipelines, document ingestion, data enrichment, report production and multi-step business processes.

The queue between stages is a decoupling point, not a transaction spanning the whole workflow. If a stage commits an external side effect and crashes before acknowledging its message, the work may be delivered again. Make side effects idempotent or record completion in a durable application-level ledger. Where ordering matters, define the ordering key and scope rather than assuming a global order.

Use bounded admission to prevent an upstream stage from overwhelming a slower downstream stage. Monitor queue depth, age of oldest work, processing latency, rejection rate and consumer utilisation; throughput alone can conceal a growing backlog.

## 7. Robotics, simulation and real-time-adjacent systems

<aside class="usecase-pattern-meta"><span>DOMAIN</span><b>Robotics / simulation</b><span>STARTING POINT</span><b>Embedded Core</b></aside>

A robotics or simulation application may contain perception, state estimation, planning, control, telemetry and scenario-management components. A simulation may also contain many logical agents, each with its own state and decision loop.

Hyrx can provide explicit communication paths between these components without needing to understand what a robot, agent, sensor or simulated world means.

<div class="usecase-agent-map" role="img" aria-label="Perception, world state, planning and action components communicate through an embedded Hyrx messaging core.">
  <div class="usecase-agent-node"><b>PERCEPTION</b><small>Sensor events</small></div>
  <div class="usecase-agent-node"><b>WORLD STATE</b><small>State updates</small></div>
  <div class="usecase-agent-hub"><b>HYRX CORE</b><small>Message routing and delivery</small></div>
  <div class="usecase-agent-node"><b>PLANNING</b><small>Intent / plan</small></div>
  <div class="usecase-agent-node"><b>ACTION</b><small>Commands</small></div>
</div>

Potential applications include:
- Sensor and telemetry fan-out to independent consumers.
- Coordination between simulation subsystems and logical agents.
- Work distribution for planning, search or environment analysis.
- Separation of hardware-facing adapters from application logic.
- Local observability and diagnostic event streams.

**A critical boundary:** Hyrx is not a hard real-time scheduler, deterministic simulation kernel, control loop, safety controller or shared-memory data plane. Do not place a deadline-critical actuator loop behind an unqualified asynchronous queue. Keep hard real-time control in the appropriate execution environment; use messaging for supervisory commands, state exchange, asynchronous work and telemetry where its latency and failure model are acceptable.

Shared memory is an optimisation candidate with additional lifecycle and synchronisation obligations, not a capability to assume from the existence of a transport-independent core.

## 8. Agentic and multi-agent applications

<aside class="usecase-pattern-meta"><span>DOMAIN</span><b>Agent systems</b><span>STARTING POINT</span><b>Embedded or local IPC</b></aside>

An agentic application can be decomposed into components for perception, context retrieval, planning, tool execution, memory updates, evaluation and supervision. Messaging makes the boundaries between those components explicit and allows work to be queued, observed and independently scaled.

For example, a supervisor may publish a task; a planner may emit a proposed action; a policy component may approve or reject it; a tool worker may execute it; and a result handler may publish completion.

<div class="usecase-agent-pipeline" role="img" aria-label="A supervised agent workflow: task, planning, policy check, tool execution and result.">
  <span>TASK</span><i>→</i><span>PLAN</span><i>→</i><span>POLICY</span><i>→</i><span>TOOL</span><i>→</i><span>RESULT</span>
</div>

This architecture can support:
- Explicit work queues for expensive model or tool operations.
- Separation of untrusted tool execution from orchestration.
- Independent consumers for audit, evaluation and telemetry.
- Correlation of task, decision and execution events.
- Bounded concurrency and backpressure around scarce resources.

Hyrx does not provide agent cognition, model inference, tool permissions, policy evaluation, durable conversational memory or workflow orchestration. Those are application services. A message broker can carry an instruction; it cannot establish that the instruction is safe, authorised or correct.

## 9. Existing AMQP 0-9-1 applications

<aside class="usecase-pattern-meta"><span>INTEGRATION</span><b>Existing AMQP clients</b><span>PRODUCT</span><b>HyrxMQ</b></aside>

Teams with applications already using AMQP 0-9-1 can evaluate HyrxMQ as an alternative broker implementation without rewriting clients to a Hyrx-native API.

HyrxMQ exposes AMQP at the product boundary and translates protocol operations into Hyrx Core operations. This preserves the architectural distinction: AMQP is the client-facing interoperability contract, not the internal definition of Hyrx Core.

Use the compatibility matrix and migration guide to test the actual methods, properties, queue arguments, exchange types, acknowledgement patterns, publisher confirms, transactions, TLS configuration and client-library behaviour used by the estate. “Speaks AMQP” is not a sufficient migration test.

- <a href="{{ '/compatibility/' | relative_url }}">AMQP compatibility and supported behaviour</a>
- <a href="https://github.com/zharia/HyrxMQ/blob/main/docs/MIGRATION_FROM_RABBITMQ.md">Migration from RabbitMQ</a>
- <a href="{{ '/deployment/' | relative_url }}">Deployment and operating model</a>

HyrxMQ is currently a single-instance broker product. Do not infer clustering, cross-node replication or distributed queue semantics from its AMQP interface.

## Choosing an architecture

The following is a starting-point matrix, not a universal prescription.

| System requirement | Recommended starting point | Why |
|---|---|---|
| Components within one application | Embedded Hyrx Core | Avoid an unnecessary process and network hop |
| Background jobs within one process | Embedded Core queues and consumers | Separate work from request handling |
| Independent local processes | Unix-domain socket path | Process isolation without remote networking |
| Services across hosts | Qualified Hyrx network transport | Explicit network boundary |
| Existing AMQP 0-9-1 clients | HyrxMQ | Established client ecosystem |
| Durable broker workload | HyrxMQ with an explicitly selected persistence mode | Broker-level operational lifecycle |
| Agent or simulation internals | Embedded Core first | Keep domain logic outside the messaging substrate |
| Deadline-critical control loop | Dedicated real-time mechanism | Messaging is not a hard real-time guarantee |

### A practical decision sequence

1. **Identify the communication graph.** Which components publish, consume, broadcast or compete for work?
2. **Define delivery semantics.** What constitutes success? When is acknowledgement valid? Can work be repeated?
3. **Choose the failure boundary.** Must a component survive another component's crash? Does it need a separate privilege or resource budget?
4. **Choose the transport.** Direct calls for one process; local IPC for local isolation; network transport for remote components; AMQP through HyrxMQ for external AMQP clients.
5. **Set resource limits.** Bound queue depth, message size, consumer concurrency and memory. Specify what the producer observes when capacity is exhausted.
6. **Qualify durability.** Decide which messages must survive which failures. Do not equate queueing with persistence.
7. **Measure the actual path.** Include payload size, fan-out, concurrency, consumer speed, acknowledgement mode, transport and persistence configuration.

## What Hyrx does not make disappear

Messaging can reduce coupling. It does not abolish distributed-systems problems or replace application architecture.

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
| Broker persistence, authentication and operations | HyrxMQ product boundary |

A queue is not a database, an acknowledgement is not a business transaction, and a successful publish is not proof that a downstream business process has completed.

## Implementation and evidence boundary

These use-cases describe architectural patterns that can be built with the platform; they do not assert that Hyrx ships a turnkey workflow engine, robotics framework, agent runtime or distributed orchestration system.

The current engineering record distinguishes specified behaviour, implementation, tests and demonstrated qualification. The HyrxMQ v0.0.4 sign-off records a single-instance production baseline, including AMQP interoperability, persistence/recovery testing, TLS, resource controls and operational checks, alongside explicit remaining gaps. Core and transport capabilities must be assessed separately from broker-product qualification.

For implementation decisions, consult:
- <a href="{{ '/hyrx-core/' | relative_url }}">Hyrx Core</a> — core responsibility and API boundary.
- <a href="{{ '/routing-delivery/' | relative_url }}">Messaging and routing semantics</a> — exchanges, bindings, queues and delivery.
- <a href="{{ '/transports/' | relative_url }}">Transports</a> — deployment boundary and transport status.
- <a href="{{ '/reliability/' | relative_url }}">Reliability and persistence</a> — failure and recovery questions.
- <a href="{{ '/security/' | relative_url }}">Security</a> and <a href="{{ '/operations/' | relative_url }}">Operations</a> — broker concerns.
- <a href="{{ '/status/' | relative_url }}">Project status</a> — evidence and qualification boundary.
- <a href="https://github.com/zharia/HyrxMQ/blob/main/docs/CORE_ENGINE.md">Core engine contract</a> and <a href="https://github.com/zharia/HyrxMQ/blob/main/docs/SEMANTIC_INVARIANTS.md">semantic invariant register</a> — engineering source of truth.

<div class="usecases-outro">
  <span>THE DESIGN PRINCIPLE</span>
  <strong>Start with the smallest useful messaging boundary. Preserve the semantics as the system grows.</strong>
  <p>Embed first. Isolate when necessary. Distribute when justified. Interoperate at the edge.</p>
</div>
