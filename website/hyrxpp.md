---
layout: page
title: Hyrx++
description: A computational object runtime for systems that need to coordinate access to data and computational resources across processes, devices and heterogeneous environments.
eyebrow: THE HYRX COMPUTATIONAL RUNTIME
permalink: /hyrxpp/
---

<div class="usecases-intro">
  <p class="usecases-thesis">Make computational resources first-class runtime entities.</p>
  <p>Hyrx++ is being built to coordinate the identity, authority, access and lifecycle of computational objects—tensors, frames, datasets, model partitions, memory regions and intermediate state—without requiring every exchange to become a bulk message transfer.</p>
  <div class="usecases-tags"><span>COMPUTATIONAL OBJECTS</span><span>EXPLICIT AUTHORITY</span><span>PROVIDER-NEUTRAL MODEL</span><span>RESOURCE LIFECYCLE</span></div>
</div>

<div class="hero-actions">
  <a class="hero-action primary" href="https://github.com/zharia/HyrxMQ">Explore the Hyrx family source <span aria-hidden="true">↗</span></a>
  <a class="hero-action" href="#hyrxpp-use-cases">Explore the use cases <span aria-hidden="true">↗</span></a>
</div>

## The problem: data is more than a message payload

A modern AI, media, scientific or robotics system may pass large data structures through a chain of independently developed components. A tensor moves from preprocessing to inference; a video frame moves from decoder to analytics to compositor; a point cloud moves from sensor ingestion to perception and mapping.

Messaging is excellent for communicating intent, references, readiness and completion. But a message acknowledgement does not mean every consumer has finished using the memory region referenced by that message. Nor does a broker, by itself, establish device-specific access, evaluate authority over a computational object or know when its backing resource can safely be reclaimed.

Hyrx++ is designed for that missing layer.

## A computational object runtime

A **computational object** is a logically identifiable, typed resource used by computation. Its physical representation may reside in host memory, shared memory, accelerator memory or another provider-managed domain.

Hyrx++ coordinates the contract around that resource:

<div class="grid-links">
  <div class="family-card"><strong>Logical identity and description</strong><small>Give objects stable logical identity, generations, schemas and descriptors without exposing provider handles as canonical identity.</small></div>
  <div class="family-card"><strong>Explicit access authority</strong><small>Separate object references from permission. Evaluate which principal may perform which operation.</small></div>
  <div class="family-card"><strong>Provider-specific access</strong><small>Resolve a concrete access mechanism through a provider that declares its capabilities and guarantees.</small></div>
  <div class="family-card"><strong>Managed resource lifecycle</strong><small>Coordinate readiness, acquisition, leases, release, quiescence and reclamation.</small></div>
</div>

## Coordination plane and data plane

Hyrx++ separates the coordination of computation from access to the actual data.

<div class="architecture-strip architecture-strip-five" role="img" aria-label="Applications use the Hyrx++ object API, which coordinates identity, authority and lifecycle through Hyrx Core and provider-specific data paths.">
  <div class="architecture-step"><strong>Application</strong><span>OBJECT API</span></div>
  <div class="architecture-step"><strong>Hyrx++</strong><span>IDENTITY / ACCESS</span></div>
  <div class="architecture-step"><strong>Hyrx Core</strong><span>COORDINATION</span></div>
  <div class="architecture-step"><strong>Provider</strong><span>DATA PATH</span></div>
  <div class="architecture-step"><strong>Resource</strong><span>MEMORY / DEVICE</span></div>
</div>

Coordination messages can carry object references, access intent, readiness dependencies and lifecycle events. The provider establishes the actual data path. Depending on the environment, that may be an in-process host-memory view, a shared-memory mapping, accelerator IPC or a network transfer/access mechanism.

This is not a universal zero-copy promise. A provider must report whether it maps, exposes, stages or transfers data, together with the synchronisation and teardown guarantees that apply.

<div id="hyrxpp-use-cases"></div>

## Where Hyrx++ is a compelling fit

The common thread across these domains is not simply high throughput. It is the need to manage data as a live computational resource with identity, authority and a lifetime that can outlast the message that announced it.

### AI inference and multi-model platforms

An inference pipeline may comprise ingestion, decoding, preprocessing, model execution, postprocessing and ranking. Each stage can consume or produce large tensors and intermediate activations.

Hyrx++ can make those tensors computational objects. Coordination messages carry references and stage intent; the runtime resolves the current object incarnation, checks authority and establishes the supported provider path. Explicit access sessions help prevent a buffer being recycled while a downstream stage is still reading it.

**Why Hyrx++:** it offers one object and lifecycle contract across otherwise framework-specific boundaries. Teams can connect different model runtimes without making one framework's tensor handle the platform-wide identity model.

**Initial fit:** embedded host-memory pipelines. **Future:** shared-memory and accelerator providers. Hyrx++ does not execute inference or replace PyTorch, ONNX Runtime, TensorRT or a model scheduler.

### GPU and accelerator-aware processing

GPU workloads produce device-resident tensors, model weights and intermediate results. Native accelerator APIs expose memory-sharing and synchronisation mechanisms, but these are vendor- and context-specific.

Hyrx++ is designed to keep logical identity and access authority separate from the physical device representation. A future provider can implement native mapping, event synchronisation, device compatibility and teardown without leaking those details into the universal object model.

**Why Hyrx++:** a stable application-facing object contract can coexist with native accelerator mechanisms and explicit capability negotiation.

**Initial fit:** define the object/provider boundary and host-memory semantics. **Future:** CUDA IPC and ROCm providers, validated on named hardware. It is not a GPU scheduler or replacement for vendor runtimes.

### Scientific and high-performance computing

Scientific workflows combine simulation, numerical processing, visualisation and analysis. Arrays, meshes, sparse matrices and simulation snapshots may be shared across independently developed tools.

Hyrx++ can identify and describe those resources independently of their physical representation, while versions and generations help consumers reject stale references. Explicit resource lifetime is valuable when a visualiser continues reading a result after the workflow notification has been acknowledged.

**Why Hyrx++:** it supplies a common object-access contract without forcing every scientific component into one storage format or execution framework.

**Initial fit:** embedded scientific applications and host-memory snapshots. **Future:** shared-memory, accelerator and network providers. It complements rather than replaces MPI, numerical libraries, workflow schedulers and parallel filesystems.

### Real-time media and computer vision

Media pipelines move frames, image planes, audio blocks and encoded segments through decoder, transform, inference, compositor and encoder stages. Copying large frames can consume bandwidth and add latency.

A frame can be a typed, versioned computational object with format metadata, readiness and a managed lifetime. The runtime can track active consumers and avoid treating message acknowledgement as permission to recycle the backing buffer.

**Why Hyrx++:** it makes buffer ownership, access and safe reuse explicit across multiple consumers, rather than relying on bespoke callbacks at every integration boundary.

**Initial fit:** host-memory frame processing. **Future:** hardware decode/encode, GPU-resident frames and cross-process media providers. It is not a codec, streaming server or hard-real-time scheduler.

### Robotics, sensor fusion and autonomous systems

Camera frames, lidar point clouds, occupancy grids, sensor batches and localisation snapshots are natural computational objects. They may be consumed by perception, mapping, planning, telemetry and recording components running in different processes.

Hyrx++ can distinguish a registered object from one that is ready, authorised and currently accessible. That is useful when several consumers share sensor-derived data and buffer reuse must respect outstanding access.

**Why Hyrx++:** a common identity and lifecycle model can reduce bespoke glue between independently developed components while keeping access authority explicit.

**Initial fit:** embedded or same-host host-memory pipelines. **Future:** shared-memory sensor providers and accelerator-resident perception data. It does not replace ROS 2/DDS, device drivers, control-loop scheduling or safety certification.

### Simulation and digital twins

Solvers, renderers, analytics and AI-assisted interpretation may inspect the same evolving scene, particle set, geometry or physical field. These components often run at different rates and need specific versions of simulation state.

Hyrx++ can represent snapshots and partitions as versioned objects, resolve the intended incarnation and coordinate access and reclamation.

**Why Hyrx++:** it provides a reusable resource contract between solver, renderer and analytics components without becoming another physics engine or scene graph.

**Initial fit:** same-process simulation snapshots. **Future:** GPU-resident state, multi-process rendering and distributed partitions.

### Partitioned simulation as an application use case

A large simulation may divide its world or computational domain into zones, each advanced by a worker. Those workers need to exchange boundary data, share selected snapshots with renderers or analytics, and manage the lifetime of the underlying resources.

This is a useful illustration of where Hyrx++'s general computational-object model could be applied. A simulation application could represent partition state, snapshots, field regions or boundary buffers as computational objects, then use the runtime's supported identity, access-authorisation, provider-access and lifecycle mechanisms to coordinate access to those resources.

The application—not Hyrx++—would define the partition topology, choose and schedule workers, decide which worker is authoritative for each zone, implement any ownership handover or stale-writer fencing, and determine the numerical meaning and freshness requirements of boundary data. Physics, solver progression, lockstep, rollback, convergence, load balancing and game-specific replication likewise remain domain-level responsibilities.

The pattern is relevant to multiplayer worlds, computational fluid dynamics, finite-element and particle systems, climate models, traffic simulation, digital twins and multi-agent environments. The commonality is the need to coordinate access to large, evolving computational resources; the simulation algorithms themselves differ substantially.

**Why Hyrx++:** it could spare an application from reinventing some of the generic object identity, access and resource-lifecycle machinery around its data. It does not automatically distribute a simulation, provide a partition scheduler, or implement distributed authority.

**Capability qualification:** this is an illustrative application direction, not a dedicated Hyrx++ subsystem, architecture commitment or roadmap item. Any integration is constrained by the generic runtime capabilities and providers actually implemented and validated.

### Edge and industrial computing

Machine vision, sensor gateways and local analytics often operate close to devices, where bandwidth, memory and connectivity are constrained. Several services may need access to the same local sensor or inspection data.

Hyrx++ can keep the object model consistent while a local provider keeps access close to the device. Explicit authority and ownership are useful when multiple applications share a gateway.

**Why Hyrx++:** it can standardise local object access and lifecycle without requiring every deployment to begin with a remote broker or central data service.

**Initial fit:** embedded single-device runtimes. **Future:** same-host shared memory and explicit network transfer providers. It does not imply offline replication or deterministic industrial control.

### Secure multi-tenant computational infrastructure

Shared compute platforms expose datasets, model weights, intermediate results and device resources to distinct teams or services. Knowing an object ID must not be sufficient to access it.

Hyrx++ separates logical identity, physical location and access identity. Descriptors are descriptive, not credentials. Relationship-based authorisation evaluates whether a principal may request an operation; scoped grants and sessions govern actual access.

**Why Hyrx++:** access authority becomes part of the runtime contract rather than a scattered convention implemented differently by each provider.

**Initial fit:** embedded operation within a defined host trust boundary. Federated authentication adapters and distributed trust boundaries remain future work. The current public session/write ingress is not a complete authentication boundary and must not be exposed as authenticated ingress to untrusted callers.

## Why not just use a broker?

A broker routes messages and manages message-delivery state. It does not inherently manage the lifetime of external memory referenced by those messages.

A consumer may acknowledge the message while still using the referenced tensor. A producer may publish a new object generation while an older reader remains active. A provider may need to wait for device operations to become quiescent before freeing memory.

HyrxMQ and Hyrx Core remain essential to the family. Hyrx++ adds the distinct computational-object contract; it does not compete with the broker.

## Why not just use shared memory?

Shared memory is one possible data-path provider, not the runtime itself. A shared-memory segment does not automatically provide logical object identity, schema, generation tracking, access grants, readiness, consumer accounting, revocation or safe reclamation.

Applications can build these mechanisms themselves, but then each integration must solve the same lifecycle and authority problems. Hyrx++ aims to make those semantics reusable while allowing providers to use native mapping and synchronisation mechanisms.

## The Hyrx family: complementary layers

<div class="grid-links">
  <a href="{{ '/hyrx-core/' | relative_url }}"><strong>Hyrx Core</strong><small>Foundational messaging engine and canonical message semantics. Carries coordination, references and lifecycle events.</small></a>
  <a href="{{ '/hyrxmq/' | relative_url }}"><strong>HyrxMQ</strong><small>RabbitMQ-compatible AMQP 0-9-1 broker built on Hyrx Core. Provides a familiar network-facing broker interface.</small></a>
  <div class="family-card"><strong>Hyrx++</strong><small>Computational object runtime. Coordinates identity, authority, provider access and resource lifecycle.</small></div>
  <a href="https://github.com/zharia/HyrxMQ"><strong>HyrxMQ++</strong><small>A specialised GPU-resident neural-network computational messaging direction, complementary to object lifecycle management.</small></a>
</div>

A representative AI pipeline could use the family as follows:

1. An application publishes an inference request through Hyrx Core or HyrxMQ.
2. The request references an input object managed by Hyrx++ rather than embedding a large tensor payload.
3. Hyrx++ resolves the object, checks its generation and evaluates the requesting principal's authority.
4. A provider establishes access to the supported representation.
5. The inference component produces a result object; its reference is published through Hyrx messaging.
6. Downstream consumers acquire and release their own access sessions.
7. Hyrx++ reclaims the backing resource only after lifecycle and provider-quiescence conditions permit it.

A future accelerator provider could enable native access to device-resident objects. HyrxMQ++ may serve specialised GPU-resident computational messaging workloads. Neither is a prerequisite for the initial embedded Hyrx++ runtime.

## A deliberate deployment progression

| Stage | Topology | Engineering objective | Position |
|---|---|---|---|
| 1 | Embedded, same process | Identity, descriptors, authority and host-memory lifecycle | Current foundation; 0.1 vertical slice in progress |
| 2 | Same host, multiple processes | Shared-memory mapping and cross-process lifecycle | Planned |
| 3 | Accelerator-aware | Device representation, IPC and synchronisation | Planned |
| 4 | Distributed | Explicit remote transfer/access, trust and failure semantics | Planned |
| 5 | Workload-specific optimisation | Evaluate RDMA/UCX or other providers against evidence | Exploratory |

Each stage must preserve the canonical object contract and pass provider conformance tests. This is how the architecture avoids becoming a marketing abstraction that silently changes its guarantees with each new transport.

## What is implemented—and what is not

Hyrx++ is in its product-foundation phase. The repository contains a compiler- and CI-exercised Mojo implementation of the initial embedded foundations: typed object and authority domains, local relationship-based authorisation, SQLite-backed assignment authority, durable assignment events/outbox, object registration persistence, host-memory read/write acquisition and a management CLI/TUI shell.

The first release target is an end-to-end embedded computational object runtime. Hyrx Core coordination integration, a fully trusted public ingress identity boundary, race-safe revocation/quiescence and a complete operator-facing runtime query surface remain outstanding.

Cross-process shared memory, CUDA/ROCm providers and remote network data paths are planned—not current capabilities. HyrxMQ is an optional messaging integration, not a deployment prerequisite for embedded operation. HyrxMQ++ is a separate specialised direction, not a dependency of the object runtime.

## Prove the value with the workload

The commercial proposition should be validated against a real application, not an abstract benchmark. Compare the current integration with an Hyrx++-based path and measure:

- bytes copied and number of copy operations;
- allocations, mappings and registration costs;
- acquisition latency and time-to-first-access;
- throughput and latency distributions;
- synchronisation overhead;
- provider setup, teardown and resource retention;
- fan-out and contention;
- recovery after consumer and provider failure.

Every result should name the hardware, software versions, configuration and workload. Hyrx++ should win because it measurably simplifies and improves a real system—not because the architecture diagram looks futuristic.

<div class="usecases-outro">
  <span>THE PRODUCT THESIS</span>
  <strong>Messages coordinate the work. Computational objects carry the data. Hyrx++ governs access and lifetime.</strong>
  <p>One coherent object contract. Multiple providers. A Hyrx family designed to work together.</p>
</div>
