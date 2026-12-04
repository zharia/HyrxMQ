---
layout: page
title: Architecture
description: One semantic messaging core, several execution boundaries, and a broker product assembled only where the deployment requires it.
eyebrow: SYSTEM DESIGN / 01
permalink: /architecture/
---

<div class="architecture-intro">
  <p class="architecture-summary">Hyrx is organised around a strict separation: <strong>messaging semantics belong to the core; transports and protocols are replaceable boundaries.</strong> The same operation should retain its meaning whether it is invoked in-process, across a local socket, or through an AMQP client.</p>
  <div class="architecture-meta">
    <span><i></i> SEMANTIC CORE</span>
    <span>PROTOCOL-INDEPENDENT</span>
    <span>EMBEDDED-FIRST</span>
  </div>
</div>

## The system at a glance

<div class="architecture-map" role="img" aria-label="Hyrx Core provides canonical messaging semantics. Applications can use it embedded, through local IPC, or through a Hyrx-native network transport. Protocol adapters translate external protocols such as AMQP into core operations. HyrxMQ assembles the broker product with persistence, security, management and operations.">
  <div class="architecture-map-head">
    <span class="architecture-index">01 / EXECUTION MODEL</span>
    <span class="architecture-map-caption">DEPENDENCY FLOWS TOWARD THE CORE</span>
  </div>
  <div class="architecture-core">
    <div class="architecture-node-label">FOUNDATION · LAYER 0</div>
    <div class="architecture-node-title">Hyrx Core</div>
    <p>Canonical messages · endpoints · routing · queues · consumers · delivery · acknowledgement · lifecycle</p>
    <div class="architecture-core-foot"><span>SEMANTICS</span><span>NO BROKER REQUIRED</span><span>NO NETWORK REQUIRED</span></div>
  </div>
  <div class="architecture-connectors" aria-hidden="true"><span></span><span></span><span></span></div>
  <div class="architecture-boundaries">
    <div class="architecture-boundary">
      <span class="architecture-node-label">LAYER 1</span>
      <strong>Embedded</strong>
      <small>Direct API</small>
      <em>Same process</em>
    </div>
    <div class="architecture-boundary">
      <span class="architecture-node-label">LAYER 2</span>
      <strong>Local IPC</strong>
      <small>Unix-domain sockets</small>
      <em>Process boundary</em>
    </div>
    <div class="architecture-boundary">
      <span class="architecture-node-label">LAYER 3</span>
      <strong>Hyrx Network</strong>
      <small>Native transport · TCP initially</small>
      <em>Network boundary</em>
    </div>
  </div>
  <div class="architecture-adapter">
    <div><span class="architecture-node-label">LAYER 4 · INTEROPERABILITY</span><strong>Protocol adapters</strong><small>External wire protocols translated into canonical Hyrx operations</small></div>
    <div class="architecture-protocols"><span>AMQP 0-9-1</span><span>Other adapters</span></div>
  </div>
  <div class="architecture-product">
    <div class="architecture-product-main"><span class="architecture-node-label">LAYER 5 · PRODUCT ASSEMBLY</span><strong>HyrxMQ</strong><small>Standalone broker built on Hyrx</small></div>
    <div class="architecture-product-capabilities"><span>Persistence</span><span>Security</span><span>Management</span><span>Operations</span><span>Listeners</span></div>
  </div>
  <div class="architecture-map-foot"><span>CORE → EXECUTION → ADAPTER → PRODUCT</span><span>CONCEPTUAL DEPENDENCY MAP · NOT A DEPLOYMENT TOPOLOGY</span></div>
</div>

## Architectural layers

Each layer adds a boundary or product capability; it must not redefine the semantics established below it.

<div class="architecture-layer-list">
  <div><b>00</b><section><strong>Hyrx Core</strong><p>Canonical message model, endpoints, routing, queues, consumers, delivery, acknowledgement, backpressure and lifecycle.</p></section><span class="layer-tag">FOUNDATION</span></div>
  <div><b>01</b><section><strong>Hyrx Embedded</strong><p>Direct API for applications embedding Hyrx in the same process.</p></section><span class="layer-tag">IN-PROCESS</span></div>
  <div><b>02</b><section><strong>Hyrx Local</strong><p>Local inter-process communication, initially Unix-domain sockets.</p></section><span class="layer-tag">LOCAL IPC</span></div>
  <div><b>03</b><section><strong>Hyrx Network</strong><p>Hyrx-native network transport, initially TCP.</p></section><span class="layer-tag">NETWORK</span></div>
  <div><b>04</b><section><strong>Protocol adapters</strong><p>Translation between external wire protocols and canonical Hyrx operations.</p></section><span class="layer-tag">INTEROPERABILITY</span></div>
  <div><b>05</b><section><strong>HyrxMQ</strong><p>Product assembly: listeners, AMQP, persistence, security, management and operational facilities.</p></section><span class="layer-tag">BROKER PRODUCT</span></div>
</div>

## Protocol boundary

<div class="architecture-flow">
  <div class="architecture-flow-side"><span>EXTERNAL CLIENT</span><strong>AMQP frame</strong><small>Wire-level representation</small></div>
  <div class="architecture-flow-arrow" aria-hidden="true">→</div>
  <div class="architecture-flow-middle"><span>ADAPTER</span><strong>Decode &amp; translate</strong><small>Protocol operation → canonical operation</small></div>
  <div class="architecture-flow-arrow" aria-hidden="true">→</div>
  <div class="architecture-flow-side architecture-flow-core"><span>HYRX CORE</span><strong>Route &amp; deliver</strong><small>Canonical message semantics</small></div>
</div>

An AMQP frame is decoded at the protocol edge. Its operation is translated into a canonical Hyrx operation, processed by the core, and encoded again for delivery. A direct Hyrx producer bypasses the protocol adapter entirely.

**AMQP is an interoperability adapter, not the internal canonical message representation.** This distinction prevents wire-protocol constraints from becoming accidental constraints on embedded Hyrx applications.

## Data plane and control plane

<div class="architecture-planes">
  <section class="architecture-plane">
    <div class="architecture-plane-head"><span>01</span><strong>Data plane</strong><small>HOT PATH</small></div>
    <p>Operations that move messages and determine delivery.</p>
    <ul><li>Publish and route</li><li>Enqueue and dequeue</li><li>Deliver and acknowledge</li><li>Backpressure and flow control</li></ul>
  </section>
  <section class="architecture-plane architecture-control">
    <div class="architecture-plane-head"><span>02</span><strong>Control plane</strong><small>MANAGEMENT PATH</small></div>
    <p>Operations that configure, observe and administer the system.</p>
    <ul><li>Topology and configuration</li><li>Users and permissions</li><li>Diagnostics and metrics</li><li>Lifecycle and operations</li></ul>
  </section>
</div>

The control plane must not impose unnecessary work on the hot message path. Administrative changes may affect data-plane state, but their execution and resource costs should remain explicit.

## Architectural invariants

- **Dependency direction:** HyrxMQ may depend on Hyrx; Hyrx must not depend on HyrxMQ.
- **Canonical representation:** AMQP frames are not the canonical internal message representation.
- **Optional transport:** TCP is not mandatory for embedded Hyrx.
- **Optional broker:** HyrxMQ is not required for embedded use.
- **Domain separation:** simulation concepts do not belong in the messaging substrate.
- **Semantic preservation:** optimisation must not change message semantics.

<div class="architecture-reference-links">
  <a href="https://github.com/zharia/HyrxMQ/blob/main/docs/ARCHITECTURE.md"><strong>Architecture specification</strong><span>Canonical engineering document ↗</span></a>
  <a href="https://github.com/zharia/HyrxMQ/blob/main/docs/ARCHITECTURE_INVARIANTS.md"><strong>Architecture invariants</strong><span>Constraints and dependency rules ↗</span></a>
  <a href="https://github.com/zharia/HyrxMQ/tree/main/docs/decisions"><strong>Architecture decisions</strong><span>Decision records and rationale ↗</span></a>
</div>
