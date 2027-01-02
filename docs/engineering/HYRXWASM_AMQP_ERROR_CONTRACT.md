# HyrxWASM AMQP Error Contract

**Programme:** PI-HW-AMQP-001  
**Baseline:** AMQP 0-9-1, 13 November 2008  
**Applies to:** embedded semantic API and remote WebSocket AMQP client

## Error object and scope

The JavaScript semantic API exposes `AMQPError` with stable fields: `replyCode`, `replyText`, `classId`, `methodId` and `scope` (`channel` or `connection`).

An embedded channel-level protocol error closes only the affected channel. Other channels on the logical connection remain usable. A connection-level error prevents new channel creation and invalidates the logical connection. A host-language `TypeError` or `RangeError` raised while validating a caller's JavaScript value is not an AMQP channel exception and does not close the channel.

The remote WebSocket client preserves reply code, text and failing class/method identifiers received in broker `channel.close` and `connection.close` methods. It does not silently retry a rejected method or reinterpret a broker error as success.

## Method error mapping

| Operation | Reply code | Trigger | Scope |
|---|---:|---|---|
| `exchange.declare` | 403 | Attempt to declare the default exchange | Channel |
| `exchange.declare` | 404 | Missing passive exchange or missing alternate exchange | Channel |
| `exchange.declare` | 406 | Inequivalent redeclaration or alternate-exchange cycle | Channel |
| `exchange.declare` | 506 | Engine allocation/declaration failure | Channel |
| `exchange.declare` | 540 | Unsupported exchange type or unsupported declaration argument | Channel |
| `exchange.bind` | 404 | Missing source/destination exchange | Channel |
| `exchange.bind` | 406 | Binding would create a routing cycle | Channel |
| `exchange.bind` / `exchange.unbind` | 502 | Invalid or empty exchange-name arguments | Channel |
| `exchange.bind` / `exchange.unbind` | 540 | Unsupported non-empty binding arguments | Channel |
| `exchange.delete` | 403 | Attempt to delete a predeclared exchange | Channel |
| `exchange.delete` | 404 | Exchange does not exist | Channel |
| `exchange.delete` | 406 | `if-unused` is set and bindings remain | Channel |
| `queue.declare` | 502 | Invalid queue-name value | Channel |
| `queue.declare` | 404 | Passive declaration of a missing queue | Channel |
| `queue.declare` | 406 | Inequivalent redeclaration | Channel |
| `queue.declare` | 506 | Queue allocation/declaration failure | Channel |
| `queue.declare` | 540 | Non-empty queue declaration arguments outside the embedded profile | Channel |
| `queue.bind` / `queue.unbind` | 403 | Explicit binding/unbinding to the default exchange | Channel |
| `queue.bind` / `queue.unbind` | 404 | Missing queue, exchange or binding | Channel |
| `queue.bind` | 406 | Invalid headers-exchange `x-match` value | Channel |
| `queue.bind` / `queue.unbind` | 540 | Arguments unsupported for the selected exchange/profile | Channel |
| `queue.purge` / `queue.delete` | 404 | Queue does not exist | Channel |
| `queue.delete` | 406 | `if-unused` or `if-empty` precondition is violated | Channel |
| `basic.qos` | 406 | Prefetch size/count is outside the AMQP field range | Channel |
| `basic.consume` | 404 | Queue does not exist | Channel |
| `basic.consume` | 405 | Incompatible exclusive consumer/queue ownership | Channel |
| `basic.consume` | 506 | Consumer allocation/registration failure | Channel |
| `basic.consume` | 540 | Embedded `no-local` or non-empty consumer arguments | Channel |
| `basic.cancel` | 404 | Consumer tag is unknown | Channel |
| `basic.publish` | 403 | Client publishes directly to an internal exchange | Channel |
| `basic.publish` | 404 | Target exchange does not exist | Channel |
| `basic.publish` | 502 | Invalid mandatory/immediate option types | Channel |
| `basic.publish` | 506 | Atomic routing cannot reserve destination capacity | Channel |
| `basic.publish` | 540 | Deprecated `immediate` flag is requested | Channel |
| Mandatory unroutable `basic.publish` | 312 | `basic.return` is produced; this is a return, not a channel close | Message return |
| `basic.get` | 404 | Queue does not exist | Channel |
| `basic.get` | 506 | Temporary consumer allocation fails | Channel |
| `basic.get` / delivery decode | 541 | Stored content-header/body-size invariant is violated | Channel |
| `basic.ack` | 406 | Delivery tag is not outstanding on the channel or settlement fails | Channel |
| `basic.reject` / `basic.nack` / `basic.recover` | 502 | Requeue flag is not boolean | Channel |
| `basic.reject` / `basic.nack` / `basic.recover` | 406 | Delivery tag is unknown or settlement/requeue fails | Channel |
| Embedded `tx.select` / `tx.commit` / `tx.rollback` | 540 | Atomic embedded transactions are outside this profile | Channel |
| Operation on a closed connection | 320 | Connection has been closed | Connection |

The table describes the embedded profile's generated errors. A remote broker may return additional AMQP 0-9-1 reply codes; those are surfaced without remapping.

## Reply-code vocabulary

| Code | Name | Contract |
|---:|---|---|
| 311 | CONTENT_TOO_LARGE | Content exceeds the negotiated/profile limit |
| 312 | NO_ROUTE | Mandatory publish return; not a channel exception |
| 313 | NO_CONSUMERS | Broker extension return/reply |
| 320 | CONNECTION_FORCED | Connection-level termination |
| 402 | INVALID_PATH | Invalid virtual-host/path |
| 403 | ACCESS_REFUSED | Operation is not permitted |
| 404 | NOT_FOUND | Required entity or consumer does not exist |
| 405 | RESOURCE_LOCKED | Resource is owned or locked incompatibly |
| 406 | PRECONDITION_FAILED | Declaration, delivery or operation precondition failed |
| 501 | FRAME_ERROR | Invalid frame structure |
| 502 | SYNTAX_ERROR | Invalid method field or API option shape |
| 503 | COMMAND_INVALID | Method invalid in current protocol state |
| 504 | CHANNEL_ERROR | Operation attempted on a closed/invalid channel |
| 505 | UNEXPECTED_FRAME | Frame invalid for current protocol state |
| 506 | RESOURCE_ERROR | Allocation or resource reservation failed |
| 530 | NOT_ALLOWED | Operation is disallowed by the active profile |
| 540 | NOT_IMPLEMENTED | Valid protocol feature excluded from the active profile |
| 541 | INTERNAL_ERROR | Internal invariant or state corruption |

## Error-precedence and closure rules

1. Validate method syntax and field ranges before mutating topology or publishing content.
2. Validate resource existence/ownership before performing destructive operations.
3. Check declaration equivalence before returning an existing resource.
4. For queue deletion, check `if-unused` and `if-empty` against active consumers and ready/in-flight messages before deleting.
5. A channel-scoped AMQP error closes the offending embedded channel; other channels remain available.
6. A connection-scoped error invalidates the connection. It is not downgraded to a channel error.
7. A mandatory return is delivered as message content and does not close the channel.
8. Unsupported profile features fail explicitly with 540; they are not silently approximated.

## Qualification

The error contract is exercised by `src/hyrx_wasm/tests/amqp_embedded.test.mjs` (reply code, scope, class/method identity, channel isolation and local-value validation), `amqp_websocket_client.test.mjs` (broker-initiated channel close, connection close and asynchronous method dispatch), and the live WSS integration workflow.
