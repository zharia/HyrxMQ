import Hyrx.Core.Model

namespace Hyrx
namespace Core

inductive TopicSegment where
  | literal (value : String)
  | one
  | many
  deriving Repr, DecidableEq

inductive TopicMatch : List TopicSegment -> List String -> Prop where
  | empty : TopicMatch [] []
  | literal {value : String} {pattern : List TopicSegment} {key : List String} :
      TopicMatch pattern key ->
      TopicMatch (.literal value :: pattern) (value :: key)
  | one {value : String} {pattern : List TopicSegment} {key : List String} :
      TopicMatch pattern key ->
      TopicMatch (.one :: pattern) (value :: key)
  | manyZero {pattern : List TopicSegment} {key : List String} :
      TopicMatch pattern key ->
      TopicMatch (.many :: pattern) key
  | manyConsume {value : String} {pattern : List TopicSegment} {key : List String} :
      TopicMatch (.many :: pattern) key ->
      TopicMatch (.many :: pattern) (value :: key)

inductive ExchangeKind where
  | direct
  | topic
  | fanout
  | headers
  deriving Repr, DecidableEq

inductive HeaderMode where
  | all
  | any
  deriving Repr, DecidableEq

structure HeaderCondition where
  name : String
  value : String
  deriving Repr, DecidableEq

structure SemanticBinding where
  destination : String
  exchange : ExchangeKind
  routingKey : String
  topicPattern : List TopicSegment
  headerMode : HeaderMode
  headerConditions : List HeaderCondition
  deriving Repr, DecidableEq

def headerConditionMatches
    (headers : List (String × String)) (condition : HeaderCondition) : Prop :=
  (condition.name, condition.value) ∈ headers

def allHeadersMatch
    (headers : List (String × String))
    (conditions : List HeaderCondition) : Prop :=
  ∀ condition, condition ∈ conditions → headerConditionMatches headers condition

def anyHeaderMatches
    (headers : List (String × String))
    (conditions : List HeaderCondition) : Prop :=
  ∃ condition, condition ∈ conditions ∧ headerConditionMatches headers condition

inductive BindingMatches (message : Message) : SemanticBinding -> Prop where
  | direct {binding : SemanticBinding}
      (exchange_eq : binding.exchange = .direct)
      (key_eq : message.routingKey = binding.routingKey) :
      BindingMatches message binding
  | fanout {binding : SemanticBinding}
      (exchange_eq : binding.exchange = .fanout) :
      BindingMatches message binding
  | topic {binding : SemanticBinding}
      (exchange_eq : binding.exchange = .topic)
      (topic_match : TopicMatch binding.topicPattern (message.routingKey.splitOn ".")) :
      BindingMatches message binding
  | headersAll {binding : SemanticBinding}
      (exchange_eq : binding.exchange = .headers)
      (mode_eq : binding.headerMode = .all)
      (conditions_match : allHeadersMatch message.headers binding.headerConditions) :
      BindingMatches message binding
  | headersAny {binding : SemanticBinding}
      (exchange_eq : binding.exchange = .headers)
      (mode_eq : binding.headerMode = .any)
      (condition_matches : anyHeaderMatches message.headers binding.headerConditions) :
      BindingMatches message binding

def RoutesTo (message : Message) (destination : String)
    (bindings : List SemanticBinding) : Prop :=
  ∃ binding, binding ∈ bindings ∧ binding.destination = destination ∧
    BindingMatches message binding

structure RoutedEnvelope where
  destination : String
  message : Message
  deriving Repr, DecidableEq

def ValidRoutedEnvelope (message : Message) (bindings : List SemanticBinding)
    (envelope : RoutedEnvelope) : Prop :=
  envelope.message = message ∧ RoutesTo message envelope.destination bindings

theorem valid_route_preserves_message
    (message : Message) (bindings : List SemanticBinding)
    (envelope : RoutedEnvelope)
    (valid : ValidRoutedEnvelope message bindings envelope) :
    envelope.message = message := valid.1

theorem valid_route_preserves_message_id
    (message : Message) (bindings : List SemanticBinding)
    (envelope : RoutedEnvelope)
    (valid : ValidRoutedEnvelope message bindings envelope) :
    envelope.message.id = message.id := by
  rw [valid.1]

theorem direct_binding_matches_iff
    (message : Message) (binding : SemanticBinding)
    (exchange_eq : binding.exchange = .direct) :
    BindingMatches message binding ↔ message.routingKey = binding.routingKey := by
  constructor
  · intro matched
    cases matched with
    | direct _ key_eq => exact key_eq
    | fanout other => simp [exchange_eq] at other
    | topic other _ => simp [exchange_eq] at other
    | headersAll other _ _ => simp [exchange_eq] at other
    | headersAny other _ _ => simp [exchange_eq] at other
  · intro key_eq
    exact BindingMatches.direct exchange_eq key_eq

theorem topic_one_segment_example :
    TopicMatch [.literal "orders", .one, .literal "created"]
      ["orders", "v1", "created"] := by
  apply TopicMatch.literal
  apply TopicMatch.one
  apply TopicMatch.literal
  exact TopicMatch.empty

theorem topic_many_segments_example :
    TopicMatch [.literal "orders", .many]
      ["orders", "created", "v1"] := by
  apply TopicMatch.literal
  apply TopicMatch.manyConsume
  apply TopicMatch.manyConsume
  apply TopicMatch.manyZero
  exact TopicMatch.empty

theorem topic_many_zero_example :
    TopicMatch [.literal "orders", .many] ["orders"] := by
  apply TopicMatch.literal
  apply TopicMatch.manyZero
  exact TopicMatch.empty

end Core
end Hyrx
