public import Distributed
public import DistributedCluster

/// Adds the ``VirtualActor`` conformance and generates the ``VirtualActor/spawn(on:id:)``
/// boilerplate (unless the actor declares its own `spawn`), which makes the actor the id it's
/// asked for by:
///
/// - With `init(actorSystem:id:)`, the actor is given its id: who it is, from its first line.
/// - With `init(actorSystem:)`, explicit or synthesized, it's made from its system alone.
/// - With initializers that all take more, it's made as its node was told when its plugin was
///   made (``VirtualActorMakers``): what an actor needs besides its id is its node's to give, not
///   a caller's.
///
/// `async`/`throws` initializers are matched by the generated call.
@attached(member, names: named(spawn))
@attached(extension, conformances: VirtualActor)
public macro VirtualActor() = #externalMacro(module: "VirtualActorsMacros", type: "VirtualActorMacro")

public protocol VirtualActor: DistributedActor, Codable where ActorSystem == ClusterSystem {
  /// Unfortunately due to (associated type error)[https://github.com/swiftlang/swift/issues/74769] we can't just make it associated type
  ///  associatedtype Dependency: VirtualActorDependency
  /// The actor `id`, made as it's first asked for, or asked for again once it's no longer in
  /// memory: `id` is who it is. What else it needs is its node's to give, as the node was told
  /// when its plugin was made (``VirtualActorMakers``).
  static func spawn(on actorSystem: ClusterSystem, id: VirtualActorID) async throws -> Self

  /// Asked by the node's idle sweep before it drops the registry's strong
  /// hold on the actor. The question runs *isolated on the actor*, serialized
  /// with its synchronous execution — it can never preempt running code.
  /// Note however that it CAN execute in the middle of a *suspending* async
  /// turn (actor reentrancy: a turn awaiting I/O frees the executor), so the
  /// decision must rest on the actor's own domain state — e.g. a "working"
  /// flag — not on the assumption that no turn is in flight. Answering `true`
  /// is also the actor's chance to clean up before deactivation (end streams,
  /// flush waiters).
  ///
  /// - Returns: `true` to accept deactivation — the registry downgrades its
  ///   hold and the instance is freed once no references remain; `false` to
  ///   stay warm — the idle clock is bumped and the question is asked again
  ///   only after a full new timeout.
  ///
  /// There is deliberately no "always running" flag: an actor that is never
  /// subject to the idle lifecycle simply answers `false` unconditionally
  /// (`func shouldDeactivate() async -> Bool { false }`). A static flag would
  /// invite flipping it at runtime — which is exactly the dynamic,
  /// domain-state decision this method exists for.
  func shouldDeactivate() async -> Bool

  /// Which nodes an actor of this type may run on: the type's, so every lookup of one actor
  /// asks the same, whoever makes it. A node says what it has with its tags
  /// (``VirtualNode/init(actorSystem:tags:)``).
  static var placement: Placement { get }
}

public enum VirtualActorError: Error, Codable, Sendable {
  /// An actor of this type needs more than its id to be made, and this node wasn't told how to
  /// make one.
  case notRegistered(type: String)
  /// The plugin isn't running: its system hasn't started it, or has stopped it.
  case notRunning
}

extension VirtualActor {
  /// The default answer: deactivate immediately. Plain actors keep the
  /// previous behavior — a pure clock-based sweep — and don't need to
  /// implement ``shouldDeactivate()`` themselves.
  public func shouldDeactivate() async -> Bool { true }

  /// Any node.
  public static var placement: Placement { .anywhere }

  /// Self-initiated, unconditional eviction from the virtual node registry:
  /// the node forgets this instance *without* asking ``shouldDeactivate()``.
  /// The instance itself is NOT stopped — in-flight work continues and ARC
  /// frees it once nothing references it; any in-memory state is lost. The
  /// next lookup by id spawns a fresh instance.
  nonisolated func resign() async throws {
    try await self.actorSystem.virtualActors.cleanActor(self)
  }
}
