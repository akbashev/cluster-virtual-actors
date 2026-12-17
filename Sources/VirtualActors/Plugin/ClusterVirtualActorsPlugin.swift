import Distributed
@preconcurrency import DistributedCluster

typealias DefaultDistributedActorSystem = ClusterSystem

/// Cluster system plugin to get an actor by some id
public actor ClusterVirtualActorsPlugin {

  private var actorSystem: ClusterSystem!
  private var router: VirtualNodeRouter!
  private let replicationFactor: UInt64
  private let idleTimeoutSettings: VirtualNode.IdleTimeoutSettings
  /// How this node makes the actor types that need more than their id: told once, as it's made.
  private let makers: VirtualActorMakers

  /// The actor identified by `id`, made if it isn't running: its id is all that's needed to ask
  /// for it, whoever asks and whenever.
  public func getActor<A: VirtualActor>(identifiedBy id: VirtualActorID) async throws -> A where A: Codable {
    try await self.router.getActor(identifiedBy: id)
  }

  /// An actor of `type` that needs more than its id, made as this node was told to make one:
  /// refused when it wasn't told.
  public nonisolated func make<A: VirtualActor>(
    _ type: A.Type, identifiedBy id: VirtualActorID, on actorSystem: ClusterSystem
  ) async throws -> A {
    guard let make = self.makers.makers[String(reflecting: type)],
      let actor = try await make(actorSystem, id) as? A
    else {
      throw VirtualActorError.notRegistered(type: String(reflecting: type))
    }
    return actor
  }

  /// Evict an actor from the registry unconditionally, without asking
  /// `shouldDeactivate()`. The instance is not stopped — in-flight work
  /// continues and ARC frees it once nothing references it; the next lookup
  /// by id spawns a fresh instance. Internal on purpose: evicting a live
  /// actor from the outside duplicates it (the registry forgets while the
  /// instance keeps running). Used by the library's own bookkeeping — the
  /// resign hook fires only after the instance is actually gone — and by
  /// actor self-eviction (``VirtualActor/resign()``). External callers
  /// should use ``deactivate(_:)``, which asks first.
  func cleanActor(_ actor: any VirtualActor) async throws {
    try await self.cleanActor(identifiedBy: actor.id)
  }

  /// The consensual counterpart of ``cleanActor(_:)``: asks the actor — on
  /// its own executor, via `shouldDeactivate()` — and evicts it only on an
  /// affirmative answer. The immediate, final version of the idle sweep:
  /// eviction is full removal, not a downgrade, and any in-memory state is
  /// lost. Returns `false` if the actor refused.
  @discardableResult
  public func deactivate(_ actor: any VirtualActor) async throws -> Bool {
    try await self.router.deactivateActor(identifiedBy: actor.id)
  }

  /// A plugin to install:
  /// ```swift
  /// ClusterVirtualActorsPlugin { actors in
  ///   actors.register(Room.self) { actorSystem, id in
  ///     try await Room(actorSystem: actorSystem, id: id, database: database)
  ///   }
  /// }
  /// ```
  ///
  /// - Parameter registering: How this node makes each actor type that needs more than its id. An
  ///   actor whose initializer takes only its system, or its system and its id, isn't registered.
  public init(
    replicationFactor: UInt64 = 100,
    idleTimeoutSettings: VirtualNode.IdleTimeoutSettings = .default,
    registering: (inout VirtualActorMakers) -> Void = { _ in }
  ) {
    self.replicationFactor = replicationFactor
    self.idleTimeoutSettings = idleTimeoutSettings
    var makers = VirtualActorMakers()
    registering(&makers)
    self.makers = makers
  }

  private func cleanActor(identifiedBy id: ClusterSystem.ActorID) async throws {
    try await self.router.cleanActor(identifiedBy: id)
  }

}

extension ClusterVirtualActorsPlugin: ActorLifecyclePlugin {

  static let pluginKey: Key = "$clusterVirtualActors"

  public nonisolated var key: Key {
    Self.pluginKey
  }

  public func start(_ system: ClusterSystem) async throws {
    self.actorSystem = system
    self.router = try await system.singleton.host(name: "virtual_actor_node_router") {
      [replicationFactor, idleTimeoutSettings] actorSystem in
      await VirtualNodeRouter(
        actorSystem: actorSystem,
        replicationFactor: replicationFactor,
        idleTimeoutSettings: idleTimeoutSettings
      )
    }
  }

  public func stop(_ system: ClusterSystem) async {
    self.actorSystem = nil
    self.router = nil
  }

  nonisolated public func onActorReady<Act: DistributedActor>(_ actor: Act) where Act.ID == ClusterSystem.ActorID {
    // no-op
  }

  nonisolated public func onResignID(_ id: ClusterSystem.ActorID) {
    Task { [weak self] in
      await self?.cleanAfterResign(id)
    }
  }

  /// Runs isolated on the plugin actor so `stop()` cannot nil `router`
  /// between the check and the use (shutdown race).
  private func cleanAfterResign(_ id: ClusterSystem.ActorID) async {
    guard let router = self.router else { return }
    try? await router.cleanActor(identifiedBy: id)
  }
}

extension ClusterSystem {

  public var virtualActors: ClusterVirtualActorsPlugin {
    let key = ClusterVirtualActorsPlugin.pluginKey
    guard let actorPlugin = self.settings.plugins[key] else {
      fatalError("No plugin found for key: [\(key)], installed plugins: \(self.settings.plugins)")
    }
    return actorPlugin
  }
}
