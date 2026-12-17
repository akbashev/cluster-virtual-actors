import Distributed
public import DistributedCluster
public import Foundation

/// What a reference to a virtual actor carries in its ``ActorID``, so that any node can reach the
/// actor — activating it if needed — instead of one incarnation of it.
struct VirtualActorAddress: Codable, Sendable, Hashable {
  let id: VirtualActorID
  /// The actor's type, to activate it on any node.
  let actorType: String

  init<A: VirtualActor>(id: VirtualActorID, actorType: A.Type) throws {
    guard let actorType = _mangledTypeName(A.self) else {
      throw VirtualActorReferenceError.unnamedType
    }
    self.id = id
    self.actorType = actorType
  }

  /// The current instance's ID, activated through `router` if it isn't running.
  func instanceID(using router: VirtualNodeRouter) async throws -> ClusterSystem.ActorID {
    guard let actorType = _typeByName(self.actorType) as? any VirtualActor.Type else {
      throw VirtualActorReferenceError.unknownType
    }
    return try await Self.instanceID(of: actorType, identifiedBy: self.id, using: router)
  }

  private static func instanceID<A: VirtualActor>(
    of actorType: A.Type,
    identifiedBy id: VirtualActorID,
    using router: VirtualNodeRouter
  ) async throws -> ClusterSystem.ActorID {
    let actor: A = try await router.getActor(identifiedBy: id)
    return actor.id
  }
}

public enum VirtualActorReferenceError: Error, Codable, Sendable {
  /// The actor's type has no runtime name, e.g. because it's private.
  case unnamedType
  /// This node doesn't know the actor type of a reference it received.
  case unknownType
}

extension ActorMetadataKeys {
  /// Marks a reference to a virtual actor, made by ``ClusterVirtualActorsPlugin/getActor(identifiedBy:)``.
  var virtualActor: Key<VirtualActorAddress> { "$virtualActor" }
  /// Marks an instance of a virtual actor, with which one it is. It stays on the node it runs on.
  var virtualActorInstance: Key<VirtualActorID> { "$virtualActorInstance" }
}

extension ClusterSystem.ActorID {
  /// The virtual actor this is a reference to, or an instance of where it runs; `nil` for any other
  /// actor. References to the same virtual actor made on different nodes, or before and after a
  /// restart, and its instances, are different IDs: this is what they share.
  public var virtualActorID: VirtualActorID? {
    self.metadata.virtualActor?.id ?? self.metadata.virtualActorInstance
  }
}

/// Delivers a reference's calls to the virtual actor's current instance, activating it if needed.
///
/// The instance's location is cached. A call that finds the instance gone (a dead letter, so it
/// didn't run) asks for the location again and is retried once.
///
/// A call is the cluster's work, not any actor's: it runs concurrently, as DistributedCluster
/// declares its interceptors and forwarding.
struct VirtualActorInterceptor: RemoteCallInterceptor {
  let plugin: ClusterVirtualActorsPlugin
  let address: VirtualActorAddress

  @concurrent func interceptRemoteCall<Act, Err, Res>(
    on actor: Act,
    target: RemoteCallTarget,
    invocation: inout ClusterSystem.InvocationEncoder,
    throwing: Err.Type,
    returning: Res.Type
  ) async throws -> Res
  where Act: DistributedActor, Act.ID == ActorID, Err: Error, Res: Codable {
    let (system, location) = try await self.plugin.location(of: self.address)
    do {
      return try await system.forwardCall(
        to: location,
        as: Act.self,
        target: target,
        invocation: &invocation,
        throwing: throwing,
        returning: returning
      )
    } catch is DeadLetterError {
      await self.plugin.forget(self.address.id, at: location)
      let (system, location) = try await self.plugin.location(of: self.address)
      return try await system.forwardCall(
        to: location,
        as: Act.self,
        target: target,
        invocation: &invocation,
        throwing: throwing,
        returning: returning
      )
    }
  }

  @concurrent func interceptRemoteCallVoid<Act, Err>(
    on actor: Act,
    target: RemoteCallTarget,
    invocation: inout ClusterSystem.InvocationEncoder,
    throwing: Err.Type
  ) async throws
  where Act: DistributedActor, Act.ID == ActorID, Err: Error {
    let (system, location) = try await self.plugin.location(of: self.address)
    do {
      try await system.forwardCallVoid(to: location, as: Act.self, target: target, invocation: &invocation, throwing: throwing)
    } catch is DeadLetterError {
      await self.plugin.forget(self.address.id, at: location)
      let (system, location) = try await self.plugin.location(of: self.address)
      try await system.forwardCallVoid(to: location, as: Act.self, target: target, invocation: &invocation, throwing: throwing)
    }
  }
}
