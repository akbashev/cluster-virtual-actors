public import DistributedCluster

/// How a node makes each actor type that needs more than its id, such as its database: told once,
/// as the node's plugin is made, so it's known before anything is asked for and never changes.
///
/// An actor is asked for by its id alone, by anyone and at any time, and whoever asks may be the
/// one whose call has it made. So what an actor needs besides its id isn't a caller's to give: it's
/// its node's. What differs from one actor to the next is in its id, or in what it keeps.
public struct VirtualActorMakers: Sendable {
  var makers: [String: @Sendable (ClusterSystem, VirtualActorID) async throws -> any VirtualActor] = [:]

  /// An actor of `type` is made by `make`, given the node's system and the id it's asked for by.
  public mutating func register<A: VirtualActor>(
    _ type: A.Type = A.self,
    _ make: @escaping @Sendable (ClusterSystem, VirtualActorID) async throws -> A
  ) {
    self.makers[String(reflecting: type)] = make
  }
}
