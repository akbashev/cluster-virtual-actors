import Distributed
import DistributedCluster
import Testing

@testable import VirtualActors

/// An actor is made for an id, and is told it as it's made: an initializer that takes `id` has
/// who it is from its first line. What it needs besides is its node's to give.
struct ActorIDAtInitTests {
  @VirtualActor
  distributed actor Named {
    typealias ActorSystem = ClusterSystem

    /// Who it was made as.
    private let madeAs: VirtualActorID

    init(actorSystem: ClusterSystem, id: VirtualActorID) {
      self.actorSystem = actorSystem
      self.madeAs = id
    }

    distributed func name() -> VirtualActorID { self.madeAs }
  }

  @VirtualActor
  distributed actor NamedWithPrefix {
    typealias ActorSystem = ClusterSystem

    private let label: String

    init(actorSystem: ClusterSystem, id: VirtualActorID, prefix: String) async throws {
      self.actorSystem = actorSystem
      self.label = prefix + id.rawValue
    }

    distributed func said() -> String { self.label }
  }

  @Test
  func anActorIsToldItsIDAsItsMade() async throws {
    let system = await ClusterSystem("id-at-init") {
      $0.bindPort = 2741
      $0.autoLeaderElection = .lowestReachable(minNumberOfMembers: 1)
      $0.plugins.install(plugin: ClusterSingletonPlugin())
      // One kind needs more than its id: this node is told how to make it, once.
      let plugin = ClusterVirtualActorsPlugin.configuring(&$0, replicationFactor: 10) { actors in
        actors.register(NamedWithPrefix.self) { actorSystem, id in
          try await NamedWithPrefix(actorSystem: actorSystem, id: id, prefix: "hello, ")
        }
      }
      $0.plugins.install(plugin: plugin)
    }
    defer { _ = try? system.shutdown() }
    let virtualNode = await VirtualNode(actorSystem: system)

    let ann = VirtualActorID(rawValue: "ann")
    let bob = VirtualActorID(rawValue: "bob")
    // Needing nothing but its id, it's asked for by its id alone.
    let first: Named = try await system.virtualActors.getActor(identifiedBy: ann)
    let second: Named = try await system.virtualActors.getActor(identifiedBy: bob)
    #expect(try await first.name() == ann)
    #expect(try await second.name() == bob)

    let cat = VirtualActorID(rawValue: "cat")
    let both: NamedWithPrefix = try await system.virtualActors.getActor(identifiedBy: cat)
    #expect(try await both.said() == "hello, cat")
    _ = virtualNode
  }
}

extension ActorIDAtInitTests {
  /// Asked for by its id alone from another node too: nothing but its id travels.
  @Test
  func anActorNeedingOnlyItsIDIsAskedForFromAnotherNode() async throws {
    func system(_ name: String, port: Int) async -> ClusterSystem {
      await ClusterSystem(name) {
        $0.bindPort = port
        $0.autoLeaderElection = .lowestReachable(minNumberOfMembers: 1)
        $0.plugins.install(plugin: ClusterSingletonPlugin())
        let plugin = ClusterVirtualActorsPlugin.configuring(&$0, replicationFactor: 10)
        $0.plugins.install(plugin: plugin)
      }
    }
    let first = await system("id-only-first", port: 2742)
    let second = await system("id-only-second", port: 2743)
    defer {
      _ = try? first.shutdown()
      _ = try? second.shutdown()
    }
    let virtualNode = await VirtualNode(actorSystem: first)
    second.cluster.join(endpoint: first.cluster.endpoint)
    try await first.cluster.waitFor(second.cluster.node, .up, within: .seconds(10))

    let dan = VirtualActorID(rawValue: "dan")
    let fromSecond: Named = try await second.virtualActors.getActor(identifiedBy: dan)
    #expect(try await fromSecond.name() == dan)
    _ = virtualNode
  }
}
