import Distributed
import DistributedCluster
import Testing

@testable import VirtualActors

struct PlacementTests {
  distributed actor Placed: VirtualActor {
    typealias ActorSystem = ClusterSystem

    static func spawn(on actorSystem: ClusterSystem, dependency: any Sendable & Codable) async throws -> Placed {
      Placed(actorSystem: actorSystem)
    }

    /// The node it runs on.
    distributed func node() -> Cluster.Node { self.actorSystem.cluster.node }
  }

  static func system(_ name: String, port: Int) async -> ClusterSystem {
    await ClusterSystem(name) {
      $0.bindPort = port
      $0.autoLeaderElection = .lowestReachable(minNumberOfMembers: 1)
      $0.plugins.install(plugin: ClusterSingletonPlugin())
      $0.plugins.install(plugin: ClusterVirtualActorsPlugin.configuring(&$0))
    }
  }

  /// With two nodes running virtual actors, each runs a share of them.
  @Test
  func twoNodes_eachRunAShareOfTheActors() async throws {
    let first = await Self.system("placement-first", port: 2748)
    let second = await Self.system("placement-second", port: 2749)
    defer {
      _ = try? first.shutdown()
      _ = try? second.shutdown()
    }
    let nodes = (await VirtualNode(actorSystem: first), await VirtualNode(actorSystem: second))
    first.cluster.join(endpoint: first.cluster.endpoint)
    second.cluster.join(endpoint: first.cluster.endpoint)
    try await first.cluster.waitFor(second.cluster.node, .up, within: .seconds(10))
    // Until the router has seen both nodes, it places on the one it knows.
    try await Task.sleep(for: .seconds(2))

    var counts: [Cluster.Node: Int] = [:]
    for index in 0..<60 {
      let placed: Placed = try await first.virtualActors.getActor(
        identifiedBy: VirtualActorID(rawValue: "placed-\(index)"),
        dependency: Never?.none
      )
      counts[try await placed.node(), default: 0] += 1
    }
    #expect(counts[first.cluster.node, default: 0] >= 10, "\(counts)")
    #expect(counts[second.cluster.node, default: 0] >= 10, "\(counts)")
    _ = nodes
  }
}
