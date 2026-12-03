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

  distributed actor OnApple: VirtualActor {
    typealias ActorSystem = ClusterSystem
    static var placement: Placement { .require(["apple"]) }

    static func spawn(on actorSystem: ClusterSystem, dependency: any Sendable & Codable) async throws -> OnApple {
      OnApple(actorSystem: actorSystem)
    }

    distributed func node() -> Cluster.Node { self.actorSystem.cluster.node }
  }

  distributed actor OnGPU: VirtualActor {
    typealias ActorSystem = ClusterSystem
    static var placement: Placement { .require(["gpu"]) }

    static func spawn(on actorSystem: ClusterSystem, dependency: any Sendable & Codable) async throws -> OnGPU {
      OnGPU(actorSystem: actorSystem)
    }

    distributed func ping() {}
  }

  /// An actor that requires a tag runs only on the node that has it; one that needs nothing still
  /// runs on both; one that requires a tag no node has isn't made.
  @Test
  func actorsRequiringATag_runOnlyOnNodesWithIt() async throws {
    let mac = await Self.system("placement-mac", port: 2770)
    let linux = await Self.system("placement-linux", port: 2771)
    defer {
      _ = try? mac.shutdown()
      _ = try? linux.shutdown()
    }
    let nodes = (await VirtualNode(actorSystem: mac, tags: ["apple"]), await VirtualNode(actorSystem: linux))
    mac.cluster.join(endpoint: mac.cluster.endpoint)
    linux.cluster.join(endpoint: mac.cluster.endpoint)
    try await mac.cluster.waitFor(linux.cluster.node, .up, within: .seconds(10))
    try await Task.sleep(for: .seconds(2))

    var onApple: Set<Cluster.Node> = []
    var anywhere: [Cluster.Node: Int] = [:]
    for index in 0..<40 {
      // Asked from the Linux node: where the caller is doesn't matter.
      let apple: OnApple = try await linux.virtualActors.getActor(
        identifiedBy: VirtualActorID(rawValue: "on-apple-\(index)"),
        dependency: Never?.none
      )
      onApple.insert(try await apple.node())
      let placed: Placed = try await linux.virtualActors.getActor(
        identifiedBy: VirtualActorID(rawValue: "anywhere-\(index)"),
        dependency: Never?.none
      )
      anywhere[try await placed.node(), default: 0] += 1
    }
    #expect(onApple == [mac.cluster.node])
    #expect(anywhere[mac.cluster.node, default: 0] >= 5, "\(anywhere)")
    #expect(anywhere[linux.cluster.node, default: 0] >= 5, "\(anywhere)")

    // A reference is made without the actor; the first call activates it, and there's nowhere to.
    let gpu: OnGPU = try await mac.virtualActors.getActor(
      identifiedBy: VirtualActorID(rawValue: "on-gpu"),
      dependency: Never?.none
    )
    do {
      try await gpu.ping()
      Issue.record("An actor requiring a tag no node has was activated.")
    } catch {
      #expect(String(describing: error).contains("noEligibleNode"), "\(error)")
    }
    _ = nodes
  }
}
