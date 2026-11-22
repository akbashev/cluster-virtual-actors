import Distributed
import DistributedCluster
import Testing

@testable import VirtualActors

struct RouterReleaseTests {
  /// A router nothing refers to any more is gone, so another can take its place on the node.
  @Test
  func routerNothingRefersTo_isGone() async throws {
    let system = await ClusterSystem("router-release") {
      $0.bindPort = 2745
      $0.autoLeaderElection = .lowestReachable(minNumberOfMembers: 1)
      $0.plugins.install(plugin: ClusterSingletonPlugin())
    }
    defer { _ = try? system.shutdown() }
    let virtualNode = await VirtualNode(actorSystem: system)
    system.cluster.join(endpoint: system.cluster.endpoint)
    try await Task.sleep(for: .seconds(1))

    weak var released: VirtualNodeRouter?
    var nodesKnown = 0
    do {
      let router = await VirtualNodeRouter(actorSystem: system, replicationFactor: 10, idleTimeoutSettings: .default)
      try await Task.sleep(for: .milliseconds(500))
      nodesKnown = await router.whenLocal { await $0.knownNodes } ?? -1
      await router.whenLocal { await $0.passivateSingleton() }
      released = router
    }
    try await Task.sleep(for: .seconds(1))
    #expect(nodesKnown == 1)
    #expect(released == nil)
    _ = virtualNode
  }
}
