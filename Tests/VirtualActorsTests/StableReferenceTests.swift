import Distributed
import DistributedCluster
import Testing

@testable import VirtualActors

struct StableReferenceTests {
  distributed actor Counter: VirtualActor {
    typealias ActorSystem = ClusterSystem

    struct None: Codable, Sendable {}

    private var count = 0

    init(actorSystem: ClusterSystem) {
      self.actorSystem = actorSystem
    }

    static func spawn(on actorSystem: ClusterSystem, dependency: any Sendable & Codable) async throws -> Counter {
      Counter(actorSystem: actorSystem)
    }

    distributed func increment() -> Count {
      self.count += 1
      return Count(value: self.count, handledBy: self.id)
    }

    /// Which virtual actor it is, as its own ID says.
    distributed func virtualID() -> VirtualActorID? {
      self.id.virtualActorID
    }
  }

  /// A count, and the incarnation that handled the call.
  struct Count: Codable, Sendable, Equatable {
    let value: Int
    let handledBy: ClusterSystem.ActorID
  }

  /// A plain actor on another node that keeps a reference and calls it later.
  distributed actor Keeper {
    typealias ActorSystem = ClusterSystem

    private var kept: Counter?

    init(actorSystem: ClusterSystem) {
      self.actorSystem = actorSystem
    }

    distributed func keep(_ counter: Counter) {
      self.kept = counter
    }

    distributed func increment() async throws -> Count {
      try await self.kept!.increment()
    }
  }

  @Test
  func referenceKeptOnAnotherNode_reachesTheActorAfterItIsDeactivated() async throws {
    let first = await ClusterSystem("stable-reference-first") {
      $0.bindPort = 2730
      $0.autoLeaderElection = .lowestReachable(minNumberOfMembers: 1)
      $0.plugins.install(plugin: ClusterSingletonPlugin())
      let plugin = ClusterVirtualActorsPlugin.configuring(&$0, replicationFactor: 10)
      $0.plugins.install(plugin: plugin)
    }
    let second = await ClusterSystem("stable-reference-second") {
      $0.bindPort = 2731
      $0.autoLeaderElection = .lowestReachable(minNumberOfMembers: 1)
      $0.plugins.install(plugin: ClusterSingletonPlugin())
      let plugin = ClusterVirtualActorsPlugin.configuring(&$0, replicationFactor: 10)
      $0.plugins.install(plugin: plugin)
    }
    defer {
      _ = try? first.shutdown()
      _ = try? second.shutdown()
    }
    let virtualNode = await VirtualNode(actorSystem: first)
    first.cluster.join(endpoint: first.cluster.endpoint)
    second.cluster.join(endpoint: first.cluster.endpoint)
    try await first.cluster.waitFor(second.cluster.node, .up, within: .seconds(10))

    let id = VirtualActorID(rawValue: "counter-1")
    let counter: Counter = try await first.virtualActors.getActor(identifiedBy: id, dependency: Counter.None())

    // The reference is sent to `second`, which keeps it and calls it from there.
    let keeper = Keeper(actorSystem: second)
    let remoteKeeper = try Keeper.resolve(id: keeper.id, using: first)
    try await remoteKeeper.keep(counter)
    let one = try await remoteKeeper.increment()
    let two = try await remoteKeeper.increment()
    #expect(one.value == 1)
    #expect(two.value == 2)
    #expect(two.handledBy == one.handledBy)
    let firstInstance = one.handledBy
    #expect(try await virtualNode.actorPlacements().map(\.actorID) == [firstInstance])

    // Deactivate the actor, holding it only weakly from here on.
    weak var deactivated: Counter?
    do {
      let instance: Counter = try await first.virtualActors.instance(identifiedBy: id, dependency: Counter.None())
      #expect(instance.id == firstInstance)
      #expect(try await first.virtualActors.deactivate(instance))
      deactivated = instance
    }
    // It's really gone: no node hosts it, and the instance is freed.
    #expect(try await virtualNode.actorPlacements().isEmpty)
    let deadline = ContinuousClock.now + .seconds(2)
    while deactivated != nil, ContinuousClock.now < deadline {
      try await Task.sleep(for: .milliseconds(50))
    }
    #expect(deactivated == nil)

    // The kept reference reaches a new instance: another ActorID, starting over.
    let three = try await remoteKeeper.increment()
    #expect(three.value == 1)
    #expect(three.handledBy != firstInstance)
    #expect(try await virtualNode.actorPlacements().map(\.actorID) == [three.handledBy])

    // A node hands out one reference per actor, and deactivating through it works too.
    let again: Counter = try await first.virtualActors.getActor(identifiedBy: id, dependency: Counter.None())
    #expect(again.id == counter.id)
    #expect(try await first.virtualActors.deactivate(again))
    #expect(try await virtualNode.actorPlacements().isEmpty)
    #expect(try await remoteKeeper.increment().value == 1)
  }

  /// A reference kept on one node, to an actor that ran on another: when that node is gone and a
  /// new one starts in its place, a call through the same reference activates the actor there.
  @Test
  func referenceKeptOnAnotherNode_reachesTheActorAfterItsNodeRestarts() async throws {
    func system(_ name: String, port: Int) async -> ClusterSystem {
      await ClusterSystem(name) {
        $0.bindPort = port
        $0.autoLeaderElection = .lowestReachable(minNumberOfMembers: 1)
        $0.plugins.install(plugin: ClusterSingletonPlugin())
        let plugin = ClusterVirtualActorsPlugin.configuring(&$0, replicationFactor: 10)
        $0.plugins.install(plugin: plugin)
      }
    }
    let keeping = await system("restart-keeping", port: 2736)
    var hosting = await system("restart-hosting", port: 2737)
    defer {
      _ = try? keeping.shutdown()
      _ = try? hosting.shutdown()
    }
    // Only the hosting node runs virtual actors.
    var virtualNode = await VirtualNode(actorSystem: hosting)
    keeping.cluster.join(endpoint: keeping.cluster.endpoint)
    hosting.cluster.join(endpoint: keeping.cluster.endpoint)
    try await keeping.cluster.waitFor(hosting.cluster.node, .up, within: .seconds(10))

    let counter: Counter = try await keeping.virtualActors.getActor(
      identifiedBy: VirtualActorID(rawValue: "counter-restarted"),
      dependency: Counter.None()
    )
    let before = try await counter.increment()
    #expect(before.value == 1)
    #expect(before.handledBy.node == hosting.cluster.node)

    try hosting.shutdown()
    try await hosting.terminated
    hosting = await system("restart-hosting-again", port: 2737)
    virtualNode = await VirtualNode(actorSystem: hosting)
    hosting.cluster.join(endpoint: keeping.cluster.endpoint)
    try await keeping.cluster.waitFor(hosting.cluster.node, .up, within: .seconds(20))

    // A new instance on the new node: the count was only in memory, so it starts over.
    let after = try await counter.increment()
    #expect(after.value == 1)
    #expect(after.handledBy.node == hosting.cluster.node)
    _ = virtualNode
  }

  /// Two nodes' references to one virtual actor are different IDs, which share its virtual ID; an
  /// actor that isn't virtual has none.
  @Test
  func referencesFromTwoNodes_shareTheVirtualActorID() async throws {
    let first = await ClusterSystem("virtual-id-first") {
      $0.bindPort = 2732
      $0.autoLeaderElection = .lowestReachable(minNumberOfMembers: 1)
      $0.plugins.install(plugin: ClusterSingletonPlugin())
      let plugin = ClusterVirtualActorsPlugin.configuring(&$0, replicationFactor: 10)
      $0.plugins.install(plugin: plugin)
    }
    let second = await ClusterSystem("virtual-id-second") {
      $0.bindPort = 2733
      $0.autoLeaderElection = .lowestReachable(minNumberOfMembers: 1)
      $0.plugins.install(plugin: ClusterSingletonPlugin())
      let plugin = ClusterVirtualActorsPlugin.configuring(&$0, replicationFactor: 10)
      $0.plugins.install(plugin: plugin)
    }
    defer {
      _ = try? first.shutdown()
      _ = try? second.shutdown()
    }
    let virtualNode = await VirtualNode(actorSystem: first)
    second.cluster.join(endpoint: first.cluster.endpoint)
    try await first.cluster.waitFor(second.cluster.node, .up, within: .seconds(10))

    let id = VirtualActorID(rawValue: "counter-2")
    let fromFirst: Counter = try await first.virtualActors.getActor(identifiedBy: id, dependency: Counter.None())
    let fromSecond: Counter = try await second.virtualActors.getActor(identifiedBy: id, dependency: Counter.None())
    #expect(fromFirst.id != fromSecond.id)
    #expect(fromFirst.id.virtualActorID == id)
    #expect(fromSecond.id.virtualActorID == id)
    // The actor itself says so too, on whichever node it runs.
    #expect(try await fromFirst.virtualID() == id)
    #expect(try await fromSecond.virtualID() == id)
    // Both reach the one actor.
    #expect(try await fromFirst.increment().value == 1)
    #expect(try await fromSecond.increment().value == 2)
    #expect(Keeper(actorSystem: second).id.virtualActorID == nil)
    _ = virtualNode
  }
}
