import DistributedCluster
import Testing

@testable import VirtualActors

/// How the router picks a node for a placement, without a cluster.
struct PlacementRingsTests {
  struct Node: Routable {
    let address: Cluster.Node
  }

  static func node(_ port: Int) -> Node {
    Node(address: .init(endpoint: .init(host: "host", port: port), nid: .random()))
  }

  let mac = Self.node(1)
  let otherMac = Self.node(2)
  let linux = Self.node(3)

  func rings() -> PlacementRings<Node> {
    var rings = PlacementRings<Node>(virtualNodesCount: 50)
    rings.add(self.mac, tags: ["apple", "gpu"])
    rings.add(self.otherMac, tags: ["apple"])
    rings.add(self.linux, tags: [])
    return rings
  }

  func nodes(for placement: Placement, in rings: inout PlacementRings<Node>) -> Set<Node> {
    var chosen: Set<Node> = []
    for index in 0..<200 {
      if case .node(let node) = rings.node(for: "actor-\(index)", placement: placement) { chosen.insert(node) }
    }
    return chosen
  }

  @Test
  func anywhereUsesEveryNode() {
    var rings = self.rings()
    #expect(self.nodes(for: .anywhere, in: &rings) == [self.mac, self.otherMac, self.linux])
  }

  @Test
  func requiringATagUsesOnlyNodesWithIt() {
    var rings = self.rings()
    #expect(self.nodes(for: .require(["apple"]), in: &rings) == [self.mac, self.otherMac])
    #expect(self.nodes(for: .require(["apple", "gpu"]), in: &rings) == [self.mac])
  }

  @Test
  func requiringATagNoNodeHasFindsNone() {
    var rings = self.rings()
    guard case .noEligibleNode(let tags) = rings.node(for: "actor", placement: .require(["tpu"])) else {
      Issue.record("A tag no node has placed the actor somewhere.")
      return
    }
    #expect(tags == ["tpu"])
  }

  @Test
  func preferringATagFallsBackToAnyNodeWhenNoneHasIt() {
    var rings = self.rings()
    #expect(self.nodes(for: .prefer(["gpu"]), in: &rings) == [self.mac])
    #expect(self.nodes(for: .prefer(["tpu"]), in: &rings) == [self.mac, self.otherMac, self.linux])
  }

  @Test
  func requiringNoTagsIsAnywhere() {
    var rings = self.rings()
    for index in 0..<50 {
      let key = "actor-\(index)"
      guard case .node(let any) = rings.node(for: key, placement: .anywhere),
        case .node(let none) = rings.node(for: key, placement: .require([]))
      else {
        Issue.record("No node for \(key).")
        return
      }
      #expect(any == none)
    }
  }

  @Test
  func anActorGoesToTheSameNodeWhoeverAsks() {
    var first = self.rings()
    var second = self.rings()
    for index in 0..<50 {
      guard case .node(let a) = first.node(for: "actor-\(index)", placement: .require(["apple"])),
        case .node(let b) = second.node(for: "actor-\(index)", placement: .require(["apple"]))
      else {
        Issue.record("No node for actor-\(index).")
        return
      }
      #expect(a == b)
    }
  }

  @Test
  func nodesJoiningAndLeavingUpdateTheRingsAlreadyMade() {
    var rings = self.rings()
    // The ring for `apple` is made now, before the nodes change.
    #expect(self.nodes(for: .require(["apple"]), in: &rings) == [self.mac, self.otherMac])
    let newMac = Self.node(4)
    rings.add(newMac, tags: ["apple"])
    rings.remove(self.mac)
    #expect(self.nodes(for: .require(["apple"]), in: &rings) == [self.otherMac, newMac])
    #expect(self.nodes(for: .require(["gpu"]), in: &rings).isEmpty)
  }

  @Test
  func withoutNodesThereAreNone() {
    var rings = PlacementRings<Node>(virtualNodesCount: 10)
    guard case .noNodes = rings.node(for: "actor", placement: .require(["apple"])) else {
      Issue.record("An empty cluster placed the actor somewhere.")
      return
    }
  }
}
