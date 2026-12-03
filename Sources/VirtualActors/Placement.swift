/// Something a node has that an actor may need, such as `apple` or `gpu`: named by the host, which
/// gives each node its tags when it starts.
public struct NodeTag: RawRepresentable, Hashable, Codable, Sendable, ExpressibleByStringLiteral, CustomStringConvertible {
  public let rawValue: String

  public init(rawValue: String) {
    self.rawValue = rawValue
  }

  public init(stringLiteral value: String) {
    self.rawValue = value
  }

  public var description: String { self.rawValue }
}

/// Which nodes an actor type may run on.
///
/// It's the type's, not a caller's: every lookup of an actor asks the same, so two callers can never
/// place one actor on two nodes.
public enum Placement: Hashable, Codable, Sendable {
  /// Any node.
  case anywhere
  /// Only nodes with every one of these tags. With none, there's nowhere to run it, and getting it
  /// throws.
  case require(Set<NodeTag>)
  /// Nodes with every one of these tags while there are any, any node otherwise.
  case prefer(Set<NodeTag>)
}

/// Where an actor goes: a node, or why there's none.
enum Selection<Node> {
  case node(Node)
  /// No node runs virtual actors.
  case noNodes
  /// Nodes run virtual actors, but none has these tags.
  case noEligibleNode(Set<NodeTag>)
}

/// The nodes that run virtual actors, with their tags, hashed for each placement: an actor's
/// identity picks the same node among the ones its placement allows, whoever asks.
///
/// A ring for a set of tags is made the first time it's asked for, and kept up to date as nodes
/// come and go.
struct PlacementRings<Node: Routable> {
  private let virtualNodesCount: UInt64
  private(set) var all: HashRing<Node>
  private var tags: [Node: Set<NodeTag>] = [:]
  /// A ring for each set of tags asked for, holding the nodes that have all of them.
  private var tagged: [Set<NodeTag>: HashRing<Node>] = [:]

  init(virtualNodesCount: UInt64) {
    self.virtualNodesCount = virtualNodesCount
    self.all = HashRing(virtualNodesCount: virtualNodesCount)
  }

  var nodes: Set<Node> { self.all.nodes }

  mutating func add(_ node: Node, tags: Set<NodeTag>) {
    self.all.addNode(node)
    self.tags[node] = tags
    for required in self.tagged.keys where required.isSubset(of: tags) {
      self.tagged[required]?.addNode(node)
    }
  }

  mutating func remove(_ node: Node) {
    self.all.removeNode(node)
    self.tags[node] = nil
    for required in self.tagged.keys {
      self.tagged[required]?.removeNode(node)
    }
  }

  /// The node `key` goes to among the ones `placement` allows.
  mutating func node(for key: String, placement: Placement) -> Selection<Node> {
    switch placement {
    case .anywhere, .require([]), .prefer([]):
      return self.all.getNode(for: key).map(Selection.node) ?? .noNodes
    case .require(let required):
      guard !self.all.nodes.isEmpty else { return .noNodes }
      return self.ring(for: required).getNode(for: key).map(Selection.node) ?? .noEligibleNode(required)
    case .prefer(let preferred):
      if let node = self.ring(for: preferred).getNode(for: key) { return .node(node) }
      return self.all.getNode(for: key).map(Selection.node) ?? .noNodes
    }
  }

  private mutating func ring(for required: Set<NodeTag>) -> HashRing<Node> {
    if let ring = self.tagged[required] { return ring }
    var ring = HashRing<Node>(virtualNodesCount: self.virtualNodesCount)
    for (node, tags) in self.tags where required.isSubset(of: tags) {
      ring.addNode(node)
    }
    self.tagged[required] = ring
    return ring
  }
}
