import SwiftSyntax
import SwiftSyntaxBuilder
import SwiftSyntaxMacros
import SwiftSyntaxMacrosTestSupport
import Testing
import VirtualActorsMacros

struct VirtualActorsMacrosTests {

  private let testMacros: [String: any Macro.Type] = [
    "VirtualActor": VirtualActorMacro.self
  ]

  /// An actor whose initializer takes its system alone is made from it.
  @Test
  func anActorMadeFromItsSystem() throws {
    assertMacroExpansion(
      """
      @VirtualActor
      distributed actor Greeter {
        init(actorSystem: ClusterSystem) {
          self.actorSystem = actorSystem
        }
      }
      """,
      expandedSource: """
        distributed actor Greeter {
          init(actorSystem: ClusterSystem) {
            self.actorSystem = actorSystem
          }

            public static func spawn(
              on actorSystem: ClusterSystem,
              id: VirtualActorID
            ) async throws -> Self {
              return Self(actorSystem: actorSystem)
            }
        }

        extension Greeter: VirtualActor {
        }
        """,
      macros: testMacros
    )
  }

  /// An actor with no initializer of its own is made by the synthesized one.
  @Test
  func anActorWithNoInitializerOfItsOwn() throws {
    assertMacroExpansion(
      """
      @VirtualActor
      distributed actor Greeter {
        distributed func greet() -> String { "hello" }
      }
      """,
      expandedSource: """
        distributed actor Greeter {
          distributed func greet() -> String { "hello" }

            public static func spawn(
              on actorSystem: ClusterSystem,
              id: VirtualActorID
            ) async throws -> Self {
              return Self(actorSystem: actorSystem)
            }
        }

        extension Greeter: VirtualActor {
        }
        """,
      macros: testMacros
    )
  }

  /// An actor whose initializer takes its id is given the id it's asked for by, its `async` and `throws` matched.
  @Test
  func anActorGivenItsID() throws {
    assertMacroExpansion(
      """
      @VirtualActor
      distributed actor Greeter {
        init(actorSystem: ClusterSystem, id: VirtualActorID) async throws {
          self.actorSystem = actorSystem
        }
      }
      """,
      expandedSource: """
        distributed actor Greeter {
          init(actorSystem: ClusterSystem, id: VirtualActorID) async throws {
            self.actorSystem = actorSystem
          }

            public static func spawn(
              on actorSystem: ClusterSystem,
              id: VirtualActorID
            ) async throws -> Self {
              return try await Self(actorSystem: actorSystem, id: id)
            }
        }

        extension Greeter: VirtualActor {
        }
        """,
      macros: testMacros
    )
  }

  /// An actor whose initializers all take more than its system and its id is made as its node was told.
  @Test
  func anActorThatNeedsMoreIsMadeAsItsNodeWasTold() throws {
    assertMacroExpansion(
      """
      @VirtualActor
      distributed actor Greeter {
        init(actorSystem: ClusterSystem, id: VirtualActorID, greeting: String) {
          self.actorSystem = actorSystem
        }
      }
      """,
      expandedSource: """
        distributed actor Greeter {
          init(actorSystem: ClusterSystem, id: VirtualActorID, greeting: String) {
            self.actorSystem = actorSystem
          }

            public static func spawn(
              on actorSystem: ClusterSystem,
              id: VirtualActorID
            ) async throws -> Self {
              return try await actorSystem.virtualActors.make(Self.self, identifiedBy: id, on: actorSystem)
            }
        }

        extension Greeter: VirtualActor {
        }
        """,
      macros: testMacros
    )
  }

  /// An actor with its own `spawn` keeps it.
  @Test
  func anActorWithItsOwnSpawnKeepsIt() throws {
    assertMacroExpansion(
      """
      @VirtualActor
      distributed actor Greeter {
        init(actorSystem: ClusterSystem) {
          self.actorSystem = actorSystem
        }
        static func spawn(on actorSystem: ClusterSystem, id: VirtualActorID) async throws -> Greeter {
          Greeter(actorSystem: actorSystem)
        }
      }
      """,
      expandedSource: """
        distributed actor Greeter {
          init(actorSystem: ClusterSystem) {
            self.actorSystem = actorSystem
          }
          static func spawn(on actorSystem: ClusterSystem, id: VirtualActorID) async throws -> Greeter {
            Greeter(actorSystem: actorSystem)
          }
        }

        extension Greeter: VirtualActor {
        }
        """,
      macros: testMacros
    )
  }
}
