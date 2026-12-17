public import SwiftCompilerPlugin
public import SwiftSyntax
import SwiftSyntaxBuilder
public import SwiftSyntaxMacros

/// Generates the `VirtualActor` conformance and, unless the actor declares its own, the
/// `spawn(on:id:)` boilerplate, which makes the actor the id it's asked for by:
///
/// - with `init(actorSystem:id:)`, it's given its id;
/// - with `init(actorSystem:)`, explicit or synthesized, it's made from its system alone;
/// - with initializers that all take more, it's made as its node was told when its plugin was
///   made (`VirtualActorMakers`).
///
/// `async`/`throws` on the matched initializer are mirrored in the generated call.
public struct VirtualActorMacro: MemberMacro, ExtensionMacro {
  /// How an actor is made, as its initializers say.
  private enum Making {
    case fromSystem
    case fromSystemAndID
    case asItsNodeWasTold
  }

  public static func expansion(
    of node: AttributeSyntax,
    providingMembersOf declaration: some DeclGroupSyntax,
    conformingTo protocols: [TypeSyntax],
    in context: some MacroExpansionContext
  ) throws -> [DeclSyntax] {
    guard let actor = declaration.as(ActorDeclSyntax.self) else { return [] }
    let members = actor.memberBlock.members.map(\.decl)

    // An actor with its own `spawn` keeps it — the macro only fills the gap.
    let hasSpawn = members.contains { decl in
      guard let function = decl.as(FunctionDeclSyntax.self) else { return false }
      return function.name.text == "spawn"
    }

    // How it's made: by the initializer that takes its system and its id, or its system alone,
    // matching its `async`/`throws`. An actor with no initializer of its own gets the synthesized
    // `init(actorSystem:)`. One whose initializers all take more is made as its node was told.
    let initializers = members.compactMap { $0.as(InitializerDeclSyntax.self) }
    var making: Making = initializers.isEmpty ? .fromSystem : .asItsNodeWasTold
    var tryKeyword = ""
    var awaitKeyword = ""
    for initializer in initializers {
      let labels = initializer.signature.parameterClause.parameters.map { $0.firstName.text }
      guard labels == ["actorSystem"] || labels == ["actorSystem", "id"] else { continue }
      making = labels == ["actorSystem"] ? .fromSystem : .fromSystemAndID
      if initializer.signature.effectSpecifiers?.asyncSpecifier != nil { awaitKeyword = "await " }
      if initializer.signature.effectSpecifiers?.throwsClause != nil { tryKeyword = "try " }
      break
    }

    var generated: [DeclSyntax] = []
    if !hasSpawn {
      let made: String =
        switch making {
        case .fromSystem: "\(tryKeyword)\(awaitKeyword)Self(actorSystem: actorSystem)"
        case .fromSystemAndID: "\(tryKeyword)\(awaitKeyword)Self(actorSystem: actorSystem, id: id)"
        case .asItsNodeWasTold: "try await actorSystem.virtualActors.make(Self.self, identifiedBy: id, on: actorSystem)"
        }
      generated.append(
        DeclSyntax(
          stringLiteral: """
            public static func spawn(
              on actorSystem: ClusterSystem,
              id: VirtualActorID
            ) async throws -> Self {
              return \(made)
            }
            """))
    }

    return generated
  }

  public static func expansion(
    of node: AttributeSyntax,
    attachedTo declaration: some DeclGroupSyntax,
    providingExtensionsOf type: some TypeSyntaxProtocol,
    conformingTo protocols: [TypeSyntax],
    in context: some MacroExpansionContext
  ) throws -> [ExtensionDeclSyntax] {
    let decl: DeclSyntax = "extension \(type.trimmed): VirtualActor {}"
    return [decl.cast(ExtensionDeclSyntax.self)]
  }
}

@main
struct VirtualActorsPlugin: CompilerPlugin {
  let providingMacros: [any Macro.Type] = [
    VirtualActorMacro.self
  ]
}
