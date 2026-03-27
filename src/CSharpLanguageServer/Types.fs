module CSharpLanguageServer.Types

open Ionide.LanguageServerProtocol
open Ionide.LanguageServerProtocol.Types
open Ionide.LanguageServerProtocol.JsonRpc
open Microsoft.Extensions.Logging

type ServerSettings =
    { SolutionPath: string option
      LogLevel: LogLevel
      ApplyFormattingOptions: bool
      UseMetadataUris: bool
      DebugMode: bool }

    member this.GetEffectiveFormattingOptions options =
        if this.ApplyFormattingOptions then Some options else None

    static member Default: ServerSettings =
        { SolutionPath = None
          LogLevel = LogLevel.Information
          ApplyFormattingOptions = false
          UseMetadataUris = false
          DebugMode = false }

type CSharpSectionConfiguration =
    { solution: string option
      applyFormattingOptions: bool option }

    static member Default =
        { solution = None
          applyFormattingOptions = None }

let applyCSharpSectionConfigurationOnSettings oldSettings csharpSectionConfig =
    { oldSettings with
        SolutionPath = csharpSectionConfig.solution |> Option.orElse oldSettings.SolutionPath
        ApplyFormattingOptions =
            csharpSectionConfig.applyFormattingOptions
            |> Option.defaultValue oldSettings.ApplyFormattingOptions }

type DidChangeConfigurationSettingsDto =
    { csharp: CSharpSectionConfiguration option }

type CSharpMetadataInformation =
    { ProjectName: string
      AssemblyName: string
      SymbolName: string
      Source: string }

type CSharpMetadataParams =
    { TextDocument: TextDocumentIdentifier }

type CSharpMetadataResponse = CSharpMetadataInformation

type MuffetSemanticSnapshotBulkOptions =
    { maxTargetsPerSite: int option
      deadlineMs: int option }

type MuffetSemanticSnapshotSitePos =
    { line: uint32
      character: uint32 }

type MuffetSemanticSnapshotRefSite =
    { line: uint32
      character: uint32
      endLine: uint32
      endCharacter: uint32 }

type MuffetSemanticSnapshotBulkLine =
    { requestId: int64
      uri: string
      projectRootPath: string
      lspVersion: int
      contentSource: string
      text: string option
      expectedSha256Hex: string option
      callSites: MuffetSemanticSnapshotSitePos array
      refSites: MuffetSemanticSnapshotRefSite array }

type MuffetSemanticSnapshotDefsAtPos =
    { line: int
      character: int
      defs: Location list
      defIdentities: MuffetSemanticSnapshotDefIdentity list }

and MuffetSemanticSnapshotDefIdentity =
    { fqn: string
      moniker: string option
      packageName: string option
      sourcePath: string option }

type MuffetSemanticSnapshotStats =
    { totalMs: int
      resolveMs: int
      returnedDefs: int
      truncated: bool }

type MuffetSemanticSnapshotResult =
    { stale: bool
      currentVersion: string
      defsByCallSite: MuffetSemanticSnapshotDefsAtPos array
      defsByRefSite: MuffetSemanticSnapshotDefsAtPos array
      stats: MuffetSemanticSnapshotStats }

type MuffetSemanticSnapshotBulkResponseLine =
    { requestId: int64
      uri: string
      result: MuffetSemanticSnapshotResult option
      error: string option }

type MuffetSemanticSnapshotBulkParams =
    { lines: MuffetSemanticSnapshotBulkLine array
      options: MuffetSemanticSnapshotBulkOptions option }

type MuffetSemanticSnapshotBulkResponse =
    { responses: MuffetSemanticSnapshotBulkResponseLine array }

[<Interface>]
type ICSharpLspServer =
    inherit ILspServer
    abstract CSharpMetadata: CSharpMetadataParams -> AsyncLspResult<CSharpMetadataResponse option>
    abstract MuffetSemanticSnapshotBulk: MuffetSemanticSnapshotBulkParams -> AsyncLspResult<MuffetSemanticSnapshotBulkResponse>

[<Interface>]
type ICSharpLspClient =
    inherit ILspClient
    // Use a ClientCapabilitiesDTO instead of ClientCapabilities to avoid Option.map & Option.bind?
    // But ClientCapabilities is a complex type, write it again will be a huge work.
    abstract member Capabilities: ClientCapabilities option with get, set

let csharpDocumentFilter: TextDocumentFilter =
    { Language = Some "csharp"
      Scheme = Some "file"
      Pattern = Some "**/*.cs" }

let razorCsharpDocumentFilter: TextDocumentFilter =
    { Language = Some "razor"
      Scheme = Some "file"
      Pattern = Some "**/*.cshtml" }

let defaultDocumentSelector: DocumentSelector = [| csharpDocumentFilter |> U2.C1 |]

let emptyClientCapabilities: ClientCapabilities =
    { Workspace = None
      TextDocument = None
      NotebookDocument = None
      Window = None
      General = None
      Experimental = None }
