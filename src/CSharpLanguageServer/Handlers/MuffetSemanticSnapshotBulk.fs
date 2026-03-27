namespace CSharpLanguageServer.Handlers

open System
open System.Diagnostics
open System.IO
open System.Security.Cryptography
open System.Text

open Microsoft.CodeAnalysis
open Microsoft.CodeAnalysis.FindSymbols
open Microsoft.CodeAnalysis.Text
open Microsoft.Extensions.Logging

open Ionide.LanguageServerProtocol.JsonRpc
open Ionide.LanguageServerProtocol.Types

open CSharpLanguageServer.Logging
open CSharpLanguageServer.Lsp.Workspace
open CSharpLanguageServer.Roslyn.Conversions
open CSharpLanguageServer.Roslyn.Solution
open CSharpLanguageServer.State
open CSharpLanguageServer.State.ServerState
open CSharpLanguageServer.Types

[<RequireQualifiedAccess>]
module MuffetSemanticSnapshotBulk =
    let private logger = Logging.getLoggerByName "MuffetSemanticSnapshotBulk"

    type private BulkContentSource =
        | Text
        | Disk

    let private locationSortKey (l: Location) =
        (l.Uri,
         int l.Range.Start.Line,
         int l.Range.Start.Character,
         int l.Range.End.Line,
         int l.Range.End.Character)

    let private normalizeLocations (maxTargetsPerSite: int) (ls: Location list) : Location list =
        ls
        |> List.filter (fun l -> l.Uri.StartsWith("file://", StringComparison.Ordinal))
        |> List.sortBy locationSortKey
        |> List.distinctBy locationSortKey
        |> fun xs ->
            if xs.Length > maxTargetsPerSite then
                xs |> List.take maxTargetsPerSite
            else
                xs

    let private defIdentitySortKey (i: MuffetSemanticSnapshotDefIdentity) =
        (i.fqn, i.packageName, i.moniker, i.sourcePath)

    let private normalizeDefIdentities
        (maxTargetsPerSite: int)
        (ids: MuffetSemanticSnapshotDefIdentity list)
        : MuffetSemanticSnapshotDefIdentity list =
        ids
        |> List.sortBy defIdentitySortKey
        |> List.distinctBy defIdentitySortKey
        |> fun xs ->
            if xs.Length > maxTargetsPerSite then
                xs |> List.take maxTargetsPerSite
            else
                xs

    let private symbolToDefIdentity (requestCt: System.Threading.CancellationToken) (symbol: ISymbol) : MuffetSemanticSnapshotDefIdentity option =
        let asmName =
            match symbol.ContainingAssembly |> Option.ofObj with
            | None -> None
            | Some asm ->
                let n = asm.Identity.Name
                if String.IsNullOrWhiteSpace(n) then None else Some n

        let symbolId =
            let docId = DocumentationCommentId.CreateDeclarationId(symbol)
            if String.IsNullOrWhiteSpace(docId) then
                let display = symbol.ToDisplayString(SymbolDisplayFormat.FullyQualifiedFormat)
                $"{symbol.Kind}:{display}"
            else
                docId

        match asmName with
        | None -> None
        | Some asm when String.IsNullOrWhiteSpace(symbolId) -> None
        | Some asm ->
            let sourcePath =
                symbol.Locations
                |> Seq.choose (fun location ->
                    if location.IsInSource then
                        match location.SourceTree |> Option.ofObj with
                        | None -> None
                        | Some sourceTree ->
                            let filePath = sourceTree.FilePath
                            if String.IsNullOrWhiteSpace(filePath) then None else Some(Path.GetFullPath(filePath))
                    else
                        None)
                |> Seq.sort
                |> Seq.tryHead

            Some
                { fqn = $"cs:///assembly/{asm}:{symbolId}"
                  moniker = None
                  packageName = None
                  sourcePath = sourcePath }

    let private tryUriToFilePath (uri: string) : Result<string, string> =
        try
            let u = Uri(uri)
            if u.Scheme <> "file" then
                Error $"uri must use file scheme (uri='{uri}')"
            else
                Ok u.LocalPath
        with ex ->
            Error $"invalid uri '{uri}': {ex.Message}"

    let private ensureUnderProjectRoot (projectRootPath: string) (filePath: string) : Result<unit, string> =
        try
            let root = Path.GetFullPath(projectRootPath).TrimEnd(Path.DirectorySeparatorChar, Path.AltDirectorySeparatorChar)
            let file = Path.GetFullPath(filePath)
            let rootWithSep = root + string Path.DirectorySeparatorChar
            let rootWithAltSep = root + string Path.AltDirectorySeparatorChar

            if file = root
               || file.StartsWith(rootWithSep, StringComparison.Ordinal)
               || file.StartsWith(rootWithAltSep, StringComparison.Ordinal) then
                Ok()
            else
                Error $"uri path is not under projectRootPath (projectRootPath='{root}', uriPath='{file}')"
        with ex ->
            Error $"failed to validate projectRootPath: {ex.Message}"

    let private isUnderProjectRoot (projectRootPath: string) (filePath: string) : bool =
        match ensureUnderProjectRoot projectRootPath filePath with
        | Ok () -> true
        | Error _ -> false

    let private tryWorkspaceLocation (projectRootPath: string) (location: Location) : Location option =
        match tryUriToFilePath location.Uri with
        | Error _ -> None
        | Ok filePath ->
            if isUnderProjectRoot projectRootPath filePath then
                Some location
            else
                None

    let private externalizeIdentitySourcePath
        (projectRootPath: string)
        (identityOpt: MuffetSemanticSnapshotDefIdentity option)
        : MuffetSemanticSnapshotDefIdentity option =
        identityOpt
        |> Option.bind (fun identity ->
            match identity.sourcePath with
            | Some filePath ->
                let fullPath = Path.GetFullPath(filePath)
                if isUnderProjectRoot projectRootPath fullPath then
                    None
                else
                    Some { identity with sourcePath = Some fullPath }
            | None -> Some identity)

    let private parseContentSource (value: string) : Result<BulkContentSource, string> =
        if String.IsNullOrWhiteSpace(value) then
            Error "contentSource is required"
        else
            match value.Trim() with
            | "text" -> Ok BulkContentSource.Text
            | "disk" -> Ok BulkContentSource.Disk
            | _ -> Error "contentSource must be 'text' or 'disk'"

    let private validateExpectedSha256Hex (value: string) : Result<string, string> =
        if String.IsNullOrWhiteSpace(value) then
            Error "expectedSha256Hex is required"
        elif value.Length <> 64 then
            Error "expectedSha256Hex must be a 64-character lowercase hex string"
        elif
            value
            |> Seq.exists (fun c ->
                not ((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')))
        then
            Error "expectedSha256Hex must be lowercase hex"
        else
            Ok value

    let private sha256HexLower (bytes: byte[]) : string =
        SHA256.HashData(bytes)
        |> Convert.ToHexString
        |> _.ToLowerInvariant()

    let private readUtf8Text (bytes: byte[]) : Result<string, string> =
        try
            let utf8 = UTF8Encoding(false, true)
            Ok(utf8.GetString(bytes))
        with ex ->
            Error $"disk content is not valid UTF-8: {ex.Message}"

    let private diskTextWithHashValidation (filePath: string) (expectedSha256Hex: string) : Result<string, string> =
        try
            let bytes = File.ReadAllBytes(filePath)
            let actual = sha256HexLower bytes
            if actual <> expectedSha256Hex then
                Error
                    $"disk content hash mismatch for '{filePath}': expected {expectedSha256Hex}, got {actual}"
            else
                readUtf8Text bytes
        with ex ->
            Error $"failed reading disk content '{filePath}': {ex.Message}"

    let private applyFullTextIfNeeded
        (context: ServerRequestContext)
        (workspace: LspWorkspace)
        (uri: string)
        (version: int)
        (text: string)
        : Async<Result<LspWorkspace, string>> =
        async {
            match workspaceDocumentVersion workspace uri with
            | Some prev when prev > version && version > 0 -> return Error $"stale version: current={prev}, requested={version}"
            | _ ->
                let wfOpt = workspaceFolder workspace uri

                match wfOpt with
                | None -> return Error $"no workspace folder matches uri '{uri}'"
                | Some wf ->
                    match wf.Solution with
                    | None -> return Error $"workspace folder solution not loaded for '{wf.Uri}'"
                    | Some sol ->
                        let wf2, docAndDocType = workspaceDocumentDetails workspace AnyDocument uri

                        match wf2, docAndDocType with
                        | Some wf2, Some(doc, docType) ->
                            match docType with
                            | UserDocument ->
                                let updatedDoc = SourceText.From(text) |> doc.WithText
                                let updatedWf = { wf2 with Solution = Some updatedDoc.Project.Solution }
                                let updatedWorkspace =
                                    updatedWf
                                    |> workspaceWithFolder workspace
                                    |> fun w ->
                                        { w with
                                            OpenDocs =
                                                w.OpenDocs
                                                |> Map.add uri { Version = version; Touched = DateTime.Now } }

                                context.Emit(DocumentOpened(uri, version, DateTime.Now))
                                context.Emit(WorkspaceFolderChange updatedWf)
                                return Ok updatedWorkspace
                            | _ -> return Error $"bulk apply refused for non-user document uri '{uri}'"
                        | Some wf2, None ->
                            let docFilePathMaybe = uri |> workspaceFolderUriToPath wf2

                            match docFilePathMaybe with
                            | None -> return Error $"failed to map uri to path (uri='{uri}')"
                            | Some docFilePath ->
                                let! newDocMaybe = solutionTryAddDocument docFilePath text sol

                                match newDocMaybe with
                                | None ->
                                    return Error $"no parent project resolved to add file to workspace (file='{docFilePath}')"
                                | Some newDoc ->
                                    let updatedWf = { wf2 with Solution = Some newDoc.Project.Solution }
                                    let updatedWorkspace =
                                        updatedWf
                                        |> workspaceWithFolder workspace
                                        |> fun w ->
                                            { w with
                                                OpenDocs =
                                                    w.OpenDocs
                                                    |> Map.add uri { Version = version; Touched = DateTime.Now } }

                                    context.Emit(DocumentOpened(uri, version, DateTime.Now))
                                    context.Emit(WorkspaceFolderChange updatedWf)
                                    return Ok updatedWorkspace
                        | _, _ -> return Error $"failed to resolve document for uri '{uri}'"
        }

    let private hasActiveFileState (workspace: LspWorkspace) (uri: string) : bool =
        match workspaceDocument workspace AnyDocument uri with
        | Some _, Some _ -> true
        | _ -> false

    let private emptyResultFor
        (currentVersion: string)
        (stale: bool)
        (callSites: MuffetSemanticSnapshotSitePos array)
        (refSites: MuffetSemanticSnapshotRefSite array)
        =
        { stale = stale
          currentVersion = currentVersion
          defsByCallSite =
            callSites
            |> Array.map (fun s ->
                { line = int s.line
                  character = int s.character
                  defs = []
                  defIdentities = [] })
          defsByRefSite =
            refSites
            |> Array.map (fun s ->
                { line = int s.line
                  character = int s.character
                  defs = []
                  defIdentities = [] })
          stats =
            { totalMs = 0
              resolveMs = 0
              returnedDefs = 0
              truncated = false } }

    let private responseResult
        (requestId: int64)
        (uri: string)
        (result: MuffetSemanticSnapshotResult)
        : MuffetSemanticSnapshotBulkResponseLine =
        { requestId = requestId
          uri = uri
          result = Some result
          error = None }

    let private responseError
        (requestId: int64)
        (uri: string)
        (error: string)
        : MuffetSemanticSnapshotBulkResponseLine =
        { requestId = requestId
          uri = uri
          result = None
          error = Some error }

    let private lineCurrentVersionString (version: int option) : string =
        version |> Option.map (fun v -> $"lsp:{v}") |> Option.defaultValue "lsp:0"

    let private errorForAllLines
        (lines: MuffetSemanticSnapshotBulkLine array)
        (error: string)
        : MuffetSemanticSnapshotBulkResponseLine array =
        lines
        |> Array.map (fun line -> responseError line.requestId line.uri error)

    let private contentToApply
        (line: MuffetSemanticSnapshotBulkLine)
        (filePath: string)
        (source: BulkContentSource)
        : Result<string, string> =
        match source with
        | BulkContentSource.Text ->
            match line.text with
            | Some text -> Ok text
            | None -> Error "contentSource=text requires text when apply is needed"
        | BulkContentSource.Disk ->
            match line.expectedSha256Hex with
            | None -> Error "contentSource=disk requires expectedSha256Hex when apply is needed"
            | Some expected ->
                match validateExpectedSha256Hex expected with
                | Error e -> Error e
                | Ok valid -> diskTextWithHashValidation filePath valid

    let handle
        (context: ServerRequestContext)
        (p: CSharpLanguageServer.Types.MuffetSemanticSnapshotBulkParams)
        : AsyncLspResult<CSharpLanguageServer.Types.MuffetSemanticSnapshotBulkResponse> =
        async {
            let started = Stopwatch.StartNew()

            let maxTargetsPerSite =
                p.options
                |> Option.bind _.maxTargetsPerSite
                |> Option.defaultValue 8

            let deadlineMs =
                p.options
                |> Option.bind _.deadlineMs
                |> Option.defaultValue 50

            if maxTargetsPerSite <= 0 then
                return LspResult.success { responses = errorForAllLines p.lines "options.maxTargetsPerSite must be > 0" }
            elif deadlineMs <= 0 then
                return LspResult.success { responses = errorForAllLines p.lines "options.deadlineMs must be > 0" }
            else
                let effectiveSettings =
                    { context.State.Settings with UseMetadataUris = false }

                let mutable localWorkspace = context.Workspace
                let responses = ResizeArray<MuffetSemanticSnapshotBulkResponseLine>(p.lines.Length)

                for line in p.lines do
                    let perLineStarted = Stopwatch.StartNew()

                    let staleResponse currentVersion =
                        let staleResult =
                            { emptyResultFor currentVersion true line.callSites line.refSites with
                                stats =
                                    { totalMs = int perLineStarted.ElapsedMilliseconds
                                      resolveMs = 0
                                      returnedDefs = 0
                                      truncated = false } }

                        responseResult line.requestId line.uri staleResult

                    let fail (err: string) = responseError line.requestId line.uri err

                    let addResult (result: MuffetSemanticSnapshotResult) =
                        responses.Add(responseResult line.requestId line.uri result)

                    match parseContentSource line.contentSource with
                    | Error err ->
                        responses.Add(fail err)
                    | Ok contentSource ->
                        match tryUriToFilePath line.uri with
                        | Error err ->
                            responses.Add(fail err)
                        | Ok filePath ->
                            match ensureUnderProjectRoot line.projectRootPath filePath with
                            | Error err ->
                                responses.Add(fail err)
                            | Ok () ->
                                let prevVersion = workspaceDocumentVersion localWorkspace line.uri

                                if line.lspVersion > 0 && prevVersion |> Option.exists (fun prev -> prev > line.lspVersion) then
                                    responses.Add(staleResponse (lineCurrentVersionString prevVersion))
                                else
                                    let alreadyApplied =
                                        line.lspVersion > 0
                                        && prevVersion |> Option.exists (fun prev -> prev = line.lspVersion)

                                    let activeState = hasActiveFileState localWorkspace line.uri
                                    let needApply = (not alreadyApplied) || (not activeState)

                                    if needApply then
                                        match contentToApply line filePath contentSource with
                                        | Error err ->
                                            responses.Add(fail err)
                                        | Ok textToApply ->
                                            let! applyResult =
                                                applyFullTextIfNeeded
                                                    context
                                                    localWorkspace
                                                    line.uri
                                                    line.lspVersion
                                                    textToApply

                                            match applyResult with
                                            | Error err ->
                                                responses.Add(fail err)
                                            | Ok updatedWorkspace ->
                                                localWorkspace <- updatedWorkspace

                                                if line.callSites.Length = 0 && line.refSites.Length = 0 then
                                                    addResult (emptyResultFor (lineCurrentVersionString (Some line.lspVersion)) false line.callSites line.refSites)
                                                else
                                                    let resolveStarted = Stopwatch.StartNew()
                                                    let mutable returnedDefs = 0
                                                    let mutable truncated = false
                                                    let! requestCt = Async.CancellationToken

                                                    let wfForUri, docForUri = workspaceDocument localWorkspace AnyDocument line.uri

                                                    match wfForUri, docForUri with
                                                    | None, _ ->
                                                        responses.Add(fail $"no workspace folder matches uri '{line.uri}'")
                                                    | Some _, None ->
                                                        responses.Add(fail $"document not found in workspace solution (uri='{line.uri}')")
                                                    | Some wf, Some doc ->
                                                        try
                                                            let! _ = doc.GetSemanticModelAsync(requestCt) |> Async.AwaitTask
                                                            ()
                                                        with _ ->
                                                            ()

                                                        let! sourceText: SourceText = doc.GetTextAsync(requestCt) |> Async.AwaitTask
                                                        let! syntaxRoot: SyntaxNode = doc.GetSyntaxRootAsync(requestCt) |> Async.AwaitTask
                                                        let! semanticModel: SemanticModel = doc.GetSemanticModelAsync(requestCt) |> Async.AwaitTask

                                                        let clampPosition (p: int) =
                                                            if sourceText.Length <= 0 then
                                                                0
                                                            elif p < 0 then
                                                                0
                                                            elif p >= sourceText.Length then
                                                                sourceText.Length - 1
                                                            else
                                                                p

                                                        let tryResolveSymbolAt (pos: Position) : Async<ISymbol option> =
                                                            async {
                                                                let position =
                                                                    Position.toRoslynPosition sourceText.Lines pos
                                                                    |> clampPosition

                                                                let fromSemanticModel () =
                                                                    match syntaxRoot |> Option.ofObj with
                                                                    | None -> None
                                                                    | Some root ->
                                                                        let token = root.FindToken(position, findInsideTrivia = true)

                                                                        match token.Parent |> Option.ofObj with
                                                                        | None -> None
                                                                        | Some node ->
                                                                            let symbolInfo = semanticModel.GetSymbolInfo(node)
                                                                            match symbolInfo.Symbol |> Option.ofObj with
                                                                            | None ->
                                                                                if symbolInfo.CandidateSymbols.Length > 0 then
                                                                                    Some symbolInfo.CandidateSymbols[0]
                                                                                else
                                                                                    semanticModel.GetDeclaredSymbol(node) |> Option.ofObj
                                                                            | Some symbol -> Some symbol

                                                                match fromSemanticModel () with
                                                                | Some symbol -> return Some symbol
                                                                | None ->
                                                                    let! symbol =
                                                                        SymbolFinder.FindSymbolAtPositionAsync(doc, position, requestCt)
                                                                        |> Async.AwaitTask

                                                                    return symbol |> Option.ofObj
                                                            }

                                                        let resolveDefsAtPos
                                                            (pos: Position)
                                                            : Async<Result<Location list * MuffetSemanticSnapshotDefIdentity list, string>> =
                                                            async {
                                                                match! tryResolveSymbolAt pos with
                                                                | None -> return Ok([], [])
                                                                | Some symbol ->
                                                                    let identities =
                                                                        symbolToDefIdentity requestCt symbol
                                                                        |> externalizeIdentitySourcePath line.projectRootPath
                                                                        |> Option.toList
                                                                    let! locations, updatedWf =
                                                                        workspaceFolderSymbolLocations wf effectiveSettings symbol doc.Project

                                                                    localWorkspace <- updatedWf |> workspaceWithFolder localWorkspace
                                                                    let workspaceLocations =
                                                                        locations
                                                                        |> List.choose (tryWorkspaceLocation line.projectRootPath)
                                                                    return Ok(workspaceLocations, identities)
                                                            }

                                                        let defsByCallSite =
                                                            line.callSites
                                                            |> Array.map (fun s ->
                                                                { line = int s.line
                                                                  character = int s.character
                                                                  defs = []
                                                                  defIdentities = [] })

                                                        let defsByRefSite =
                                                            line.refSites
                                                            |> Array.map (fun s ->
                                                                { line = int s.line
                                                                  character = int s.character
                                                                  defs = []
                                                                  defIdentities = [] })

                                                        let inline deadlineExceeded () =
                                                            resolveStarted.ElapsedMilliseconds >= int64 deadlineMs

                                                        let resolveSites
                                                            (sites: 'a array)
                                                            (mkPos: 'a -> Position)
                                                            (setResolved: int -> Location list -> MuffetSemanticSnapshotDefIdentity list -> unit)
                                                            =
                                                            let rec go idx =
                                                                async {
                                                                    if idx >= sites.Length then
                                                                        return Ok()
                                                                    elif deadlineExceeded () && idx > 0 then
                                                                        truncated <- true
                                                                        return Ok()
                                                                    else
                                                                        let pos = mkPos sites[idx]
                                                                        match! resolveDefsAtPos pos with
                                                                        | Error err -> return Error err
                                                                        | Ok(locations, identities) ->
                                                                            let normalized = normalizeLocations maxTargetsPerSite locations
                                                                            let normalizedIdentities =
                                                                                normalizeDefIdentities maxTargetsPerSite identities
                                                                            returnedDefs <- returnedDefs + normalized.Length
                                                                            setResolved idx normalized normalizedIdentities

                                                                            if deadlineExceeded () then
                                                                                truncated <- true

                                                                            return! go (idx + 1)
                                                                }

                                                            go 0

                                                        let setCallDefs idx defs identities =
                                                            defsByCallSite[idx] <-
                                                                { defsByCallSite[idx] with
                                                                    defs = defs
                                                                    defIdentities = identities }

                                                        let setRefDefs idx defs identities =
                                                            defsByRefSite[idx] <-
                                                                { defsByRefSite[idx] with
                                                                    defs = defs
                                                                    defIdentities = identities }

                                                        let mkCallPos (s: MuffetSemanticSnapshotSitePos) =
                                                            { Line = s.line
                                                              Character = s.character }

                                                        let mkRefPos (s: MuffetSemanticSnapshotRefSite) =
                                                            { Line = s.line
                                                              Character = s.character }

                                                        match! resolveSites line.callSites mkCallPos setCallDefs with
                                                        | Error err ->
                                                            responses.Add(fail err)
                                                        | Ok () ->
                                                            match! resolveSites line.refSites mkRefPos setRefDefs with
                                                            | Error err ->
                                                                responses.Add(fail err)
                                                            | Ok () ->
                                                                addResult
                                                                    { stale = false
                                                                      currentVersion = lineCurrentVersionString (Some line.lspVersion)
                                                                      defsByCallSite = defsByCallSite
                                                                      defsByRefSite = defsByRefSite
                                                                      stats =
                                                                        { totalMs = int perLineStarted.ElapsedMilliseconds
                                                                          resolveMs = int resolveStarted.ElapsedMilliseconds
                                                                          returnedDefs = returnedDefs
                                                                          truncated = truncated } }
                                    else
                                        if line.callSites.Length = 0 && line.refSites.Length = 0 then
                                            addResult (emptyResultFor (lineCurrentVersionString (Some line.lspVersion)) false line.callSites line.refSites)
                                        else
                                            let resolveStarted = Stopwatch.StartNew()
                                            let mutable returnedDefs = 0
                                            let mutable truncated = false
                                            let! requestCt = Async.CancellationToken

                                            let wfForUri, docForUri = workspaceDocument localWorkspace AnyDocument line.uri

                                            match wfForUri, docForUri with
                                            | None, _ ->
                                                responses.Add(fail $"no workspace folder matches uri '{line.uri}'")
                                            | Some _, None ->
                                                responses.Add(fail $"document not found in workspace solution (uri='{line.uri}')")
                                            | Some wf, Some doc ->
                                                try
                                                    let! _ = doc.GetSemanticModelAsync(requestCt) |> Async.AwaitTask
                                                    ()
                                                with _ ->
                                                    ()

                                                let! sourceText: SourceText = doc.GetTextAsync(requestCt) |> Async.AwaitTask
                                                let! syntaxRoot: SyntaxNode = doc.GetSyntaxRootAsync(requestCt) |> Async.AwaitTask
                                                let! semanticModel: SemanticModel = doc.GetSemanticModelAsync(requestCt) |> Async.AwaitTask

                                                let clampPosition (p: int) =
                                                    if sourceText.Length <= 0 then
                                                        0
                                                    elif p < 0 then
                                                        0
                                                    elif p >= sourceText.Length then
                                                        sourceText.Length - 1
                                                    else
                                                        p

                                                let tryResolveSymbolAt (pos: Position) : Async<ISymbol option> =
                                                    async {
                                                        let position =
                                                            Position.toRoslynPosition sourceText.Lines pos
                                                            |> clampPosition

                                                        let fromSemanticModel () =
                                                            match syntaxRoot |> Option.ofObj with
                                                            | None -> None
                                                            | Some root ->
                                                                let token = root.FindToken(position, findInsideTrivia = true)

                                                                match token.Parent |> Option.ofObj with
                                                                | None -> None
                                                                | Some node ->
                                                                    let symbolInfo = semanticModel.GetSymbolInfo(node)
                                                                    match symbolInfo.Symbol |> Option.ofObj with
                                                                    | None ->
                                                                        if symbolInfo.CandidateSymbols.Length > 0 then
                                                                            Some symbolInfo.CandidateSymbols[0]
                                                                        else
                                                                            semanticModel.GetDeclaredSymbol(node) |> Option.ofObj
                                                                    | Some symbol -> Some symbol

                                                        match fromSemanticModel () with
                                                        | Some symbol -> return Some symbol
                                                        | None ->
                                                            let! symbol =
                                                                SymbolFinder.FindSymbolAtPositionAsync(doc, position, requestCt)
                                                                |> Async.AwaitTask

                                                            return symbol |> Option.ofObj
                                                    }

                                                let resolveDefsAtPos
                                                    (pos: Position)
                                                    : Async<Result<Location list * MuffetSemanticSnapshotDefIdentity list, string>> =
                                                    async {
                                                        match! tryResolveSymbolAt pos with
                                                        | None -> return Ok([], [])
                                                        | Some symbol ->
                                                            let identities =
                                                                symbolToDefIdentity requestCt symbol
                                                                |> externalizeIdentitySourcePath line.projectRootPath
                                                                |> Option.toList
                                                            let! locations, updatedWf =
                                                                workspaceFolderSymbolLocations wf effectiveSettings symbol doc.Project

                                                            localWorkspace <- updatedWf |> workspaceWithFolder localWorkspace
                                                            let workspaceLocations =
                                                                locations
                                                                |> List.choose (tryWorkspaceLocation line.projectRootPath)
                                                            return Ok(workspaceLocations, identities)
                                                    }

                                                let defsByCallSite =
                                                    line.callSites
                                                    |> Array.map (fun s ->
                                                        { line = int s.line
                                                          character = int s.character
                                                          defs = []
                                                          defIdentities = [] })

                                                let defsByRefSite =
                                                    line.refSites
                                                    |> Array.map (fun s ->
                                                        { line = int s.line
                                                          character = int s.character
                                                          defs = []
                                                          defIdentities = [] })

                                                let inline deadlineExceeded () =
                                                    resolveStarted.ElapsedMilliseconds >= int64 deadlineMs

                                                let resolveSites
                                                    (sites: 'a array)
                                                    (mkPos: 'a -> Position)
                                                    (setResolved: int -> Location list -> MuffetSemanticSnapshotDefIdentity list -> unit)
                                                    =
                                                    let rec go idx =
                                                        async {
                                                            if idx >= sites.Length then
                                                                return Ok()
                                                            elif deadlineExceeded () && idx > 0 then
                                                                truncated <- true
                                                                return Ok()
                                                            else
                                                                let pos = mkPos sites[idx]
                                                                match! resolveDefsAtPos pos with
                                                                | Error err -> return Error err
                                                                | Ok(locations, identities) ->
                                                                    let normalized = normalizeLocations maxTargetsPerSite locations
                                                                    let normalizedIdentities =
                                                                        normalizeDefIdentities maxTargetsPerSite identities
                                                                    returnedDefs <- returnedDefs + normalized.Length
                                                                    setResolved idx normalized normalizedIdentities

                                                                    if deadlineExceeded () then
                                                                        truncated <- true

                                                                    return! go (idx + 1)
                                                        }

                                                    go 0

                                                let setCallDefs idx defs identities =
                                                    defsByCallSite[idx] <-
                                                        { defsByCallSite[idx] with
                                                            defs = defs
                                                            defIdentities = identities }

                                                let setRefDefs idx defs identities =
                                                    defsByRefSite[idx] <-
                                                        { defsByRefSite[idx] with
                                                            defs = defs
                                                            defIdentities = identities }

                                                let mkCallPos (s: MuffetSemanticSnapshotSitePos) =
                                                    { Line = s.line
                                                      Character = s.character }

                                                let mkRefPos (s: MuffetSemanticSnapshotRefSite) =
                                                    { Line = s.line
                                                      Character = s.character }

                                                match! resolveSites line.callSites mkCallPos setCallDefs with
                                                | Error err ->
                                                    responses.Add(fail err)
                                                | Ok () ->
                                                    match! resolveSites line.refSites mkRefPos setRefDefs with
                                                    | Error err ->
                                                        responses.Add(fail err)
                                                    | Ok () ->
                                                        addResult
                                                            { stale = false
                                                              currentVersion = lineCurrentVersionString (Some line.lspVersion)
                                                              defsByCallSite = defsByCallSite
                                                              defsByRefSite = defsByRefSite
                                                              stats =
                                                                { totalMs = int perLineStarted.ElapsedMilliseconds
                                                                  resolveMs = int resolveStarted.ElapsedMilliseconds
                                                                  returnedDefs = returnedDefs
                                                                  truncated = truncated } }

                let errors = responses |> Seq.filter _.error.IsSome |> Seq.length
                logger.LogInformation(
                    "muffet/semanticSnapshotBulk complete (lines={lines}, errors={errors}, wallMs={wallMs})",
                    p.lines.Length,
                    errors,
                    int started.ElapsedMilliseconds
                )

                return LspResult.success { responses = responses.ToArray() }
        }
