module CSharpLanguageServer.Tests.MuffetSemanticSnapshotBulkTests

open NUnit.Framework

open CSharpLanguageServer.Types
open CSharpLanguageServer.Tests.Tooling

let private mkCallSite line character : MuffetSemanticSnapshotSitePos =
    { line = uint32 line; character = uint32 character }

let private mkRefSite line character endLine endCharacter : MuffetSemanticSnapshotRefSite =
    { line = uint32 line
      character = uint32 character
      endLine = uint32 endLine
      endCharacter = uint32 endCharacter }

let private mkLine
    requestId
    uri
    projectRootPath
    lspVersion
    contentSource
    text
    expectedSha256Hex
    callSites
    refSites
    : MuffetSemanticSnapshotBulkLine =
    { requestId = requestId
      uri = uri
      projectRootPath = projectRootPath
      lspVersion = lspVersion
      contentSource = contentSource
      text = text
      expectedSha256Hex = expectedSha256Hex
      callSites = callSites
      refSites = refSites }

[<Test>]
let ``muffet/semanticSnapshotBulk returns inline responses`` () =
    use client = activateFixture "genericProject"
    use classFile = client.Open "Project/Class.cs"

    let bulkParams: MuffetSemanticSnapshotBulkParams =
        { lines =
            [| mkLine
                   1L
                   classFile.Uri
                   client.SolutionDir
                   1
                   "text"
                   (Some(classFile.GetFileContents()))
                   None
                   [| mkCallSite 9 8 |]
                   [| mkRefSite 9 16 9 19 |] |]
          options = Some { maxTargetsPerSite = Some 8; deadlineMs = Some 500 } }

    let response: MuffetSemanticSnapshotBulkResponse =
        client.Request("muffet/semanticSnapshotBulk", bulkParams)

    Assert.AreEqual(1, response.responses.Length)

    let line = response.responses[0]
    Assert.AreEqual(1L, line.requestId)
    Assert.AreEqual(classFile.Uri, line.uri)
    Assert.IsTrue(line.error.IsNone)

    match line.result with
    | None -> Assert.Fail("expected result")
    | Some result ->
        Assert.IsFalse(result.stale)
        Assert.AreEqual(1, result.defsByCallSite.Length)
        Assert.AreEqual(1, result.defsByRefSite.Length)
        Assert.IsTrue(result.defsByCallSite[0].defs.Length >= 1)
        Assert.IsTrue(result.defsByRefSite[0].defs.Length >= 1)

[<Test>]
let ``muffet/semanticSnapshotBulk allows second chunk without content when already applied`` () =
    use client = activateFixture "genericProject"
    use classFile = client.Open "Project/Class.cs"

    let bulkParams: MuffetSemanticSnapshotBulkParams =
        { lines =
            [| mkLine
                   1L
                   classFile.Uri
                   client.SolutionDir
                   1
                   "text"
                   (Some(classFile.GetFileContents()))
                   None
                   [||]
                   [||]
               mkLine
                   2L
                   classFile.Uri
                   client.SolutionDir
                   1
                   "text"
                   None
                   None
                   [| mkCallSite 9 8 |]
                   [||] |]
          options = Some { maxTargetsPerSite = Some 8; deadlineMs = Some 500 } }

    let response: MuffetSemanticSnapshotBulkResponse =
        client.Request("muffet/semanticSnapshotBulk", bulkParams)

    Assert.AreEqual(2, response.responses.Length)

    let first = response.responses |> Array.find (fun r -> r.requestId = 1L)
    let second = response.responses |> Array.find (fun r -> r.requestId = 2L)

    Assert.IsTrue(first.error.IsNone)
    Assert.IsTrue(second.error.IsNone)

    match second.result with
    | None -> Assert.Fail("expected result on second line")
    | Some result ->
        Assert.IsFalse(result.stale)
        Assert.AreEqual(1, result.defsByCallSite.Length)

[<Test>]
let ``muffet/semanticSnapshotBulk fails closed on disk hash mismatch`` () =
    use client = activateFixture "genericProject"
    use classFile = client.Open "Project/Class.cs"

    let bulkParams: MuffetSemanticSnapshotBulkParams =
        { lines =
            [| mkLine
                   1L
                   classFile.Uri
                   client.SolutionDir
                   2
                   "disk"
                   None
                   (Some "0000000000000000000000000000000000000000000000000000000000000000")
                   [||]
                   [||] |]
          options = Some { maxTargetsPerSite = Some 8; deadlineMs = Some 500 } }

    let response: MuffetSemanticSnapshotBulkResponse =
        client.Request("muffet/semanticSnapshotBulk", bulkParams)

    Assert.AreEqual(1, response.responses.Length)

    match response.responses[0].error with
    | None -> Assert.Fail("expected hash mismatch error")
    | Some err ->
        StringAssert.Contains("hash mismatch", err)

[<Test>]
let ``muffet/semanticSnapshotBulk returns stale result for lower lspVersion`` () =
    use client = activateFixture "genericProject"
    use classFile = client.Open "Project/Class.cs"

    let bulkParams: MuffetSemanticSnapshotBulkParams =
        { lines =
            [| mkLine
                   1L
                   classFile.Uri
                   client.SolutionDir
                   3
                   "text"
                   (Some(classFile.GetFileContents()))
                   None
                   [||]
                   [||]
               mkLine
                   2L
                   classFile.Uri
                   client.SolutionDir
                   2
                   "text"
                   (Some(classFile.GetFileContents()))
                   None
                   [| mkCallSite 9 8 |]
                   [||] |]
          options = Some { maxTargetsPerSite = Some 8; deadlineMs = Some 500 } }

    let response: MuffetSemanticSnapshotBulkResponse =
        client.Request("muffet/semanticSnapshotBulk", bulkParams)

    let staleLine = response.responses |> Array.find (fun r -> r.requestId = 2L)

    Assert.IsTrue(staleLine.error.IsNone)

    match staleLine.result with
    | None -> Assert.Fail("expected stale result")
    | Some result ->
        Assert.IsTrue(result.stale)
        Assert.AreEqual(1, result.defsByCallSite.Length)
        Assert.AreEqual(0, result.defsByCallSite[0].defs.Length)

[<Test>]
let ``muffet/semanticSnapshotBulk emits defIdentities for metadata symbols`` () =
    use client = activateFixture "genericProject"
    use file = client.Open "Project/SemanticTokenTest.cs"

    let bulkParams: MuffetSemanticSnapshotBulkParams =
        { lines =
            [| mkLine
                   1L
                   file.Uri
                   client.SolutionDir
                   1
                   "text"
                   (Some(file.GetFileContents()))
                   None
                   [| mkCallSite 47 12 |]
                   [||] |]
          options = Some { maxTargetsPerSite = Some 8; deadlineMs = Some 500 } }

    let response: MuffetSemanticSnapshotBulkResponse =
        client.Request("muffet/semanticSnapshotBulk", bulkParams)

    Assert.AreEqual(1, response.responses.Length)

    match response.responses[0].result with
    | None -> Assert.Fail("expected result")
    | Some result ->
        let ids = result.defsByCallSite[0].defIdentities
        Assert.IsTrue(ids.Length >= 1)
        StringAssert.StartsWith("cs:///assembly/", ids[0].fqn)
        Assert.IsTrue(ids[0].sourcePath.IsNone)
