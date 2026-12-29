using System.Security.Cryptography;
using System.Text;
using Microsoft.Extensions.Logging.Abstractions;
using Newtonsoft.Json;
using Orleans.Providers.RavenDb.Transactions;
using Orleans.Runtime;
using Orleans.Storage;
using Orleans.TestingHost;
using Orleans.Transactions;
using Orleans.Transactions.Abstractions;
using Orleans.Transactions.TestKit.xUnit;
using Raven.Client;
using Raven.Client.Documents;
using Raven.Client.Documents.Session;
using Raven.Client.Documents.Smuggler;
using Raven.Client.Exceptions.Database;
using Raven.Client.ServerWide;
using Raven.Client.ServerWide.Operations;
using UnitTests.Grains;
using UnitTests.Infrastructure;
using Xunit;

namespace UnitTests;

/// <summary>
/// Orleans' transactional state storage conformance tests (Orleans.Transactions.TestKit), run against
/// <see cref="RavenDbTransactionalStateStorage{TState}"/> on the embedded RavenDB server, in cluster-wide mode (the default).
/// </summary>
public class RavenDbTransactionalStateStorageTests
    : TransactionalStateStorageTestRunnerxUnit<RavenDbTransactionalStateStorageTests.TestState>,
      IClassFixture<RavenDbTransactionalStateStorageTests.Fixture>
{
    public RavenDbTransactionalStateStorageTests(Fixture fixture, ITestOutputHelper testOutput)
        : this(fixture, testOutput, useClusterWideTransactions: true)
    {
    }

    protected RavenDbTransactionalStateStorageTests(Fixture fixture, ITestOutputHelper testOutput, bool useClusterWideTransactions)
        : base(
            () => CreateStorage(fixture, useClusterWideTransactions),
            seed => new TestState { State = seed },
            fixture.GrainFactory,
            testOutput)
    {
        _fixture = fixture;
        _useClusterWideTransactions = useClusterWideTransactions;
    }

    private readonly Fixture _fixture;
    private readonly bool _useClusterWideTransactions;

    // The TestKit's participants have no grain reference; real ones do, and Orleans' JSON must bring them back.
    [Fact]
    public async Task ParticipantsWithGrainReferences_RoundTrip()
    {
        var manager = new ParticipantId(
            "tm", (GrainReference)_fixture.GrainFactory.GetGrain<ICounterGrain>(1), ParticipantId.Role.Resource | ParticipantId.Role.Manager);
        var resource = new ParticipantId(
            "balance", (GrainReference)_fixture.GrainFactory.GetGrain<IInventoryGrain>("store-1"), ParticipantId.Role.Resource);
        var metadata = new TransactionalStateMetaData
        {
            TimeStamp = DateTime.UtcNow,
            CommitRecords = { [Guid.NewGuid()] = new CommitRecord { Timestamp = DateTime.UtcNow, WriteParticipants = [manager, resource] } }
        };
        var pending = new PendingTransactionState<TestState>
        {
            SequenceId = 1, TransactionId = "t1", TimeStamp = DateTime.UtcNow, TransactionManager = manager, State = new TestState { State = 7 }
        };
        var (storage, idPrefix) = CreateStorageWithId<TestState>(_fixture, _useClusterWideTransactions);

        await storage.Store(null, metadata, [pending], null, null);
        var loaded = await storage.Load();

        var loadedManager = loaded.PendingStates.Single().TransactionManager;
        Assert.Equal(manager.Name, loadedManager.Name);
        Assert.Equal(manager.Reference.GrainId, loadedManager.Reference.GrainId);
        Assert.Equal(manager.SupportedRoles, loadedManager.SupportedRoles);
        Assert.Equal(
            [manager.Reference.GrainId, resource.Reference.GrainId],
            loaded.Metadata.CommitRecords.Values.Single().WriteParticipants.Select(p => p.Reference.GrainId));

        // Orleans' parts are stored as JSON objects, not as strings, so they stay readable in the database.
        using var http = new HttpClient();
        var json = await http.GetStringAsync(
            $"{RavenDbFixture.ServerUrl}databases/{_fixture.TestDatabaseName}/docs?id={Uri.EscapeDataString(MainDocumentId(idPrefix))}&id={Uri.EscapeDataString(VersionId(idPrefix, 1))}",
            TestContext.Current.CancellationToken);
        Assert.Contains("\"Metadata\":{", json);
        Assert.Contains("\"TransactionManager\":{", json);
    }

    // A grain's state can hold Orleans types too; the store's plain JSON loses a GrainId and can't write a GrainReference.
    [Fact]
    public async Task OrleansTypesInsideTheState_RoundTrip()
    {
        var owner = GrainId.Create("owner", "alice");
        var friend = (GrainReference)_fixture.GrainFactory.GetGrain<ICounterGrain>(7);
        var (storage, _) = CreateStorageWithId<StateWithOrleansTypes>(_fixture, _useClusterWideTransactions);

        var committed = new StateWithOrleansTypes { Owner = owner, Friend = friend };
        var pending = new StateWithOrleansTypes { Owner = owner, Friend = friend, Count = 2 };
        await storage.Store(null, new TransactionalStateMetaData(), [Pending(1, committed), Pending(2, pending)], commitUpTo: 1, abortAfter: null);
        var loaded = await storage.Load();

        Assert.Equal(owner, loaded.CommittedState.Owner);
        Assert.Equal(friend.GrainId, loaded.CommittedState.Friend?.GrainId);
        var loadedPending = loaded.PendingStates.Single().State;
        Assert.Equal(owner, loadedPending.Owner);
        Assert.Equal(friend.GrainId, loadedPending.Friend?.GrainId);
        Assert.Equal(2, loadedPending.Count);

        static PendingTransactionState<StateWithOrleansTypes> Pending(long sequenceId, StateWithOrleansTypes state) => new()
        {
            SequenceId = sequenceId, TransactionId = $"t{sequenceId}", TimeStamp = DateTime.UtcNow, State = state
        };
    }

    // A list is written as a JSON array, not as a JSON object.
    [Fact]
    public async Task ListState_RoundTrips()
    {
        var (storage, _) = CreateStorageWithId<List<TestState>>(_fixture, _useClusterWideTransactions);
        List<TestState> committed = [new() { State = 1 }];
        List<TestState> pending = [new() { State = 1 }, new() { State = 2 }];

        await storage.Store(null, new TransactionalStateMetaData(), [Pending(1, committed), Pending(2, pending)], commitUpTo: 1, abortAfter: null);
        var loaded = await storage.Load();

        Assert.Equal(committed, loaded.CommittedState);
        Assert.Equal(pending, loaded.PendingStates.Single().State);

        static PendingTransactionState<List<TestState>> Pending(long sequenceId, List<TestState> state) => new()
        {
            SequenceId = sequenceId, TransactionId = $"t{sequenceId}", TimeStamp = DateTime.UtcNow, State = state
        };
    }

    // Orleans can prepare a version after a later one is already stored.
    [Fact]
    public async Task PrepareBelowAStoredVersion_KeepsThePendingStatesInOrder()
    {
        var (storage, _) = CreateStorageWithId<TestState>(_fixture, _useClusterWideTransactions);
        var etag = await storage.Store(null, new TransactionalStateMetaData(), [Prepared(1), Prepared(3)], commitUpTo: null, abortAfter: null);

        etag = await storage.Store(etag, new TransactionalStateMetaData(), [Prepared(2)], commitUpTo: null, abortAfter: null);
        var prepared = await storage.Load();
        await storage.Store(etag, new TransactionalStateMetaData(), null, commitUpTo: 2, abortAfter: null);
        var committed = await storage.Load();

        Assert.Equal([1, 2, 3], prepared.PendingStates.Select(x => x.SequenceId));
        Assert.Equal(2, committed.CommittedSequenceId);
        Assert.Equal(2, committed.CommittedState.State);
        Assert.Equal(3, committed.PendingStates.Single().SequenceId);
    }

    [Fact]
    public async Task Store_DeletesOldAndAbortedVersions_AndOverwritesReplacedOnes()
    {
        var (storage, idPrefix) = CreateStorageWithId<TestState>(_fixture, _useClusterWideTransactions);
        var metadata = new TransactionalStateMetaData();
        var etag = await storage.Store(null, metadata, [Prepared(1), Prepared(2), Prepared(3), Prepared(4)], commitUpTo: null, abortAfter: null);

        await storage.Store(etag, metadata, [Prepared(3, state: 30)], commitUpTo: 2, abortAfter: 3);

        using var session = _fixture.DocumentStore.OpenAsyncSession(_fixture.TestDatabaseName);
        Assert.False(await session.Advanced.ExistsAsync(VersionId(idPrefix, 1), TestContext.Current.CancellationToken));
        Assert.True(await session.Advanced.ExistsAsync(VersionId(idPrefix, 2), TestContext.Current.CancellationToken));
        Assert.True(await session.Advanced.ExistsAsync(VersionId(idPrefix, 3), TestContext.Current.CancellationToken));
        Assert.False(await session.Advanced.ExistsAsync(VersionId(idPrefix, 4), TestContext.Current.CancellationToken));
        Assert.Equal(30, (await storage.Load()).PendingStates.Single().State.State);
    }

    // Orleans reuses the sequence ID of an aborted version, in the same store or in a later one.
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task AbortedSequenceId_CanBePreparedAgain(bool inTheSameStore)
    {
        var (storage, _) = CreateStorageWithId<TestState>(_fixture, _useClusterWideTransactions);
        var metadata = new TransactionalStateMetaData();
        var etag = await storage.Store(null, metadata, [Prepared(1), Prepared(2, state: 20)], commitUpTo: 1, abortAfter: null);

        if (inTheSameStore == false)
            etag = await storage.Store(etag, metadata, null, commitUpTo: null, abortAfter: 1);
        etag = await storage.Store(
            etag, metadata, [Prepared(2, state: 30)], commitUpTo: null, abortAfter: inTheSameStore ? 1 : null);
        var prepared = await storage.Load();
        await storage.Store(etag, metadata, null, commitUpTo: 2, abortAfter: null);
        var committed = await storage.Load();

        Assert.Equal(1, prepared.CommittedState.State);
        Assert.Equal(30, prepared.PendingStates.Single().State.State);
        Assert.Equal(30, committed.CommittedState.State);
        Assert.Empty(committed.PendingStates);
    }

    // Every silo remembers the ETag of its own last load or store, so only RavenDB can reject an outdated silo.
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task StoreFromAnOutdatedSilo_IsRejected(bool isNewState)
    {
        var (storage, idPrefix) = CreateStorageWithId<TestState>(_fixture, _useClusterWideTransactions);
        var metadata = new TransactionalStateMetaData();
        var etag = isNewState
            ? null
            : await storage.Store(null, metadata, [Prepared(1, state: 10)], commitUpTo: null, abortAfter: null);
        var outdatedSilo = CreateStorageOfAnotherSilo(_fixture.DocumentStore, idPrefix);
        Assert.Equal(etag, (await outdatedSilo.Load()).ETag);
        await storage.Store(etag, metadata, [Prepared(1, state: 20)], commitUpTo: null, abortAfter: null);

        await Assert.ThrowsAsync<InconsistentStateException>(
            () => outdatedSilo.Store(etag, metadata, [Prepared(2, state: 30)], commitUpTo: null, abortAfter: null));

        var loaded = await outdatedSilo.Load();
        Assert.Equal(20, loaded.PendingStates.Single().State.State);
        await outdatedSilo.Store(loaded.ETag, metadata, null, commitUpTo: 1, abortAfter: null);
        Assert.Equal(20, (await storage.Load()).CommittedState.State);
    }

    [Fact]
    public async Task Store_SendsOneRequest()
    {
        var (_, idPrefix) = CreateStorageWithId<TestState>(_fixture, _useClusterWideTransactions);
        using var otherStore = new DocumentStore { Urls = _fixture.DocumentStore.Urls };
        var requests = new List<string>();
        otherStore.OnSucceedRequest += (_, args) => requests.Add($"{args.Request.Method} {args.Url}");
        otherStore.Initialize();
        var storage = CreateStorageOfAnotherSilo(otherStore, idPrefix);
        var metadata = new TransactionalStateMetaData();
        var etag = await storage.Store(null, metadata, [Prepared(1), Prepared(2)], commitUpTo: 1, abortAfter: null);
        requests.Clear();

        await storage.Store(etag, metadata, [Prepared(3)], commitUpTo: 2, abortAfter: null);

        Assert.Contains("/bulk_docs", Assert.Single(requests));
    }

    // Separate requests could see different stores, so the main document and its versions must come from one.
    [Fact]
    public async Task Load_ReadsTheMainDocumentAndItsVersionsInOneRequest()
    {
        var (storage, idPrefix) = CreateStorageWithId<TestState>(_fixture, _useClusterWideTransactions);
        await storage.Store(null, new TransactionalStateMetaData(), [Prepared(1), Prepared(2), Prepared(3)], commitUpTo: 1, abortAfter: null);
        var reads = 0;
        using var otherStore = new DocumentStore { Urls = _fixture.DocumentStore.Urls };
        otherStore.OnSucceedRequest += (_, args) =>
        {
            if (args.Url.Contains("/docs?", StringComparison.Ordinal))
                reads++;
        };
        otherStore.Initialize();
        var otherStorage = CreateStorageOfAnotherSilo(otherStore, idPrefix);

        var loaded = await otherStorage.Load();

        Assert.Equal(1, loaded.CommittedState.State);
        Assert.Equal([2, 3], loaded.PendingStates.Select(x => x.SequenceId));
        Assert.Equal(1, reads);
    }

    [Fact]
    public async Task LoadWithAMissingVersionDocument_Throws()
    {
        var (storage, idPrefix) = CreateStorageWithId<TestState>(_fixture, _useClusterWideTransactions);
        await storage.Store(null, new TransactionalStateMetaData(), [Prepared(1)], commitUpTo: 1, abortAfter: null);
        using (var session = _fixture.DocumentStore.OpenAsyncSession(_fixture.TestDatabaseName))
        {
            session.Delete(VersionId(idPrefix, 1));
            await session.SaveChangesAsync(TestContext.Current.CancellationToken);
        }

        var error = await Assert.ThrowsAsync<OrleansException>(storage.Load);

        Assert.Contains($"A version document of '{MainDocumentId(idPrefix)}' is missing.", error.InnerException?.Message);
    }

    // Deleted the way the README says: a cluster-wide delete also removes the documents' atomic guards.
    [Fact]
    public async Task LoadAfterTheDocumentsWereDeleted_StartsANewState()
    {
        var (storage, idPrefix) = CreateStorageWithId<TestState>(_fixture, _useClusterWideTransactions);
        await storage.Store(null, new TransactionalStateMetaData(), [Prepared(1)], commitUpTo: 1, abortAfter: null);
        using (var session = _fixture.DocumentStore.OpenAsyncSession(new SessionOptions
        {
            Database = _fixture.TestDatabaseName,
            TransactionMode = _useClusterWideTransactions ? TransactionMode.ClusterWide : TransactionMode.SingleNode
        }))
        {
            session.Delete(MainDocumentId(idPrefix));
            session.Delete(VersionId(idPrefix, 1));
            await session.SaveChangesAsync(TestContext.Current.CancellationToken);
        }

        var deleted = await storage.Load();
        await storage.Store(deleted.ETag, new TransactionalStateMetaData(), [Prepared(1, state: 5)], commitUpTo: 1, abortAfter: null);
        var loaded = await storage.Load();

        Assert.Equal(0, deleted.CommittedSequenceId);
        Assert.Equal(5, loaded.CommittedState.State);
    }

    // Document IDs are case-insensitive, but the hash at their end isn't.
    [Fact]
    public async Task IdPrefixesThatDifferOnlyByCase_HaveSeparateStates()
    {
        var prefix = Guid.NewGuid().ToString("N");
        var upper = CreateStorageOfAnotherSilo(_fixture.DocumentStore, prefix + "/Alice");
        var lower = CreateStorageOfAnotherSilo(_fixture.DocumentStore, prefix + "/alice");
        var metadata = new TransactionalStateMetaData();

        await upper.Store(null, metadata, [Prepared(1, state: 10)], commitUpTo: 1, abortAfter: null);
        await lower.Store(null, metadata, [Prepared(1, state: 20)], commitUpTo: 1, abortAfter: null);

        Assert.Equal(10, (await upper.Load()).CommittedState.State);
        Assert.Equal(20, (await lower.Load()).CommittedState.State);
    }

    [Fact]
    public async Task LongestIdPrefix_IsStored_AndALongerOneIsRejected()
    {
        var idPrefix = Guid.NewGuid().ToString("N") + new string('x', 432);
        var storage = CreateStorageOfAnotherSilo(_fixture.DocumentStore, idPrefix);

        await storage.Store(null, new TransactionalStateMetaData(), [Prepared(1)], commitUpTo: 1, abortAfter: null);
        var error = Assert.Throws<ArgumentException>(() => CreateStorageOfAnotherSilo(_fixture.DocumentStore, idPrefix + "x"));

        Assert.Equal(1, (await storage.Load()).CommittedState.State);
        Assert.Contains("it has 465 bytes in lower case, and the limit is 464", error.Message);
    }

    // These letters have 2 bytes, but 3 in lower case. RavenDB would accept the cluster-wide store, and then block all later ones.
    [Fact]
    public void IdPrefixThatIsTooLongInLowerCase_IsRejected()
    {
        var error = Assert.Throws<ArgumentException>(
            () => CreateStorageOfAnotherSilo(_fixture.DocumentStore, new string('\u023A', 155)));

        Assert.Contains("it has 465 bytes in lower case, and the limit is 464", error.Message);
    }

    // Another silo has its own document store, which doesn't know the index of the last committed store. The server delays
    // a read that carries an index until it has applied it, so that index must cover the committed store.
    [Fact]
    public async Task LoadFromAnotherSilo_SendsAnIndexNewerThanTheCommittedStore()
    {
        Assert.SkipUnless(_useClusterWideTransactions, "Only a cluster-wide load sends an index.");

        var (storage, idPrefix) = CreateStorageWithId<TestState>(_fixture, _useClusterWideTransactions);
        await storage.Store(null, new TransactionalStateMetaData(), null, null, null);
        using var session = _fixture.DocumentStore.OpenAsyncSession(_fixture.TestDatabaseName);
        var committedIndex = session.Advanced.SessionInfo.LastClusterTransactionIndex;
        long? readIndex = null;
        using var otherStore = new DocumentStore { Urls = _fixture.DocumentStore.Urls };
        otherStore.OnSucceedRequest += (_, args) =>
        {
            if (args.Request.Method == HttpMethod.Get && args.Url.Contains("/docs?", StringComparison.Ordinal)
                && args.Request.Headers.TryGetValues(Constants.Headers.LastKnownClusterTransactionIndex, out var values))
                readIndex = long.Parse(values.Single());
        };
        otherStore.Initialize();
        var otherStorage = CreateStorageOfAnotherSilo(otherStore, idPrefix);

        var loaded = await otherStorage.Load();

        Assert.NotNull(loaded.ETag);
        Assert.True(readIndex > committedIndex, $"read index {readIndex}, committed index {committedIndex}");
    }

    // An import gives the documents new change vectors and, in cluster-wide mode, new atomic guards.
    [Fact]
    public async Task LoadAndStoreAfterAnImport_ContinueTheState()
    {
        var cancellationToken = TestContext.Current.CancellationToken;
        var (storage, idPrefix) = CreateStorageWithId<TestState>(_fixture, _useClusterWideTransactions);
        var metadata = new TransactionalStateMetaData();
        await storage.Store(null, metadata, [Prepared(1, state: 10), Prepared(2, state: 20)], commitUpTo: 1, abortAfter: null);
        var documentStore = _fixture.DocumentStore;
        var importDatabase = $"{_fixture.TestDatabaseName}-import-{Guid.NewGuid():N}";
        await documentStore.Maintenance.Server.SendAsync(new CreateDatabaseOperation(new DatabaseRecord(importDatabase)), cancellationToken);
        try
        {
            var import = await documentStore.Smuggler.ForDatabase(_fixture.TestDatabaseName).ExportAsync(
                new DatabaseSmugglerExportOptions(), documentStore.Smuggler.ForDatabase(importDatabase), cancellationToken);
            await import.WaitForCompletionAsync(TimeSpan.FromSeconds(30));
            var importedStorage = new RavenDbTransactionalStateStorage<TestState>(
                documentStore, importDatabase, idPrefix, GrainId.Create("test", "imported"),
                _useClusterWideTransactions, _fixture.OrleansJson, NullLogger.Instance);

            var imported = await importedStorage.Load().WaitAsync(TimeSpan.FromSeconds(30), cancellationToken);
            await importedStorage.Store(imported.ETag, metadata, [Prepared(2, state: 30)], commitUpTo: 2, abortAfter: null);
            var loaded = await importedStorage.Load();

            Assert.Equal(10, imported.CommittedState.State);
            Assert.Equal(20, Assert.Single(imported.PendingStates).State.State);
            Assert.Equal(30, loaded.CommittedState.State);
        }
        finally
        {
            await documentStore.Maintenance.Server.SendAsync(
                new DeleteDatabasesOperation(importDatabase, hardDelete: true), CancellationToken.None);
        }
    }

    [Fact]
    public async Task StoreWithAStaleETag_ReportsTheStoredAndTheCallersETag()
    {
        var (storage, _) = CreateStorageWithId<TestState>(_fixture, _useClusterWideTransactions);
        var staleETag = await storage.Store(null, new TransactionalStateMetaData(), null, null, null);
        var storedETag = await storage.Store(staleETag, new TransactionalStateMetaData { TimeStamp = DateTime.UtcNow }, null, null, null);

        var error = await Assert.ThrowsAsync<InconsistentStateException>(
            () => storage.Store(staleETag, new TransactionalStateMetaData(), null, null, null));

        Assert.Equal(storedETag, error.StoredEtag);
        Assert.Equal(staleETag, error.CurrentEtag);
    }

    // RavenDB errors arrive as OrleansException, with RavenDB's exception type and message in the inner exception.
    [Theory]
    [InlineData(false, nameof(DatabaseDoesNotExistException))]
    [InlineData(true, nameof(AggregateException))]
    public async Task RavenDbErrors_AreWrappedInOrleansException(bool serverIsDown, string expectedError)
    {
        using var unreachableStore = new DocumentStore { Urls = ["http://127.0.0.1:1"] }.Initialize();
        var grainId = GrainId.Create("test", Guid.NewGuid().ToString("N"));
        var storage = new RavenDbTransactionalStateStorage<TestState>(
            serverIsDown ? unreachableStore : _fixture.DocumentStore,
            $"missing-{Guid.NewGuid():N}",
            $"TransactionalStates/test/{grainId}/state",
            grainId,
            _useClusterWideTransactions,
            _fixture.OrleansJson,
            NullLogger.Instance);

        var load = await Assert.ThrowsAsync<OrleansException>(storage.Load);
        var store = await Assert.ThrowsAsync<OrleansException>(() => storage.Store(null, new TransactionalStateMetaData(), null, null, null));

        Assert.Contains(expectedError, load.InnerException?.Message);
        Assert.Contains(expectedError, store.InnerException?.Message);
    }

    [Fact]
    public async Task LoadOfAStateOfAnotherType_IsWrappedInOrleansException()
    {
        var (listStorage, idPrefix) = CreateStorageWithId<List<TestState>>(_fixture, _useClusterWideTransactions);
        var prepared = new PendingTransactionState<List<TestState>> { SequenceId = 1, TransactionId = "t1", State = [new() { State = 1 }] };
        await listStorage.Store(null, new TransactionalStateMetaData(), [prepared], commitUpTo: 1, abortAfter: null);
        var storage = CreateStorageOfAnotherSilo(_fixture.DocumentStore, idPrefix);

        var error = await Assert.ThrowsAsync<OrleansException>(storage.Load);

        Assert.Contains(nameof(JsonSerializationException), error.InnerException?.Message);
    }

    public class StateWithOrleansTypes
    {
        public GrainId Owner { get; set; }

        public GrainReference? Friend { get; set; }

        public int Count { get; set; }
    }

    public class Fixture : RavenDbFixture
    {
        /// <summary>
        /// Orleans' JSON serializer with the factory's settings: the storage writes the states, the metadata and the
        /// participants with it.
        /// </summary>
        public JsonSerializer OrleansJson { get; private set; } = null!;

        protected override void ConfigureTestCluster(TestClusterBuilder builder)
        {
            // The runner needs a grain factory only to create grain references for transaction participants.
            builder.Options.InitialSilosCount = 1;
        }

        public override async ValueTask InitializeAsync()
        {
            await base.InitializeAsync();
            // The same settings as RavenDbTransactionalStateStorageFactory uses.
            var settings = TransactionalStateFactory.GetJsonSerializerSettings(HostedCluster.ServiceProvider);
            settings.TypeNameHandling = TypeNameHandling.Auto;
            OrleansJson = JsonSerializer.Create(settings);
        }
    }

    public class TestState : IEquatable<TestState>
    {
        public int State { get; set; }

        public string? Payload { get; set; }

        public bool Equals(TestState? other) => other is not null && State == other.State && Payload == other.Payload;

        public override bool Equals(object? obj) => Equals(obj as TestState);

        public override int GetHashCode() => HashCode.Combine(State, Payload);
    }

    private static PendingTransactionState<TestState> Prepared(int sequenceId, int? state = null) => new()
    {
        SequenceId = sequenceId, TransactionId = $"t{sequenceId}", TimeStamp = DateTime.UtcNow, State = new TestState { State = state ?? sequenceId }
    };

    private static string MainDocumentId(string idPrefix) => $"{idPrefix}${Hash(idPrefix)}";

    private static string VersionId(string idPrefix, long sequenceId) => $"{idPrefix}/{sequenceId:D19}${Hash(idPrefix)}";

    private static string Hash(string idPrefix) => Convert.ToHexString(SHA256.HashData(Encoding.UTF8.GetBytes(idPrefix)))[..16];

    private RavenDbTransactionalStateStorage<TestState> CreateStorageOfAnotherSilo(IDocumentStore documentStore, string idPrefix) =>
        new(documentStore, _fixture.TestDatabaseName, idPrefix, GrainId.Create("test", "other-silo"),
            _useClusterWideTransactions, _fixture.OrleansJson, NullLogger.Instance);

    // Every call gets its own document, so the runner's tests never see each other's state.
    private static Task<ITransactionalStateStorage<TestState>> CreateStorage(Fixture fixture, bool useClusterWideTransactions) =>
        Task.FromResult(CreateStorageWithId<TestState>(fixture, useClusterWideTransactions).Storage);

    private static (ITransactionalStateStorage<TState> Storage, string IdPrefix) CreateStorageWithId<TState>(Fixture fixture, bool useClusterWideTransactions)
        where TState : class, new()
    {
        var grainId = GrainId.Create("test", Guid.NewGuid().ToString("N"));
        var idPrefix = $"TransactionalStates/test/{grainId}/state";
        var storage = new RavenDbTransactionalStateStorage<TState>(
            // A plain store with default conventions: the storage must not depend on the store's serialization settings.
            fixture.DocumentStore,
            fixture.TestDatabaseName,
            idPrefix,
            grainId,
            useClusterWideTransactions,
            fixture.OrleansJson,
            NullLogger.Instance);
        return (storage, idPrefix);
    }
}

/// <summary>
/// The same conformance tests in single-node mode (the opt-in).
/// </summary>
public class RavenDbTransactionalStateStorageSingleNodeTests(RavenDbTransactionalStateStorageTests.Fixture fixture, ITestOutputHelper testOutput)
    : RavenDbTransactionalStateStorageTests(fixture, testOutput, useClusterWideTransactions: false);
