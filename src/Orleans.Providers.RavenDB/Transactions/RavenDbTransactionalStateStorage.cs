using System.Text;
using Microsoft.Extensions.Logging;
using Newtonsoft.Json;
using Newtonsoft.Json.Linq;
using Orleans.Providers.RavenDb.Configuration;
using Orleans.Runtime;
using Orleans.Storage;
using Orleans.Transactions.Abstractions;
using Raven.Client.Documents;
using Raven.Client.Documents.Commands.Batches;
using Raven.Client.Documents.Session;
using Raven.Client.Exceptions;
using Sparrow.Json.Parsing;

namespace Orleans.Providers.RavenDb.Transactions
{
    /// <summary>
    /// Stores one grain's transactional state in RavenDB: a main document with the commit point and Orleans' transaction
    /// metadata, and one document for each version of the state (the committed one and the prepared ones).
    /// </summary>
    /// <typeparam name="TState">The transactional state type.</typeparam>
    public class RavenDbTransactionalStateStorage<TState> : ITransactionalStateStorage<TState>
        where TState : class, new()
    {
        private const string MissingDocumentId = "TransactionalStates/never-exists";
        private const int MaxDocumentIdBytes = 512;

        private readonly IDocumentStore _documentStore;
        private readonly string _databaseName;
        private readonly string _documentId;
        private readonly string _etagKey;
        private readonly GrainId _grainId;
        private readonly bool _useClusterWideTransactions;
        private readonly JsonSerializer _orleansJson;
        private readonly ILogger _logger;

        // The main document and the ETag after the last load or store, so a store doesn't have to read them.
        private TransactionalState _document = new();
        private string? _etag;

        /// <summary>
        /// Initializes a new instance of the <see cref="RavenDbTransactionalStateStorage{TState}"/> class.
        /// </summary>
        /// <param name="documentStore">The document store.</param>
        /// <param name="databaseName">The database that holds the documents.</param>
        /// <param name="documentId">The ID of the main document; the IDs of the version documents are based on it.</param>
        /// <param name="grainId">The grain that owns the state.</param>
        /// <param name="useClusterWideTransactions">
        /// Whether stores and loads use cluster-wide transactions; see
        /// <see cref="Configuration.RavenDbTransactionalStateOptions.UseClusterWideTransactions"/>.
        /// </param>
        /// <param name="orleansJson">
        /// The serializer for the states, the metadata and the participants: it needs Orleans' JSON converters.
        /// </param>
        /// <param name="logger">The logger.</param>
        public RavenDbTransactionalStateStorage(
            IDocumentStore documentStore,
            string databaseName,
            string documentId,
            GrainId grainId,
            bool useClusterWideTransactions,
            JsonSerializer orleansJson,
            ILogger logger)
        {
            ArgumentNullException.ThrowIfNull(documentStore);
            ArgumentNullException.ThrowIfNull(databaseName);
            ArgumentNullException.ThrowIfNull(documentId);
            ArgumentNullException.ThrowIfNull(orleansJson);
            ArgumentNullException.ThrowIfNull(logger);

            _documentStore = documentStore;
            _databaseName = databaseName;
            _documentId = documentId;
            _etagKey = documentId + "/etag";
            _grainId = grainId;
            _useClusterWideTransactions = useClusterWideTransactions;
            _orleansJson = orleansJson;
            _logger = logger;

            // A cluster-wide transaction with a longer ID fails only after the cluster accepted it, and then it blocks every
            // later one in the database. RavenDB measures the lower-case ID.
            var versionIdBytes = Encoding.UTF8.GetByteCount(GetVersionId(0).ToLowerInvariant());
            if (versionIdBytes > MaxDocumentIdBytes)
                throw new ArgumentException(
                    $"The document ID '{documentId}' is too long: its version documents would have IDs of {versionIdBytes} bytes, and RavenDB allows {MaxDocumentIdBytes}.",
                    nameof(documentId));
        }

        /// <inheritdoc />
        public async Task<TransactionalStorageLoadResponse<TState>> Load()
        {
            try
            {
                using var session = OpenSession();
                var etag = _useClusterWideTransactions ? await ReadIndexAsync(session) : null;

                // One request reads the main document and the versions it lists.
                var document = await session.LoadAsync<TransactionalState>(
                    _documentId, include => include.IncludeDocuments(x => x.Versions.Values));
                if (_useClusterWideTransactions == false && document != null)
                    etag = session.Advanced.GetChangeVectorFor(document);

                _document = document ?? new TransactionalState();
                _etag = etag;
                if (document == null)
                    return new TransactionalStorageLoadResponse<TState>(etag, new TState(), 0, new TransactionalStateMetaData(), []);

                var documents = await session.LoadAsync<TransactionalStateVersion>(document.Versions.Values);
                if (documents.Values.Contains(null))
                    throw new InvalidOperationException($"A version document of '{_documentId}' is missing.");

                var versions = documents.Values
                    .Select(version => version.Value.ToObject<PendingTransactionState<TState>>(_orleansJson)!)
                    .OrderBy(version => version.SequenceId)
                    .ToList();

                var metadata = document.Metadata.ToObject<TransactionalStateMetaData>(_orleansJson)!;
                var committedId = document.CommittedSequenceId;
                var committedState = committedId == 0
                    ? new TState()
                    : versions.First(version => version.SequenceId == committedId).State;
                var pendingStates = versions.FindAll(version => version.SequenceId > committedId);

                return new TransactionalStorageLoadResponse<TState>(etag, committedState, committedId, metadata, pendingStates);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                throw Failure("load", ex);
            }
        }

        /// <inheritdoc />
        public async Task<string> Store(
            string? expectedETag,
            TransactionalStateMetaData metadata,
            List<PendingTransactionState<TState>>? statesToPrepare,
            long? commitUpTo,
            long? abortAfter)
        {
            ArgumentNullException.ThrowIfNull(metadata);

            if (expectedETag != _etag)
                throw new InconsistentStateException(
                    $"The ETag of the transactional state of grain {_grainId} is not the one from its last load or store.", _etag, expectedETag);

            try
            {
                using var session = OpenSession();
                var document = await ApplyChangesAsync(session, metadata, statesToPrepare ?? [], commitUpTo, abortAfter);
                _etag = await SaveAsync(session, document, expectedETag);
                _document = document;
                return _etag;
            }
            catch (ConcurrencyException ex)
            {
                _logger.LogWarning(ex, "Concurrency conflict storing the transactional state of grain {GrainId}", _grainId);
                throw new InconsistentStateException(
                    $"Transactional state of grain {_grainId} was changed since it was loaded: {ex.Message}",
                    PlainException.From(ex));
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                throw Failure("store", ex);
            }
        }

        // Cluster-wide: the only concurrency check is our own compare-exchange entry, see SaveAsync.
        private IAsyncDocumentSession OpenSession() =>
            _documentStore.OpenAsyncSession(_useClusterWideTransactions
                ? new SessionOptions
                {
                    Database = _databaseName,
                    TransactionMode = TransactionMode.ClusterWide,
                    DisableAtomicDocumentWritesInClusterWideTransaction = true
                }
                : new SessionOptions { Database = _databaseName });

        // The ETag is the main document's change vector, or in cluster-wide mode the index of a compare-exchange entry.
        private async Task<string> SaveAsync(IAsyncDocumentSession session, TransactionalState document, string? expectedETag)
        {
            if (_useClusterWideTransactions == false)
            {
                await session.StoreAsync(document, changeVector: expectedETag ?? string.Empty, _documentId);
                await session.SaveChangesAsync();
                return session.Advanced.GetChangeVectorFor(document);
            }

            await session.StoreAsync(document, _documentId);
            var value = session.Advanced.Context.ReadObject(new DynamicJsonValue { ["Object"] = _documentId }, _etagKey);
            var index = expectedETag == null ? 0 : long.Parse(expectedETag);
            session.Advanced.Defer(new PutCompareExchangeCommandData(_etagKey, value, index));
            await session.SaveChangesAsync();
            return session.Advanced.SessionInfo.LastClusterTransactionIndex!.Value.ToString();
        }

        // A node applies the entry before the documents saved with it, so the next read must wait for the entry's index.
        private async Task<string?> ReadIndexAsync(IAsyncDocumentSession session)
        {
            await EnsureNextReadIsCurrentAsync(session);
            var entry = await session.Advanced.ClusterTransaction.GetCompareExchangeValueAsync<string>(_etagKey);
            if (entry == null)
                return null;

            var sessionInfo = session.Advanced.SessionInfo;
            if (entry.Index > sessionInfo.LastClusterTransactionIndex)
                sessionInfo.LastClusterTransactionIndex = entry.Index;

            return entry.Index.ToString();
        }

        // A cluster-wide write that changes nothing: the next read waits until its node has applied it and all earlier stores.
        private static async Task EnsureNextReadIsCurrentAsync(IAsyncDocumentSession session)
        {
            session.Delete(MissingDocumentId);
            await session.SaveChangesAsync();
        }

        // Logs a RavenDB failure and returns it as an OrleansException, like the other providers in this package.
        private OrleansException Failure(string operation, Exception exception)
        {
            _logger.LogError(exception, "RavenDB transactional state {Operation} failed for grain {GrainId}", operation, _grainId);
            return new OrleansException(
                $"RavenDB transactional state {operation} failed for grain {_grainId}.", PlainException.From(exception));
        }

        // The part after '$' keeps the versions on the main document's shard.
        private string GetVersionId(long sequenceId) => $"{_documentId}/{sequenceId:D19}${_documentId}";

        // Returns a new main document: the remembered one must stay as it is if the save fails.
        private async Task<TransactionalState> ApplyChangesAsync(
            IAsyncDocumentSession session,
            TransactionalStateMetaData metadata,
            List<PendingTransactionState<TState>> statesToPrepare,
            long? commitUpTo,
            long? abortAfter)
        {
            var committedId = commitUpTo ?? _document.CommittedSequenceId;
            var document = new TransactionalState
            {
                CommittedSequenceId = committedId,
                Metadata = JObject.FromObject(metadata, _orleansJson)
            };

            foreach (var state in statesToPrepare)
            {
                var id = GetVersionId(state.SequenceId);
                var version = new TransactionalStateVersion { Value = JObject.FromObject(state, _orleansJson) };
                await session.StoreAsync(version, id);
                document.Versions[state.SequenceId] = id;
            }

            foreach (var (sequenceId, id) in _document.Versions)
            {
                if (document.Versions.ContainsKey(sequenceId))
                    continue; // prepared again: its document is overwritten

                var isOld = sequenceId < committedId;
                var isAborted = sequenceId > committedId && sequenceId > abortAfter;
                if (isOld || isAborted)
                    session.Delete(id);
                else
                    document.Versions.Add(sequenceId, id);
            }

            return document;
        }
    }
}
