using System.Security.Cryptography;
using System.Text;
using Microsoft.Extensions.Logging;
using Newtonsoft.Json;
using Newtonsoft.Json.Linq;
using Orleans.Providers.RavenDb.Configuration;
using Orleans.Runtime;
using Orleans.Storage;
using Orleans.Transactions.Abstractions;
using Raven.Client.Documents;
using Raven.Client.Documents.Session;
using Raven.Client.Exceptions;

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

        // RavenDB allows 512 bytes for the key of a version's atomic guard: "rvn-atomic/{idPrefix}/{19 digits}${16 hex digits}".
        private const int MaxIdPrefixBytes = 464;

        private readonly IDocumentStore _documentStore;
        private readonly string _databaseName;
        private readonly string _idPrefix;
        private readonly string _idHash;
        private readonly string _documentId;
        private readonly GrainId _grainId;
        private readonly bool _useClusterWideTransactions;
        private readonly JsonSerializer _orleansJson;
        private readonly ILogger _logger;

        // The main document and the ETag after the last load or store, so a store doesn't have to read them.
        private TransactionalState _document = new();
        private string? _changeVector;

        /// <summary>
        /// Initializes a new instance of the <see cref="RavenDbTransactionalStateStorage{TState}"/> class.
        /// </summary>
        /// <param name="documentStore">The document store.</param>
        /// <param name="databaseName">The database that holds the documents.</param>
        /// <param name="idPrefix">The start of the IDs of the main document and the version documents, unique for this state.</param>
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
            string idPrefix,
            GrainId grainId,
            bool useClusterWideTransactions,
            JsonSerializer orleansJson,
            ILogger logger)
        {
            _documentStore = documentStore;
            _databaseName = databaseName;
            // RavenDB picks the shard from the part after the last '$', so the same hash keeps all the documents of a state together.
            _idPrefix = idPrefix;
            _idHash = Convert.ToHexString(SHA256.HashData(Encoding.UTF8.GetBytes(idPrefix)), offset: 0, length: 8);
            _documentId = $"{idPrefix}${_idHash}";
            _grainId = grainId;
            _useClusterWideTransactions = useClusterWideTransactions;
            _orleansJson = orleansJson;
            _logger = logger;

            // Some letters have more bytes in lower case, and RavenDB measures the lower-case ID only after the cluster accepted the
            // transaction. An ID that is too long only then would block every later cluster-wide transaction in the database.
            var idPrefixBytes = Encoding.UTF8.GetByteCount(idPrefix.ToLowerInvariant());
            if (idPrefixBytes > MaxIdPrefixBytes)
                throw new ArgumentException(
                    $"The document ID prefix '{idPrefix}' is too long: it has {idPrefixBytes} bytes in lower case, and the limit is {MaxIdPrefixBytes}.",
                    nameof(idPrefix));
        }

        /// <inheritdoc />
        public async Task<TransactionalStorageLoadResponse<TState>> Load()
        {
            try
            {
                using var session = OpenSession();
                if (_useClusterWideTransactions)
                {
                    // Changes nothing, but the session's next read then waits until its node has every store committed so far.
                    session.Delete(MissingDocumentId);
                    await session.SaveChangesAsync();
                }

                // One request reads the main document and the versions it lists.
                var document = await session.LoadAsync<TransactionalState>(
                    _documentId, include => include.IncludeDocuments(x => x.Versions.Values));
                _document = document ?? new TransactionalState();
                _changeVector = document == null ? null : session.Advanced.GetChangeVectorFor(document);
                if (document == null)
                    return new TransactionalStorageLoadResponse<TState>();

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

                return new TransactionalStorageLoadResponse<TState>(_changeVector, committedState, committedId, metadata, pendingStates);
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

            if (expectedETag != _changeVector)
                throw new InconsistentStateException(
                    $"The ETag of the transactional state of grain {_grainId} is not the one from its last load or store.", _changeVector, expectedETag);

            try
            {
                using var session = OpenSession();
                var document = await ApplyChangesAsync(session, metadata, statesToPrepare ?? [], commitUpTo, abortAfter);
                _changeVector = await SaveAsync(session, document, expectedETag);
                _document = document;
                return _changeVector;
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

        private IAsyncDocumentSession OpenSession() =>
            _documentStore.OpenAsyncSession(new SessionOptions
            {
                Database = _databaseName,
                TransactionMode = _useClusterWideTransactions ? TransactionMode.ClusterWide : TransactionMode.SingleNode
            });

        // The ETag is the main document's change vector; in cluster-wide mode it contains the index of the document's atomic guard.
        private async Task<string> SaveAsync(IAsyncDocumentSession session, TransactionalState document, string? expectedETag)
        {
            await session.StoreAsync(document, changeVector: expectedETag ?? string.Empty, _documentId);

            // A cluster-wide session refuses to check a change vector that we pass. This call keeps it in the session, as if the
            // document had been loaded, so RavenDB checks the atomic guard with it. The client doesn't document this behavior.
            if (_useClusterWideTransactions)
                await session.StoreAsync(document, _documentId);

            await session.SaveChangesAsync();
            return session.Advanced.GetChangeVectorFor(document);
        }

        // Logs a RavenDB failure and returns it as an OrleansException, like the other providers in this package.
        private OrleansException Failure(string operation, Exception exception)
        {
            _logger.LogError(exception, "RavenDB transactional state {Operation} failed for grain {GrainId}", operation, _grainId);
            return new OrleansException(
                $"RavenDB transactional state {operation} failed for grain {_grainId}.", PlainException.From(exception));
        }

        private string GetVersionId(long sequenceId) => $"{_idPrefix}/{sequenceId:D19}${_idHash}";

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

            // A version that is prepared again already has a document, and the session must know its atomic guard to overwrite it.
            var replacedIds = statesToPrepare
                .Where(state => _document.Versions.ContainsKey(state.SequenceId))
                .Select(state => GetVersionId(state.SequenceId));
            var replaced = await session.LoadAsync<TransactionalStateVersion>(replacedIds);

            foreach (var state in statesToPrepare)
            {
                var id = GetVersionId(state.SequenceId);
                var version = replaced.GetValueOrDefault(id) ?? new TransactionalStateVersion();
                version.Value = JObject.FromObject(state, _orleansJson);
                await session.StoreAsync(version, id);
                document.Versions[state.SequenceId] = id;
            }

            foreach (var (sequenceId, id) in _document.Versions)
            {
                if (document.Versions.ContainsKey(sequenceId))
                    continue; // prepared again: its document is overwritten

                var isOld = sequenceId < committedId;
                var isAborted = sequenceId > abortAfter;
                if (isOld || isAborted)
                    session.Delete(id);
                else
                    document.Versions.Add(sequenceId, id);
            }

            return document;
        }
    }
}
