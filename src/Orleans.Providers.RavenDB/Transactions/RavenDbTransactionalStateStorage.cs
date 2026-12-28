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

        private readonly IDocumentStore _documentStore;
        private readonly string _databaseName;
        private readonly string _documentId;
        private readonly GrainId _grainId;
        private readonly bool _useClusterWideTransactions;
        private readonly JsonSerializer _orleansJson;
        private readonly ILogger _logger;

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
            _grainId = grainId;
            _useClusterWideTransactions = useClusterWideTransactions;
            _orleansJson = orleansJson;
            _logger = logger;
        }

        /// <inheritdoc />
        public async Task<TransactionalStorageLoadResponse<TState>> Load()
        {
            try
            {
                using var session = OpenSession();
                if (_useClusterWideTransactions)
                    await EnsureNextReadIsCurrentAsync(session);

                // One request reads the main document and the versions it lists.
                var document = await session.LoadAsync<TransactionalState>(
                    _documentId, include => include.IncludeDocuments(x => x.Versions.Values));
                if (document == null)
                    return new TransactionalStorageLoadResponse<TState>();

                var documents = await session.LoadAsync<TransactionalStateVersion>(document.Versions.Values);
                if (documents.Values.Contains(null))
                    throw new InvalidOperationException($"A version document of '{_documentId}' is missing.");

                var versions = documents.Values
                    .Select(version => version.Value.ToObject<PendingTransactionState<TState>>(_orleansJson)!)
                    .OrderBy(version => version.SequenceId)
                    .ToList();

                var etag = session.Advanced.GetChangeVectorFor(document);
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

            try
            {
                using var session = OpenSession();

                // A cluster-wide session doesn't accept a change vector on store, so compare it here. A null ETag means
                // the caller saw no document, so any existing document is a conflict, with or without an atomic guard.
                var document = await session.LoadAsync<TransactionalState>(_documentId);
                var storedETag = document == null ? null : session.Advanced.GetChangeVectorFor(document);
                if (storedETag != expectedETag)
                    throw new InconsistentStateException(
                        $"Transactional state of grain {_grainId} was changed since it was loaded.", storedETag, expectedETag);

                if (document == null)
                {
                    document = new TransactionalState();
                    await session.StoreAsync(document, _documentId);
                }

                await ApplyChangesAsync(session, document, metadata, statesToPrepare ?? [], commitUpTo, abortAfter);

                await session.SaveChangesAsync();
                return session.Advanced.GetChangeVectorFor(document);
            }
            catch (ConcurrencyException ex)
            {
                _logger.LogWarning(ex, "Concurrency conflict storing the transactional state of grain {GrainId}", _grainId);
                throw new InconsistentStateException(
                    $"Transactional state of grain {_grainId} was changed since it was loaded: {ex.Message}",
                    PlainException.From(ex));
            }
            catch (Exception ex) when (ex is not (OperationCanceledException or InconsistentStateException))
            {
                throw Failure("store", ex);
            }
        }

        // Cluster-wide: the main document's atomic guard makes a save fail if any node changed the document after the
        // session loaded it. Single-node: Writes mode makes this node reject the save in that case.
        private IAsyncDocumentSession OpenSession() =>
            _documentStore.OpenAsyncSession(_useClusterWideTransactions
                ? new SessionOptions { Database = _databaseName, TransactionMode = TransactionMode.ClusterWide }
                : new SessionOptions { Database = _databaseName, OptimisticConcurrencyMode = OptimisticConcurrencyMode.Writes });

        // One node answers a read, and it can lag behind the cluster and miss a committed store. Deleting a document that
        // never exists changes nothing, but it is a cluster-wide write: the session's next read waits until its node has
        // applied it, and with it every store committed before it.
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

        // Adds one store to the session, so that one save applies all of it: moves the commit point, deletes the versions
        // below it and the aborted ones, and saves the prepared versions.
        private async Task ApplyChangesAsync(
            IAsyncDocumentSession session,
            TransactionalState document,
            TransactionalStateMetaData metadata,
            List<PendingTransactionState<TState>> statesToPrepare,
            long? commitUpTo,
            long? abortAfter)
        {
            document.Metadata = JObject.FromObject(metadata, _orleansJson);
            document.Revision++;

            var committedId = commitUpTo ?? document.CommittedSequenceId;
            document.CommittedSequenceId = committedId;

            foreach (var (sequenceId, id) in document.Versions)
            {
                var isOld = sequenceId < committedId;
                var isAborted = sequenceId > committedId && sequenceId > abortAfter;
                if (isOld || isAborted)
                {
                    session.Delete(id);
                    document.Versions.Remove(sequenceId);
                }
            }

            foreach (var state in statesToPrepare)
            {
                if (document.Versions.TryGetValue(state.SequenceId, out var replacedId))
                    session.Delete(replacedId);

                // The revision makes the ID new, so a version document is never overwritten. The part after '$' keeps the
                // versions on the main document's shard.
                var id = $"{state.SequenceId}-{document.Revision}${_documentId}";
                var version = new TransactionalStateVersion { Value = JObject.FromObject(state, _orleansJson) };
                await session.StoreAsync(version, id);
                document.Versions[state.SequenceId] = id;
            }

            if (commitUpTo != null && document.Versions.ContainsKey(committedId) == false)
                throw new InvalidOperationException(
                    $"Cannot commit up to sequence ID {committedId}: no prepared state has that sequence ID.");
        }
    }
}
