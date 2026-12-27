using Newtonsoft.Json.Linq;

namespace Orleans.Providers.RavenDb.Transactions
{
    /// <summary>
    /// The RavenDB document that holds one grain's transactional state: one document, so that every store is a
    /// single atomic save and the document's change vector is the state's ETag.
    /// </summary>
    /// <remarks>
    /// The states and the metadata are kept as JSON written with Orleans' JSON settings, so Orleans types inside them (grain
    /// IDs, grain references) round-trip whatever serialization conventions the document store uses.
    /// </remarks>
    internal sealed class TransactionalStateDocument
    {
        /// <summary>
        /// The RavenDB collection of every transactional state document, whatever the state type.
        /// </summary>
        public const string CollectionName = "TransactionalStates";

        /// <summary>
        /// The sequence ID of <see cref="CommittedState"/>; 0 while nothing has been committed.
        /// </summary>
        public long CommittedSequenceId { get; set; }

        /// <summary>
        /// The last committed state, as Orleans' JSON; null while nothing has been committed.
        /// </summary>
        public JToken? CommittedState { get; set; }

        /// <summary>
        /// The prepared states that are not committed yet (Orleans' <c>PendingTransactionState</c>), in ascending sequence ID order.
        /// </summary>
        public List<JObject> PendingStates { get; set; } = [];

        /// <summary>
        /// Orleans' transaction metadata, as Orleans' JSON.
        /// </summary>
        public JObject Metadata { get; set; } = null!;
    }
}
