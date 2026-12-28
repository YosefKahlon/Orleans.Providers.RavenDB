using Newtonsoft.Json.Linq;

namespace Orleans.Providers.RavenDb.Transactions
{
    /// <summary>
    /// The main RavenDB document of one grain's transactional state: the commit point and the list of saved versions. Every
    /// store changes it, so its change vector is the state's ETag.
    /// </summary>
    /// <remarks>
    /// The metadata here and the states in <see cref="TransactionalStateVersion"/> are kept as JSON written with Orleans' JSON
    /// settings, so Orleans types inside them (grain IDs, grain references) round-trip whatever serialization conventions the
    /// document store uses.
    /// </remarks>
    internal sealed class TransactionalState
    {
        /// <summary>
        /// The sequence ID of the committed version; 0 while nothing has been committed.
        /// </summary>
        public long CommittedSequenceId { get; set; }

        /// <summary>
        /// The document ID of every saved <see cref="TransactionalStateVersion"/>, by sequence ID: the committed version and
        /// the prepared versions above it.
        /// </summary>
        public Dictionary<long, string> Versions { get; set; } = [];

        /// <summary>
        /// Incremented by every store: gives the versions it saves new document IDs, and changes this document's change vector.
        /// </summary>
        public long Revision { get; set; }

        /// <summary>
        /// Orleans' transaction metadata, as Orleans' JSON.
        /// </summary>
        public JObject Metadata { get; set; } = null!;
    }
}
