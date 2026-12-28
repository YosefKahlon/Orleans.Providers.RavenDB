using Newtonsoft.Json.Linq;

namespace Orleans.Providers.RavenDb.Transactions
{
    /// <summary>
    /// The RavenDB document that holds one version of a grain's transactional state, prepared or committed.
    /// </summary>
    internal sealed class TransactionalStateVersion
    {
        /// <summary>
        /// Orleans' <c>PendingTransactionState</c>, as Orleans' JSON.
        /// </summary>
        public JObject Value { get; set; } = null!;
    }
}
