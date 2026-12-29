using System.Security.Cryptography;
using System.Text;
using Orleans;
using Orleans.Runtime;
using Orleans.Transactions;
using Newtonsoft.Json.Linq;
using Raven.Client;
using UnitTests.Grains;
using UnitTests.Infrastructure;
using Xunit;

namespace UnitTests;

/// <summary>
/// Runs Orleans transactions on a two-silo cluster with the RavenDB transactional state storage.
/// </summary>
public class RavenDbTransactionsClusterTests : IClassFixture<RavenDbTransactionsClusterFixture>
{
    private static readonly TimeSpan CommitTimeout = TimeSpan.FromSeconds(15);

    private readonly RavenDbTransactionsClusterFixture _fixture;

    public RavenDbTransactionsClusterTests(RavenDbTransactionsClusterFixture fixture)
    {
        _fixture = fixture;
    }

    [Fact]
    public async Task Transfer_MovesMoneyBetweenAccounts()
    {
        var (from, to) = (NewAccount(), NewAccount());
        await Account(from).Deposit(100);

        await Transfer(from, to, 30);

        Assert.Equal(70, await StoredBalance(from));
        Assert.Equal(30, await StoredBalance(to));
    }

    [Fact]
    public async Task FailedTransfer_ChangesNeitherAccount()
    {
        var (from, to) = (NewAccount(), NewAccount());
        await Account(from).Deposit(100);

        // The withdraw fails, so the deposit that ran in the same transaction must not be committed either.
        await Assert.ThrowsAnyAsync<Exception>(() => Transfer(from, to, 500));

        Assert.Equal(100, await StoredBalance(from));
        Assert.Equal(0, await StoredBalance(to));
    }

    [Fact]
    public async Task ConcurrentTransfers_KeepTheTotal()
    {
        var (from, to) = (NewAccount(), NewAccount());
        await Account(from).Deposit(100);

        // Transfers that conflict may abort; whatever commits must move money, never create or lose it.
        var results = await Task.WhenAll(Enumerable.Range(0, 20).Select(async _ =>
        {
            try
            {
                await Transfer(from, to, 1);
                return true;
            }
            catch (OrleansTransactionException)
            {
                return false;
            }
        }));
        var committed = results.Count(result => result);

        Assert.True(committed > 0, "No transfer committed.");
        Assert.Equal(100 - committed, await StoredBalance(from));
        Assert.Equal(committed, await StoredBalance(to));
    }

    [Fact]
    public async Task CommittedBalance_IsStoredInItsVersionDocument()
    {
        var cancellationToken = TestContext.Current.CancellationToken;
        // RavenDB would replace a document ID that ends with '|'.
        var account = NewAccount() + "|";
        await Account(account).Deposit(100);

        var grainId = Account(account).GetGrainId();
        var idPrefix = $"TransactionalStates/{_fixture.HostedCluster.Options.ServiceId}/{grainId}/{BankAccountGrain.StateName}";
        var documentId = $"{idPrefix}${Convert.ToHexString(SHA256.HashData(Encoding.UTF8.GetBytes(idPrefix)))[..16]}";

        // Orleans may confirm the commit in a later store, so wait until the main document has a commit point.
        var deadline = DateTime.UtcNow + CommitTimeout;
        while (true)
        {
            using var session = _fixture.DocumentStore.OpenAsyncSession();
            var document = await session.LoadAsync<StoredAccountDocument>(documentId, cancellationToken);
            if (document?.CommittedSequenceId > 0)
            {
                var version = await session.LoadAsync<StoredVersionDocument>(
                    document.Versions[document.CommittedSequenceId], cancellationToken);

                // Plain JSON: a type name only where the declared type isn't enough, so none here.
                Assert.Equal("""{"Value":100}""", version.Value["State"]?.ToString(Newtonsoft.Json.Formatting.None));
                Assert.Equal("TransactionalStates", session.Advanced.GetMetadataFor(document)[Constants.Documents.Metadata.Collection]);
                Assert.Equal("TransactionalStateVersions", session.Advanced.GetMetadataFor(version)[Constants.Documents.Metadata.Collection]);
                return;
            }

            Assert.True(DateTime.UtcNow < deadline, $"Document {documentId} had no commit point within {CommitTimeout}.");
            await Task.Delay(100, cancellationToken);
        }
    }

    private static string NewAccount() => Guid.NewGuid().ToString("N");

    private IBankAccountGrain Account(string id) => _fixture.HostedCluster.GrainFactory.GetGrain<IBankAccountGrain>(id);

    // Deactivates the account first, so the balance comes from a new activation that loaded it from RavenDB, not from memory.
    private async Task<int> StoredBalance(string id)
    {
        await Account(id).Deactivate();
        return await Account(id).GetBalance();
    }

    private Task Transfer(string from, string to, int amount) =>
        _fixture.HostedCluster.GrainFactory.GetGrain<IMoneyTransferGrain>(0).Transfer(from, to, amount);

    // Only the fields this test reads; the rest of the stored documents is ignored.
    private sealed class StoredAccountDocument
    {
        public long CommittedSequenceId { get; set; }

        public Dictionary<long, string> Versions { get; set; } = [];
    }

    private sealed class StoredVersionDocument
    {
        public JObject Value { get; set; } = null!;
    }
}
