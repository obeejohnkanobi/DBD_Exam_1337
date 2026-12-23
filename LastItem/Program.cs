using Microsoft.EntityFrameworkCore;

const string Connection = "Host=localhost;Port=5433;Database=lastitem;Username=lastitem;Password=lastitem";
const int Runs = 20;

try
{
    await RunExperimentAsync("Check-then-update", ReserveNaiveAsync);
    await RunExperimentAsync("Conditional update", ReserveConditionalAsync);
    return 0;
}
catch (Exception e) when (e is not OutOfMemoryException)
{
    Console.Error.WriteLine($"Experiment failed: {e.Message}");
    return 1;
}

// Runs one strategy many times with two customers and one console.
static async Task RunExperimentAsync(string name, Func<Gate, Task<bool>> reserve)
{
    var outcomes = new Dictionary<string, int>();
    for (int run = 0; run < Runs; run++)
    {
        await ResetAsync();
        var gate = new Gate(2);
        bool[] results = await Task.WhenAll(reserve(gate), reserve(gate));

        await using var db = new ShopDbContext(Connection);
        int stock = await db.Products.Where(p => p.Id == 1).Select(p => p.Stock).SingleAsync();
        string outcome = $"reservations={results.Count(r => r)}, final stock={stock}";
        outcomes[outcome] = outcomes.GetValueOrDefault(outcome) + 1;
    }

    foreach (var (outcome, count) in outcomes)
    {
        Console.WriteLine($"{name}: {outcome} in {count}/{Runs} runs");
    }
}

static async Task ResetAsync()
{
    await using var db = new ShopDbContext(Connection);
    await db.Database.ExecuteSqlRawAsync("""
        DROP TABLE IF EXISTS products;
        CREATE TABLE products (
            id    int  PRIMARY KEY,
            name  text NOT NULL,
            stock int  NOT NULL
        );
        INSERT INTO products (id, name, stock) VALUES (1, 'Game console', 1);
        """);
}

// The problem: the decision is based on a value that may be outdated.
static async Task<bool> ReserveNaiveAsync(Gate gate)
{
    await using var db = new ShopDbContext(Connection);
    await using var tx = await db.Database.BeginTransactionAsync();
    int stock = await db.Products.Where(p => p.Id == 1).Select(p => p.Stock).SingleAsync();

    await gate.ArriveAsync(); // Both customers have now read the stock.

    if (stock <= 0)
    {
        return false;
    }

    await db.Database.ExecuteSqlInterpolatedAsync($"UPDATE products SET stock = stock - 1 WHERE id = 1");
    await tx.CommitAsync();
    return true;
}

// The solution: check and update in one statement.
static async Task<bool> ReserveConditionalAsync(Gate gate)
{
    await using var db = new ShopDbContext(Connection);
    await using var tx = await db.Database.BeginTransactionAsync();

    await gate.ArriveAsync(); // Both transactions are now open.

    int rows = await db.Database.ExecuteSqlInterpolatedAsync(
        $"UPDATE products SET stock = stock - 1 WHERE id = 1 AND stock > 0");
    await tx.CommitAsync();
    return rows == 1;
}

// Makes every participant wait until all of them have arrived.
public sealed class Gate
{
    private readonly TaskCompletionSource _allArrived = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private int _remaining;

    public Gate(int participants)
    {
        _remaining = participants;
    }

    public Task ArriveAsync()
    {
        if (Interlocked.Decrement(ref _remaining) == 0)
        {
            _allArrived.SetResult();
        }

        return _allArrived.Task.WaitAsync(TimeSpan.FromSeconds(10));
    }
}

public class Product
{
    public int Id { get; set; }
    public string Name { get; set; } = "";
    public int Stock { get; set; }
}

public class ShopDbContext : DbContext
{
    private readonly string _connection;

    public ShopDbContext(string connection)
    {
        _connection = connection;
    }

    public DbSet<Product> Products => Set<Product>();

    protected override void OnConfiguring(DbContextOptionsBuilder options)
    {
        options.UseNpgsql(_connection);
    }

    protected override void OnModelCreating(ModelBuilder modelBuilder)
    {
        modelBuilder.Entity<Product>(entity =>
        {
            entity.ToTable("products");
            entity.HasKey(p => p.Id);
            entity.Property(p => p.Id).HasColumnName("id");
            entity.Property(p => p.Name).HasColumnName("name");
            entity.Property(p => p.Stock).HasColumnName("stock");
        });
    }
}