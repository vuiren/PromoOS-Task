using System.Collections.Concurrent;
using System.ComponentModel.DataAnnotations;
using System.ComponentModel.DataAnnotations.Schema;
using System.Text.Json;
using Microsoft.AspNetCore.Mvc;
using Microsoft.AspNetCore.Mvc.Testing;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Infrastructure;
using NUnit.Framework;
using NUnit.Framework.Internal;
using RabbitMQ.Client;
using RabbitMQ.Client.Exceptions;

namespace PromoOS
{
    public class Program
    {
        public static void Main(string[] args)
        {
            var builder = WebApplication.CreateBuilder(args);

            // Add services to the container.

            builder.Services.AddControllers();
            // Learn more about configuring OpenAPI at https://aka.ms/aspnet/openapi
            builder.Services.AddOpenApi();

            var connectionString = builder.Configuration.GetConnectionString("DefaultConnection");

            builder.Services.AddDbContext<AppDbContext>(options =>
                options.UseNpgsql(connectionString));

            builder.Services.AddSingleton(new ConnectionFactory
            {
                HostName = "host.docker.internal",
                UserName = "guest",
                Password = "guest",
            });

            builder.Services.AddHostedService<RabbitMqLifetimeService>();
            builder.Services.AddSingleton<RabbitMqPublisher>();

            var app = builder.Build();

            // Configure the HTTP request pipeline.
            if (app.Environment.IsDevelopment())
            {
                app.MapOpenApi();
            }

            app.UseHttpsRedirection();

            app.UseAuthorization();


            app.MapControllers();

            app.Run();
        }
    }

    #region TaskItemsController
    [ApiController]
    [Route("tasks")]
    public class TaskItemsController(AppDbContext dbContext, RabbitMqPublisher publisher, ILogger<TaskItemsController> logger) : ControllerBase
    {
        // GET /tasks
        [HttpGet]
        public async Task<ActionResult<TaskItem[]>> GetAll(CancellationToken cancellationToken)
        {
            return await dbContext.TaskItems.AsNoTracking().ToArrayAsync(cancellationToken);
        }

        // POST /tasks
        [HttpPost]
        public async Task<ActionResult<TaskItem>> Create(TaskItemCreateDto newTask, CancellationToken cancellationToken)
        {
            if (string.IsNullOrWhiteSpace(newTask.Title) || newTask.Title.Length > 200)
            {
                return BadRequest("Invalid title");
            }

            if (!Enum.IsDefined(newTask.Priority))
            {
                return BadRequest("Invalid priority value.");
            }

            var newTaskItem = new TaskItem
            {
                Id = Guid.NewGuid(),
                Title = newTask.Title,
                Priority = newTask.Priority,
                IsCompleted = false,
                CreatedAt = DateTime.UtcNow
            };

            await dbContext.TaskItems.AddAsync(newTaskItem, cancellationToken);
            await dbContext.SaveChangesAsync(cancellationToken);

            return CreatedAtAction(nameof(GetAll), newTaskItem); //Note: Should be GetById but an extra endpoint wont fit the requirements
        }

        [HttpPut("{id}/complete")]
        public async Task<ActionResult> Complete(Guid id, [FromHeader(Name = "X-Row-Version")] string rowVersionStr)
        {
            var record = await dbContext.TaskItems.FirstOrDefaultAsync(x => x.Id == id);
            if (record == null) return NotFound();
            if (record.IsCompleted) return Conflict("Task is already completed");

            if (string.IsNullOrEmpty(rowVersionStr) || !uint.TryParse(rowVersionStr, out uint originalVersion))
                return BadRequest("X-Row-Version header is required and must be a valid version number.");

            dbContext.Entry(record).Property(x => x.RowVersion).OriginalValue = originalVersion;


            record.CompletedAt = DateTime.UtcNow;
            record.IsCompleted = true;

            try
            {
                await dbContext.SaveChangesAsync();
            }
            catch (DbUpdateConcurrencyException)
            {
                // Someone else modified the task between our read and write
                return Conflict(new
                {
                    message = "Task was modified by another request. Please retry.",
                    hint = "Fetch the latest version and re-send with the updated X-Row-Version"
                });
            }

            publisher.PublishInBackground(new
            {
                taskId = record.Id,
                title = record.Title,
                completedAt = record.CompletedAt,
                priority = record.Priority.ToString()
            });

            return Ok();
        }

        // DELETE /tasks/{id}
        [HttpDelete("{id}")]
        public async Task<ActionResult> Delete(Guid id)
        {
            var record = await dbContext.TaskItems.FirstOrDefaultAsync(x => x.Id == id);
            if (record != null)
            {
                dbContext.TaskItems.Remove(record);
                await dbContext.SaveChangesAsync();
            }
            else
            {
                return NotFound();
            }

            return Ok();
        }
    }
    #endregion

    #region Models
    public enum Priority
    {
        Low, Medium, High
    }

    public class TaskItemCreateDto
    {
        public required string Title { get; set; }
        public Priority Priority { get; set; } = Priority.Medium;
    }

    public class TaskItem
    {
        public Guid Id { get; set; }
        public required string Title { get; set; } //must be not null or empty. MaxLength is 200 symbols. Validation is inside of the endpoint tasks/Create
        public bool IsCompleted { get; set; }
        public DateTimeOffset CreatedAt { get; set; }
        public DateTimeOffset? CompletedAt { get; set; } // когда завершили
        public Priority Priority { get; set; } = Priority.Medium;

        [Timestamp]
        [Column("xmin", TypeName = "xid")] //Note: postgre specific
        public uint RowVersion { get; set; }
    }
    #endregion

    #region AppContext
    public class AppDbContext(DbContextOptions<AppDbContext> options) : DbContext(options)
    {
        public DbSet<TaskItem> TaskItems { get; set; }

        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.Entity<TaskItem>(entity =>
            {
                entity.Property(p => p.RowVersion)
                    .HasColumnName("xmin")
                    .HasColumnType("xid")
                    .ValueGeneratedOnAddOrUpdate()
                    .IsRowVersion();
            });
        }

    }
    #endregion

    #region Services
    public class RabbitMqLifetimeService(
        RabbitMqPublisher publisher,
        ILogger<RabbitMqLifetimeService> logger) : IHostedService
    {
        public Task StartAsync(CancellationToken cancellationToken) => Task.CompletedTask;

        public async Task StopAsync(CancellationToken cancellationToken)
        {
            await publisher.DrainAsync(TimeSpan.FromSeconds(5));
            logger.LogInformation("RabbitMQ shutdown complete.");
        }
    }

    public class RabbitMqPublisher(ConnectionFactory factory, ILogger<RabbitMqPublisher> logger) : IAsyncDisposable
    {
        private IConnection? _connection;
        private IChannel? _channel;
        private readonly SemaphoreSlim _gate = new(1, 1);
        private readonly ConcurrentDictionary<Task, byte> _inFlight = new();

        // Fire-and-forget, but tracked and error-swallowed
        public void PublishInBackground(object message)
        {
            var task = PublishSafeAsync(message);
            _inFlight.TryAdd(task, 0);
            _ = task.ContinueWith(t => _inFlight.TryRemove(t, out _),
                CancellationToken.None,
                TaskContinuationOptions.ExecuteSynchronously,
                TaskScheduler.Default);
        }

        public async Task DrainAsync(TimeSpan timeout)
        {
            var pending = _inFlight.Keys.ToArray();
            if (pending.Length == 0) return;

            try
            {
                await Task.WhenAll(pending).WaitAsync(timeout);
            }
            catch (TimeoutException)
            {
                logger.LogWarning("Shutdown drain timed out with {Count} publish(es) still in flight.",
                    _inFlight.Count);
            }
        }

        public virtual async Task PublishTaskCompletedAsync(object message)
        {
            try
            {
                var channel = await GetChannelAsync();
                var body = JsonSerializer.SerializeToUtf8Bytes(message);
                await channel.BasicPublishAsync(
                    exchange: "task.events",
                    routingKey: "task.completed",
                    body: body
                );
            }
            catch (Exception ex) when (ex is AlreadyClosedException or OperationInterruptedException)
            {
                _channel = null; // force recreation next time
                throw;
            }
        }

        public async ValueTask DisposeAsync()
        {
            if (_channel is not null) await _channel.DisposeAsync();
            if (_connection is not null)
            {
                await _connection.CloseAsync();
                await _connection.DisposeAsync();
            }
            _gate.Dispose();
            GC.SuppressFinalize(this);
        }

        private async Task<IChannel> GetChannelAsync()
        {
            if (_channel is { IsOpen: true }) return _channel;   // fast path, no lock

            await _gate.WaitAsync();
            try
            {
                if (_channel is { IsOpen: true }) return _channel; // re-check under lock

                if (_connection is not { IsOpen: true })
                    _connection = await factory.CreateConnectionAsync(); // may throw if broker down

                _channel = await _connection.CreateChannelAsync();
                await _channel.ExchangeDeclareAsync(
                    exchange: "task.events",
                    type: ExchangeType.Topic,
                    durable: true);

                return _channel;
            }
            finally
            {
                _gate.Release();
            }
        }

        private async Task PublishSafeAsync(object message)
        {
            try
            {
                await this.PublishTaskCompletedAsync(message);
            }
            catch (Exception ex)
            {
                logger.LogWarning(ex, "Failed to publish task.completed event to RabbitMQ. Message: {Message}",
                    JsonSerializer.Serialize(message));
            }
        }
    }

    #endregion

    #region Tests
    //WARNING: The csproj should be configured in a specific way to run the tests. Check csproj in git repository for reference
    public class TestWebAppFactory : WebApplicationFactory<Program>
    {
        public FakeRabbitMqPublisher FakePublisher { get; } = new();
        private readonly string _dbName = Guid.NewGuid().ToString();

        protected override void ConfigureWebHost(IWebHostBuilder builder)
        {
            builder.ConfigureServices(services =>
            {
                // Remove every existing descriptor related to AppDbContext's configuration,
                // not just DbContextOptions<AppDbContext> — EF Core 8+ also registers
                // IDbContextOptionsConfiguration<AppDbContext> separately, and that one
                // still holds the original UseNpgsql(...) call if left in place.
                var descriptorsToRemove = services
                    .Where(d =>
                        d.ServiceType == typeof(DbContextOptions<AppDbContext>) ||
                        d.ServiceType == typeof(DbContextOptions) ||
                        (d.ServiceType.IsGenericType &&
                         d.ServiceType.GetGenericTypeDefinition() == typeof(IDbContextOptionsConfiguration<>) &&
                         d.ServiceType.GenericTypeArguments[0] == typeof(AppDbContext)))
                    .ToList();

                foreach (var descriptor in descriptorsToRemove)
                {
                    services.Remove(descriptor);
                }

                services.AddDbContext<AppDbContext>(options =>
                    options.UseInMemoryDatabase(_dbName));

                var pubDescriptor = services.Single(
                    d => d.ServiceType == typeof(RabbitMqPublisher));
                services.Remove(pubDescriptor);

                services.AddSingleton<RabbitMqPublisher>(FakePublisher);
            });
        }
    }

    public class FakeRabbitMqPublisher : RabbitMqPublisher
    {
        public FakeRabbitMqPublisher() : base(null!, null!) { }

        public List<string> PublishedMessages { get; } = [];

        public override async Task PublishTaskCompletedAsync(object message)
        {
            var json = JsonSerializer.Serialize(message);
            PublishedMessages.Add(json);
            await Task.CompletedTask;
        }
    }

    [TestFixture]
    public class TaskCompletionTests
    {
        private TestWebAppFactory _factory = null!;
        private HttpClient _client = null!;

        [SetUp]
        public void SetUp()
        {
            _factory = new TestWebAppFactory();
            _client = _factory.CreateClient();
        }

        [TearDown]
        public void TearDown()
        {
            _client.Dispose();
            _factory.Dispose();
        }

        [Test]
        public async Task Complete_Task_Publishes_Message_To_RabbitMQ()
        {
            // ── Act: 1. Craeate Task ───────────────────────────────────────────
            var createResp = await _client.PostAsJsonAsync("/tasks", new
            {
                Title = "Buy groceries"
            });

            Assert.That((int)createResp.StatusCode, Is.EqualTo(201));

            var created = await createResp.Content.ReadFromJsonAsync<TaskItem>();
            Assert.That(created, Is.Not.Null);
            if (created == null) return; //Note: to silence the created might be a null warning

            // ── Act: 2. Complete Task ─────────────────────────────────────────
            var request = new HttpRequestMessage(
                    HttpMethod.Put, $"/tasks/{created.Id}/complete");
            request.Headers.Add("X-Row-Version", created.RowVersion.ToString());

            var completeResp = await _client.SendAsync(request);
            Assert.That((int)completeResp.StatusCode, Is.EqualTo(200));

            // ── Assert: FakePublisher test ─────────────────────────
            Assert.That(_factory.FakePublisher.PublishedMessages, Has.Count.EqualTo(1));

            var json = _factory.FakePublisher.PublishedMessages[0];
            using var doc = JsonDocument.Parse(json);
            var root = doc.RootElement;

            Assert.Multiple(() =>
            {
                Assert.That(root.GetProperty("taskId").GetString(),
                    Is.EqualTo(created.Id.ToString()));

                Assert.That(root.GetProperty("priority").GetString(),
                    Is.EqualTo(Priority.Medium.ToString()));

                Assert.That(root.TryGetProperty("completedAt", out _),
                    Is.True);
            });
        }
    }
    #endregion
}
