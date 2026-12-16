using EFCore.Kusto.ConformanceTests.Infrastructure;
using Xunit;

namespace EFCore.Kusto.ConformanceTests;

/// <summary>
/// The emulator fixtures of concurrently running test hosts (one per target framework) recreate the same tables,
/// so <see cref="EmulatorFixture"/> takes a machine-wide lock. These tests use a private lock file, never the real one,
/// which the emulator tests may be holding while these run. Run offline: no emulator needed.
/// </summary>
public class EmulatorLockTests
{
    [Fact]
    public async Task Second_owner_waits_until_the_first_one_releases()
    {
        var path = Path.Combine(Path.GetTempPath(), $"efcore-kusto-lock-test-{Guid.NewGuid():N}");
        try
        {
            var first = EmulatorFixture.AcquireEmulatorLock(path);
            var second = Task.Run(() => EmulatorFixture.AcquireEmulatorLock(path));

            await Task.Delay(1000);
            Assert.False(second.IsCompleted, "The second owner got in while the first still held the lock.");

            first.Dispose();
            using var acquired = await second.WaitAsync(TimeSpan.FromSeconds(10));
            Assert.NotNull(acquired);
        }
        finally
        {
            File.Delete(path);
        }
    }

    [Fact]
    public void Lock_is_free_again_after_release()
    {
        var path = Path.Combine(Path.GetTempPath(), $"efcore-kusto-lock-test-{Guid.NewGuid():N}");
        try
        {
            EmulatorFixture.AcquireEmulatorLock(path).Dispose();

            using var again = EmulatorFixture.AcquireEmulatorLock(path);
            Assert.NotNull(again);
        }
        finally
        {
            File.Delete(path);
        }
    }
}
