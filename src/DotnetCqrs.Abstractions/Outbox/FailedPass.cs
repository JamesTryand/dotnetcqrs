namespace DotnetCqrs.Outbox;

/// <summary>How long an outbox worker waits after a pass that failed around the work itself (the database away):
/// 1 s, 2 s, 4 s ... at most a minute. It cannot know what is due, so it may neither stop nor sleep until new work
/// wakes it.</summary>
internal static class FailedPass
{
    public static TimeSpan Wait(int failures) => TimeSpan.FromSeconds(Math.Min(Math.Pow(2, Math.Min(failures - 1, 6)), 60));
}
