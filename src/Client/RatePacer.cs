using System;
using System.Diagnostics;
using System.Threading;

namespace Minerva.Client;

/// <summary>
/// Open-loop pacer. Invokes a callback at a target rate using an absolute-deadline
/// schedule (intended time of tick k = start + k / rate) so scheduling jitter does
/// not accumulate into drift. Single-threaded: the callback runs on the calling thread.
/// </summary>
public sealed class RatePacer
{
    private readonly double _ratePerSecond;

    public RatePacer(double ratePerSecond)
    {
        if (ratePerSecond <= 0)
            throw new ArgumentOutOfRangeException(nameof(ratePerSecond));
        _ratePerSecond = ratePerSecond;
    }

    /// <summary>
    /// Invokes <paramref name="onTick"/> once per scheduled transaction at the target
    /// rate until <paramref name="ct"/> is cancelled. <paramref name="onTick"/> must be
    /// cheap (it should kick off a fire-and-forget send, not block).
    /// </summary>
    public void Run(Action onTick, CancellationToken ct)
    {
        double intervalTicks = Stopwatch.Frequency / _ratePerSecond;
        var sw = Stopwatch.StartNew();
        long tick = 0;

        while (!ct.IsCancellationRequested)
        {
            long deadline = (long)(tick * intervalTicks);
            long remaining = deadline - sw.ElapsedTicks;

            if (remaining > 0)
            {
                double remainingMs = remaining * 1000.0 / Stopwatch.Frequency;
                if (remainingMs > 2.0)
                {
                    // Coarse wait that also wakes promptly on cancellation.
                    if (ct.WaitHandle.WaitOne((int)(remainingMs - 1)))
                        break;
                }
                else
                {
                    Thread.SpinWait(50); // sub-millisecond busy wait
                }
                continue;
            }

            onTick();
            tick++;
        }
    }
}
