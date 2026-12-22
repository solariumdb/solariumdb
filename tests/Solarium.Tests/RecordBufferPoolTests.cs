using Solarium.Engine;

namespace Solarium.Tests;

/// <summary>The buffers of large WAL records: which one a writer gets, how many the pool keeps, and of what length.</summary>
public sealed class RecordBufferPoolTests
{
    private const int Kilobyte = 1024;

    [Fact]
    public void A_returned_buffer_serves_the_next_record_that_fits_in_it()
    {
        RecordBufferPool pool = new(2048 * Kilobyte);

        byte[] first = pool.Rent(676 * Kilobyte);
        Assert.InRange(first.Length, 676 * Kilobyte, 740 * Kilobyte);
        pool.Return(first);

        // Records of about the same size, and shorter ones.
        foreach (int length in new[] { 700 * Kilobyte, 676 * Kilobyte, 65 * Kilobyte })
        {
            byte[] next = pool.Rent(length);
            Assert.Same(first, next);
            pool.Return(next);
        }
    }

    [Fact]
    public void A_rented_buffer_is_not_given_to_another_writer()
    {
        RecordBufferPool pool = new(2048 * Kilobyte);
        pool.Return(pool.Rent(100 * Kilobyte));

        byte[] one = pool.Rent(100 * Kilobyte);
        byte[] other = pool.Rent(100 * Kilobyte);

        Assert.NotSame(one, other);
    }

    [Fact]
    public void A_rent_takes_the_shortest_buffer_that_fits()
    {
        RecordBufferPool pool = new(2048 * Kilobyte);
        byte[] middle = pool.Rent(512 * Kilobyte), longest = pool.Rent(1024 * Kilobyte), shortest = pool.Rent(128 * Kilobyte);
        pool.Return(middle);
        pool.Return(longest);
        pool.Return(shortest);

        Assert.Equal([shortest, middle, longest], pool.Kept());
        Assert.Same(middle, pool.Rent(200 * Kilobyte));
        Assert.Same(shortest, pool.Rent(100 * Kilobyte));
        Assert.Same(longest, pool.Rent(100 * Kilobyte));
    }

    [Fact]
    public void Records_that_grow_leave_one_buffer_per_writer_not_one_per_length()
    {
        RecordBufferPool pool = new(2048 * Kilobyte);
        for (int length = 65 * Kilobyte; length <= 2048 * Kilobyte; length += 33 * Kilobyte)
            pool.Return(pool.Rent(length));

        Assert.Equal(2048 * Kilobyte, Assert.Single(pool.Kept()).Length);
    }

    [Fact]
    public void The_pool_keeps_a_bounded_number_of_buffers()
    {
        RecordBufferPool pool = new(2048 * Kilobyte);
        byte[][] rented = [.. Enumerable.Range(0, RecordBufferPool.MaxKept + 5).Select(_ => pool.Rent(100 * Kilobyte))];
        foreach (byte[] buffer in rented)
            pool.Return(buffer);

        Assert.Equal(RecordBufferPool.MaxKept, pool.Kept().Distinct().Count());
        Assert.Equal(RecordBufferPool.MaxKept, pool.Kept().Length);
    }

    [Fact]
    public void A_record_above_the_longest_kept_buffer_gets_an_array_of_its_own()
    {
        RecordBufferPool pool = new(1000 * Kilobyte);

        // The rounded length of a new buffer stops at the longest that the pool keeps.
        byte[] longest = pool.Rent((1000 * Kilobyte) - 1);
        Assert.Equal(1000 * Kilobyte, longest.Length);
        pool.Return(longest);

        byte[] above = pool.Rent((1000 * Kilobyte) + 1);
        Assert.Equal((1000 * Kilobyte) + 1, above.Length);
        pool.Return(above);

        Assert.Same(longest, Assert.Single(pool.Kept()));
    }
}
