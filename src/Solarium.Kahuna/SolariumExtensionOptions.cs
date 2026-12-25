using System.Globalization;
using Solarium.IoUring;
using Solarium.Kommander;
using Solarium.Storage;

namespace Solarium.Kahuna;

/// <summary>
/// The settings a Kahuna node gives the Solarium engine with <c>--extension-option</c>, which reach the providers in
/// the <c>ExtensionOptions</c> of their contexts. The keys start with <c>solarium.</c>; a provider refuses one it
/// does not know, so a misspelled setting fails the open instead of being ignored.
/// </summary>
internal static class SolariumExtensionOptions
{
    /// <summary>
    /// The storage environment of the node's Solarium WAL and store: <c>default</c> (the default) or <c>io_uring</c>,
    /// Linux only.
    /// </summary>
    public const string EnvironmentKey = "solarium.environment";

    /// <summary>
    /// The zeros that the node's Solarium WAL keeps after its last record, in MiB
    /// (<see cref="SolariumWalOptions.WalFillAheadBytes"/>, whose default applies without the setting): a whole
    /// number, 0 for none. The store does not use it.
    /// </summary>
    public const string WalFillAheadKey = "solarium.wal-fill-ahead-mb";

    private const string Prefix = "solarium.";

    // One io_uring environment, and so one reactor thread, for every Solarium database of the process. It lives as
    // long as the process: the databases close their files, and the reactor thread is a background thread.
    private static readonly Lazy<IoUringStorageEnvironment> IoUring = new(() => new IoUringStorageEnvironment(), LazyThreadSafetyMode.ExecutionAndPublication);

    /// <summary>
    /// The storage environment that <paramref name="options"/> choose: the default environment when they name none,
    /// or the process's io_uring environment for <c>io_uring</c>.
    /// </summary>
    /// <exception cref="ArgumentException">A <c>solarium.</c> key is unknown, or the environment is neither <c>default</c> nor <c>io_uring</c>.</exception>
    /// <exception cref="PlatformNotSupportedException">The options choose io_uring, and this machine cannot create an io_uring ring.</exception>
    public static IStorageEnvironment Environment(IReadOnlyDictionary<string, string> options)
    {
        foreach (string key in options.Keys)
            if (key.StartsWith(Prefix, StringComparison.Ordinal) && key != EnvironmentKey && key != WalFillAheadKey)
                throw new ArgumentException($"--extension-option {key} is not a Solarium setting; the settings are {EnvironmentKey} and {WalFillAheadKey}.", nameof(options));

        if (!options.TryGetValue(EnvironmentKey, out string? environment) || environment == "default")
            return DefaultStorageEnvironment.Instance;

        if (environment != "io_uring")
            throw new ArgumentException($"--extension-option {EnvironmentKey}={environment} is not an environment; use default or io_uring.", nameof(options));

        if (!IoUring.IsValueCreated && !IoUringStorageEnvironment.IsSupported())
            throw new PlatformNotSupportedException($"--extension-option {EnvironmentKey}=io_uring needs Linux with io_uring, and this machine cannot create an io_uring ring.");

        return IoUring.Value;
    }

    /// <summary>The bytes of <see cref="WalFillAheadKey"/> in <paramref name="options"/>, or null when they do not name it.</summary>
    /// <exception cref="ArgumentException">The value is not a whole number of MiB.</exception>
    public static long? WalFillAheadBytes(IReadOnlyDictionary<string, string> options)
    {
        if (!options.TryGetValue(WalFillAheadKey, out string? text))
            return null;

        if (!int.TryParse(text, NumberStyles.None, CultureInfo.InvariantCulture, out int mebibytes))
            throw new ArgumentException($"--extension-option {WalFillAheadKey}={text} is not a whole number of MiB.", nameof(options));

        return (long)mebibytes << 20;
    }
}
