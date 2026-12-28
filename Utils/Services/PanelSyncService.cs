using System.Net;
using AppConfig = FeatherQuilld.Utils.Config.Config;
using AppLogger = FeatherQuilld.Utils.Logger.Logger;
using FeatherQuilld.Plugins.Events;
using FeatherQuilld.Utils.Logger;
using FeatherQuilld.Utils.Remote;
using FeatherQuilld.Utils.WebSpaces;

namespace FeatherQuilld.Utils.Services;

/// <summary>
/// Polls FeatherPanel for runtime config and health, reacting to maintenance mode.
/// Also reconciles local WebSpaces against the panel: spaces deleted upstream are
/// removed here so their proxy routes, mounts and data do not linger as zombies.
/// </summary>
public sealed class PanelSyncService : BackgroundService
{
    public static readonly TimeSpan DefaultPollInterval = TimeSpan.FromSeconds(60);

    /// <summary>
    /// Freshly created local spaces are never reconciled within this window —
    /// the panel row may not be committed/visible to the list endpoint yet.
    /// </summary>
    public static readonly TimeSpan ReconcileGracePeriod = TimeSpan.FromMinutes(2);

    private readonly AppConfig _config;
    private readonly DaemonState _state;
    private readonly IPanelClient _panelClient;
    private readonly WebSpaceStore? _webSpaces;
    private readonly AppLogger? _logger;
    private readonly IEventBus _events;
    private readonly SemaphoreSlim _syncLock = new(1, 1);

    public PanelSyncService(
        AppConfig config,
        DaemonState state,
        IPanelClient panelClient,
        WebSpaceStore? webSpaces = null,
        AppLogger? logger = null,
        IEventBus? events = null)
    {
        _config = config;
        _state = state;
        _panelClient = panelClient;
        _webSpaces = webSpaces;
        _logger = logger;
        _events = events.OrNoOp();
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        if (!_config.HasPanelCredentials())
        {
            _logger?.Info(LoggerTypes.Application, "Panel sync disabled no remote credentials configured.");
            return;
        }

        _logger?.Info(LoggerTypes.Application, $"Panel sync started (interval {DefaultPollInterval.TotalSeconds}s).");

        try
        {
            await SyncOnceAsync(stoppingToken);

            using var timer = new PeriodicTimer(DefaultPollInterval);
            while (await timer.WaitForNextTickAsync(stoppingToken))
                await SyncOnceAsync(stoppingToken);
        }
        catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
        {
            // Soft shutdown do not log as panel sync failure.
        }
    }

    public async Task SyncOnceAsync(CancellationToken cancellationToken = default)
    {
        if (!await _syncLock.WaitAsync(0, cancellationToken))
            return;

        try
        {
            var startedAt = DateTimeOffset.UtcNow;
            await _events.WithHooksAsync(
                new PanelSyncBeforeEvent { StartedAt = startedAt },
                err => new PanelSyncAfterEvent { StartedAt = startedAt, Error = err },
                async ct =>
                {
                    await SyncHealthAsync(ct);
                    await SyncConfigAsync(ct);
                    await ReconcileWebSpacesAsync(ct);
                },
                cancellationToken);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            _state.PanelReachable = false;
            _state.LastPanelError = ex.Message;
            _logger?.Warning(LoggerTypes.Application, $"Panel sync failed: {ex.Message}");
        }
        finally
        {
            _syncLock.Release();
        }
    }

    private async Task SyncHealthAsync(CancellationToken cancellationToken)
    {
        var health = await _panelClient.FetchHealthAsync(cancellationToken);
        _state.PanelReachable = true;
        _state.LastPanelError = null;
        _state.MaintenanceMode = health.Data?.Node?.MaintenanceMode ?? false;

        if (_state.MaintenanceMode)
            _logger?.Warning(LoggerTypes.Application, "Panel reports maintenance mode daemon marked unhealthy.");
    }

    private async Task SyncConfigAsync(CancellationToken cancellationToken)
    {
        var runtimeYaml = await _panelClient.FetchRuntimeConfigYamlAsync(cancellationToken);
        _config.MergeRuntimeYaml(runtimeYaml);
        _config.EnsureDirectories();
        _config.Save();
        _logger?.Info(LoggerTypes.Application, "Runtime config synced from panel.");
    }

    /// <summary>
    /// Deletes local WebSpaces the panel no longer knows about. The panel is
    /// authoritative: when its list cannot be fetched, nothing is deleted.
    /// </summary>
    private async Task ReconcileWebSpacesAsync(CancellationToken cancellationToken)
    {
        if (_webSpaces is null)
            return;

        IReadOnlyList<Guid> panelUuids;
        try
        {
            panelUuids = await _panelClient.FetchWebSpaceUuidsAsync(cancellationToken);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (HttpRequestException ex) when (ex.StatusCode == HttpStatusCode.NotFound)
        {
            // Older panels do not expose the list endpoint; skip quietly.
            _logger?.Debug(LoggerTypes.Application, "Panel webspace list endpoint unavailable; skipping reconcile.");
            return;
        }
        catch (Exception ex)
        {
            _logger?.Warning(LoggerTypes.Application, $"WebSpace reconcile skipped: {ex.Message}");
            return;
        }

        var known = new HashSet<Guid>(panelUuids);
        var cutoff = DateTimeOffset.UtcNow - ReconcileGracePeriod;

        foreach (var space in _webSpaces.List())
        {
            if (known.Contains(space.Uuid) || space.CreatedAt > cutoff)
                continue;

            try
            {
                _logger?.Warning(
                    LoggerTypes.Application,
                    $"WebSpace {space.Uuid} no longer exists on the panel; removing local copy (reconcile).");
                _webSpaces.Delete(space.Uuid);
            }
            catch (Exception ex)
            {
                _logger?.Warning(
                    LoggerTypes.Application,
                    $"Reconcile could not delete WebSpace {space.Uuid}: {ex.Message}");
            }
        }
    }
}
